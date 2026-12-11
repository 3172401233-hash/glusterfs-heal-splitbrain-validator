"""Safe split-brain repair coordinator.

Protocol rules implemented here (each is exercised by tests and acceptance):

1. **Repair fence / heal epoch.**  Starting a repair increments a per-volume
   monotonic ``repair_epoch`` and installs an active fence on the path.  Every
   mediated write or brick commit to that path is refused while the fence is
   active (``PATH_FENCED``); a restarted old brick cannot keep committing the
   same path after repair begins.
2. **Whole-bundle authority.**  Arbitration chooses at most one complete
   ``FileBundle`` (data + metadata + xattrs/ACL + directory entry).  It never
   stitches components from different candidates.  Auto-selection is limited to
   identical bundles, causal descendants, or a real quorum; concurrent divergent
   versions without those bases become an explicit preserved conflict.
3. **Atomic published switch.**  Client reads go through a published pointer.
   During repair they keep seeing the last consistent published bundle; the new
   authority becomes visible only after the whole bundle has been applied to
   every brick and the pointer switches.  No mixed or intermediate view is ever
   served.
4. **Monotonic completion barrier.**  A committed heal record and
   ``path_barrier`` epoch are durable in the model.  A late/restarted brick
   pushing an old non-descendant bundle with a stale epoch is rejected
   (``STALE_HEAL_EPOCH``) and forced through reconciliation from the authority;
   re-applying the same heal is idempotent.
5. **Fail-closed conflicts.**  An unresolved conflict record plus marker is
   retained in a hard-capped store; reads (and writes) to the canonical path
   raise ``CONFLICT_BLOCKED`` until an explicit operator choice converges the
   path to one whole bundle.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import BoundedMap, BoundedQueue
from .cluster import Cluster
from .errors import (
    ConflictBlocked,
    InvalidState,
    PathFenced,
    StaleHealEpoch,
    UnknownConflict,
)
from .models import (
    ConflictRecord,
    DirSyncTask,
    FileBundle,
    HealFence,
    HealItem,
    HealRecord,
    PublishedVersion,
    ReadObservation,
    Rejection,
    parent_dir,
    basename,
)


@dataclass(frozen=True)
class Candidate:
    brick_id: str
    bundle: FileBundle
    dir_version: int


@dataclass(frozen=True)
class Decision:
    kind: str                       # identical | causal-descendant | quorum | conflict
    winner_bundle_id: Optional[str]
    reason: str
    component_divergence: Dict[str, List[str]] = field(default_factory=dict)


@dataclass(frozen=True)
class CommitResult:
    accepted: bool
    rejection: Optional[Rejection]
    bundle: Optional[FileBundle] = None


class Coordinator:
    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster
        limits = cluster.limits
        self.heal_items: BoundedMap[str, HealItem] = BoundedMap(
            limits.max_heal_items, "heal_items"
        )
        self.heal_records: BoundedMap[str, HealRecord] = BoundedMap(
            limits.max_heal_items, "heal_records"
        )
        self.conflicts: BoundedMap[str, ConflictRecord] = BoundedMap(
            limits.max_conflict_files, "conflict_files"
        )
        self.pending_dirs: BoundedQueue[DirSyncTask] = BoundedQueue(
            limits.max_pending_directories, "pending_directories"
        )
        self.fences: Dict[Tuple[str, str], HealFence] = {}
        self.published: Dict[Tuple[str, str], PublishedVersion] = {}
        self.conflict_by_path: Dict[Tuple[str, str], str] = {}
        self.path_barrier: Dict[Tuple[str, str], int] = {}
        self.read_log: List[ReadObservation] = []
        self.rejections: List[Rejection] = []
        self._applied_keys: Dict[str, HealRecord] = {}
        self._publish_seq = 0
        self._item_seq = 0
        self._conflict_seq = 0
        self._dir_task_seq = 0
        self._audit = cluster.events  # share the deterministic event ring

    # -- memory -----------------------------------------------------------

    def memory_usage(self) -> Dict[str, Any]:
        usage = self.cluster.memory_usage()
        usage.update({
            "heal_items": self.heal_items.usage(),
            "heal_records": self.heal_records.usage(),
            "conflict_files": self.conflicts.usage(),
            "pending_directories": self.pending_dirs.usage(),
            "fences": {"used": len(self.fences), "limit": self.cluster.limits.max_heal_items},
            "published_versions": {"used": len(self.published), "limit": None},
            "read_observations": {"used": len(self.read_log), "limit": None},
            "rejections": {"used": len(self.rejections), "limit": None},
        })
        return usage

    # -- helpers ----------------------------------------------------------

    def _now(self, at_s: Optional[float]) -> float:
        if at_s is not None:
            self.cluster.set_time(at_s)
        return self.cluster.clock.now_s

    def _reject(self, *, at_s: float, volume_id: str, path: str,
                brick_id: Optional[str], code: str, reason: str,
                action: str = "reject", details: Optional[Dict[str, Any]] = None) -> Rejection:
        rejection = Rejection(
            at_s=at_s, volume_id=volume_id, path=path, brick_id=brick_id,
            code=code, reason=reason, action=action, details=details or {},
        )
        self.rejections.append(rejection)
        self.cluster.emit("coordinator-reject", **rejection.to_dict())
        return rejection

    def open_conflict_record(self, volume_id: str, path: str) -> Optional[ConflictRecord]:
        cid = self.conflict_by_path.get((volume_id, path))
        if cid is None:
            return None
        record = self.conflicts.get(cid)
        return record if isinstance(record, ConflictRecord) and record.status == "open" else None

    def is_fenced(self, volume_id: str, path: str) -> Optional[HealFence]:
        fence = self.fences.get((volume_id, path))
        if fence is not None and fence.state == "active":
            return fence
        return None

    def publish_initial(self, volume_id: str, bundle: FileBundle,
                         *, at_s: Optional[float] = None) -> PublishedVersion:
        now = self._now(at_s)
        self.cluster.register_bundle(bundle)
        self._publish_seq += 1
        version = PublishedVersion(
            key=(volume_id, bundle.path), bundle_id=bundle.bundle_id,
            heal_epoch=0, publish_seq=self._publish_seq, at_s=now,
        )
        self.published[version.key] = version
        return version

    def _publish(self, volume_id: str, bundle: FileBundle, epoch: int,
                 at_s: float) -> PublishedVersion:
        self.cluster.register_bundle(bundle)
        self._publish_seq += 1
        version = PublishedVersion(
            key=(volume_id, bundle.path), bundle_id=bundle.bundle_id,
            heal_epoch=epoch, publish_seq=self._publish_seq, at_s=at_s,
        )
        self.published[version.key] = version
        return version

    def _descends(self, bundle: FileBundle, ancestor_id: str,
                  seen: Optional[set] = None) -> bool:
        if bundle.bundle_id == ancestor_id:
            return True
        if ancestor_id in bundle.lineage:
            return True
        seen = seen or set()
        for parent_id in bundle.lineage:
            if parent_id in seen:
                continue
            seen.add(parent_id)
            parent = self.cluster.bundle_registry.get(parent_id)
            if parent is not None and self._descends(parent, ancestor_id, seen):
                return True
        return False

    # -- repair lifecycle -------------------------------------------------

    def begin_repair(self, volume_id: str, path: str, *,
                     at_s: Optional[float] = None,
                     reason: str = "split-brain-detected") -> HealFence:
        now = self._now(at_s)
        volume = self.cluster.volume(volume_id)
        volume.repair_epoch += 1
        volume.state = "healing"
        epoch = volume.repair_epoch
        session_id = f"heal-{volume_id}-{path.strip('/').replace('/', '-')}-e{epoch}"
        fence = HealFence(
            volume_id=volume_id, path=path, heal_epoch=epoch,
            session_id=session_id, started_s=now, state="active",
        )
        self.fences[fence.key] = fence
        self._item_seq += 1
        item = HealItem(
            item_id=f"heal-item-{self._item_seq:04d}",
            volume_id=volume_id, path=path, heal_epoch=epoch, at_s=now,
            status="queued", detail=reason,
        )
        self.heal_items.put(item.item_id, item)
        self.cluster.emit(
            "repair-begin", volume_id=volume_id, path=path,
            heal_epoch=epoch, session_id=session_id, reason=reason, at_s=now,
        )
        return fence

    def ack_fence(self, brick_id: str, fence: HealFence,
                  *, at_s: Optional[float] = None) -> None:
        now = self._now(at_s)
        fence.fence_acks[brick_id] = now
        brick = self.cluster.brick(brick_id)
        brick.fence_epoch_seen = max(brick.fence_epoch_seen, fence.heal_epoch)
        if brick.state == "online":
            brick.state = "fenced"
        self.cluster.emit("fence-ack", brick_id=brick_id,
                          heal_epoch=fence.heal_epoch, at_s=now)

    def collect_candidates(self, fence: HealFence) -> List[Candidate]:
        item = self._item_for(fence)
        if item is not None:
            item.status = "collecting"
        candidates: List[Candidate] = []
        for brick in self.cluster.bricks_of(fence.volume_id):
            bundle = brick.store.get(fence.path)
            if bundle is None:
                continue
            parent = parent_dir(fence.path)
            dir_state = brick.dirs.get(parent)
            dir_version = dir_state.dir_version if dir_state else bundle.dir_entry.entry_version
            candidates.append(Candidate(brick_id=brick.brick_id, bundle=bundle,
                                        dir_version=dir_version))
            self.cluster.register_bundle(bundle)
        if item is not None:
            item.candidate_bundle_ids = [c.bundle.bundle_id for c in candidates]
        self.cluster.emit(
            "repair-collect", session_id=fence.session_id,
            candidates=[c.bundle.bundle_id for c in candidates],
            brick_ids=[c.brick_id for c in candidates],
        )
        return candidates

    def _item_for(self, fence: HealFence) -> Optional[HealItem]:
        for item in self.heal_items.values():
            if item.volume_id == fence.volume_id and item.path == fence.path \
                    and item.heal_epoch == fence.heal_epoch:
                return item
        return None

    def arbitrate(self, fence: HealFence, candidates: List[Candidate]) -> Decision:
        if not candidates:
            return Decision(kind="conflict", winner_bundle_id=None,
                            reason="no brick holds the path")
        unique: Dict[str, Candidate] = {}
        for candidate in candidates:
            unique.setdefault(candidate.bundle.bundle_id, candidate)

        if len(unique) == 1:
            only = next(iter(unique.values()))
            return Decision(
                kind="identical", winner_bundle_id=only.bundle.bundle_id,
                reason="all bricks hold byte-identical whole bundles",
            )

        divergence = self._component_divergence(list(unique.values()))

        # Real majority quorum (needs at least 3 bricks; a 2-brick replica has
        # no natural majority and must not pretend otherwise).
        total_bricks = len(self.cluster.bricks_of(fence.volume_id))
        if total_bricks >= 3:
            counts: Dict[str, int] = {}
            for candidate in candidates:
                counts[candidate.bundle.bundle_id] = counts.get(candidate.bundle.bundle_id, 0) + 1
            for bundle_id, count in counts.items():
                if count * 2 > total_bricks:
                    return Decision(
                        kind="quorum", winner_bundle_id=bundle_id,
                        reason=f"majority quorum {count}/{total_bricks} holds this whole bundle",
                        component_divergence=divergence,
                    )

        # Causal dominance: one candidate is a complete descendant of another.
        for winner_candidate in unique.values():
            dominates_all = True
            for other_id, other in unique.items():
                if other_id == winner_candidate.bundle.bundle_id:
                    continue
                if not self._descends(winner_candidate.bundle, other_id):
                    dominates_all = False
                    break
            if dominates_all:
                return Decision(
                    kind="causal-descendant",
                    winner_bundle_id=winner_candidate.bundle.bundle_id,
                    reason="winner is a complete causal descendant of every other candidate",
                    component_divergence=divergence,
                )

        return Decision(
            kind="conflict", winner_bundle_id=None,
            reason="concurrent divergent whole versions with no causal, quorum or "
                   "identical basis; arrival order and wall clock are not authority",
            component_divergence=divergence,
        )

    @staticmethod
    def _component_divergence(candidates: List[Candidate]) -> Dict[str, List[str]]:
        fields = ("data", "metadata", "xattrs", "dir_entry")
        divergence: Dict[str, List[str]] = {}
        hashes_by_field: Dict[str, set] = {name: set() for name in fields}
        for candidate in candidates:
            hashes = candidate.bundle.component_hashes().as_dict()
            for name in fields:
                hashes_by_field[name].add(hashes[name])
        for name in fields:
            if len(hashes_by_field[name]) > 1:
                divergence[name] = sorted(hashes_by_field[name])
        return divergence

    def open_conflict(self, fence: HealFence, candidates: List[Candidate],
                      decision: Decision, *, at_s: Optional[float] = None) -> ConflictRecord:
        now = self._now(at_s)
        self._conflict_seq += 1
        conflict_id = f"cf-{self._conflict_seq:04d}"
        marker_path = f"{fence.path}.conflict-{conflict_id}"
        record = ConflictRecord(
            conflict_id=conflict_id,
            volume_id=fence.volume_id,
            path=fence.path,
            marker_path=marker_path,
            heal_epoch=fence.heal_epoch,
            candidate_bundle_ids=tuple(c.bundle.bundle_id for c in candidates),
            candidate_bricks=tuple(c.brick_id for c in candidates),
            reason=decision.reason,
            created_s=now,
        )
        self.conflicts.put(conflict_id, record)
        self.conflict_by_path[fence.key] = conflict_id

        # Preserve the conflict as a named marker directory entry on every
        # brick; the canonical path itself stays blocked.
        marker_name = basename(marker_path)
        for brick in self.cluster.bricks_of(fence.volume_id):
            parent = parent_dir(fence.path)
            dir_state = brick.ensure_dir(parent)
            dir_state.dir_version += 1
            from .models import DirectoryEntry
            marker_entry = DirectoryEntry(
                name=marker_name, gfid=f"conflict-{conflict_id}",
                entry_version=dir_state.dir_version, dtype="conflict-marker",
                origin_bundle="",
            )
            dir_state.put_entry(marker_entry)
            task = DirSyncTask(
                task_id=f"dir-task-{self._dir_task_seq + 1:04d}",
                volume_id=fence.volume_id, dir_path=parent, brick_id=brick.brick_id,
                target_dir_version=dir_state.dir_version, at_s=now,
            )
            self._dir_task_seq += 1
            self.pending_dirs.enqueue(task)

        item = self._item_for(fence)
        if item is not None:
            item.status = "conflict"
            item.decision = "conflict"
            item.detail = decision.reason
        self.cluster.emit("conflict-opened", conflict_id=conflict_id,
                          path=fence.path, marker=marker_path,
                          candidates=list(record.candidate_bundle_ids), at_s=now)
        return record

    def resolve_conflict(self, conflict_id: str, *, bundle_id: Optional[str] = None,
                         brick_id: Optional[str] = None,
                         at_s: Optional[float] = None) -> Tuple[ConflictRecord, HealRecord]:
        record = self.conflicts.require(conflict_id)
        if not isinstance(record, ConflictRecord) or record.status != "open":
            raise UnknownConflict(f"conflict {conflict_id} is not open")
        if bundle_id is None and brick_id is None:
            raise ValueError("resolve_conflict requires bundle_id or brick_id")
        if bundle_id is not None:
            winner = self.cluster.bundle_registry.get(bundle_id)
            if winner is None:
                raise UnknownConflict(f"unknown bundle {bundle_id}")
        else:
            winner = self.cluster.brick(brick_id).store[record.path]
            bundle_id = winner.bundle_id
        if bundle_id not in record.candidate_bundle_ids:
            raise ValueError("operator choice must be one of the conflict candidates")

        fence = self.fences.get((record.volume_id, record.path))
        if fence is None:
            fence = self.begin_repair(record.volume_id, record.path, at_s=at_s,
                                      reason="operator-resolution")
        now = self._now(at_s)
        heal_record = self.apply_winner(
            fence, winner, decision="operator-choice",
            winner_brick=self._brick_holding(record.volume_id, winner.bundle_id),
            at_s=now,
        )
        record.status = "resolved"
        record.resolution = "operator-explicit-whole-bundle"
        record.chosen_bundle_id = winner.bundle_id
        record.resolved_s = now
        self.conflict_by_path.pop((record.volume_id, record.path), None)
        self.cluster.emit("conflict-resolved", conflict_id=conflict_id,
                          chosen=winner.bundle_id, heal_id=heal_record.heal_id, at_s=now)
        return record, heal_record

    def _brick_holding(self, volume_id: str, bundle_id: str) -> str:
        for brick in self.cluster.bricks_of(volume_id):
            for bundle in brick.store.values():
                if bundle.bundle_id == bundle_id:
                    return brick.brick_id
        return self.cluster.bricks_of(volume_id)[0].brick_id

    def apply_winner(self, fence: HealFence, winner: FileBundle, *,
                     decision: str, winner_brick: Optional[str] = None,
                     at_s: Optional[float] = None,
                     auto_recovery_s: float = 0.0) -> HealRecord:
        """Atomically converge every brick to the one whole winner bundle."""
        now = self._now(at_s)
        idempotency_key = fence.session_id
        existing = self._applied_keys.get(idempotency_key)
        if existing is not None:
            return existing

        heal_id = f"heal-{fence.heal_epoch:04d}-{fence.path.strip('/').replace('/', '-')}"
        applied_bricks: List[str] = []
        self.cluster.buffer_budget.reserve(max(1, winner.data.size))
        try:
            for brick in self.cluster.bricks_of(fence.volume_id):
                brick.put_bundle(winner)
                brick.applied_heal_keys.append(heal_id)
                brick.fence_epoch_seen = max(brick.fence_epoch_seen, fence.heal_epoch)
                if brick.state in ("fenced", "healing", "rejoining", "partitioned"):
                    brick.state = "online"
                applied_bricks.append(brick.brick_id)
        finally:
            self.cluster.buffer_budget.release(max(1, winner.data.size))

        self._publish(fence.volume_id, winner, fence.heal_epoch, now)
        self.path_barrier[fence.key] = fence.heal_epoch
        fence.state = "committed"

        record = HealRecord(
            heal_id=heal_id,
            idempotency_key=idempotency_key,
            volume_id=fence.volume_id,
            path=fence.path,
            heal_epoch=fence.heal_epoch,
            authoritative_bundle_id=winner.bundle_id,
            decision=decision,
            winner_brick=winner_brick or winner.brick_id or applied_bricks[0],
            at_s=now,
            applied_bricks=tuple(applied_bricks),
            auto_recovery_s=auto_recovery_s,
        )
        self.heal_records.put(heal_id, record)
        self._applied_keys[idempotency_key] = record

        item = self._item_for(fence)
        if item is not None:
            item.status = "committed"
            item.decision = decision
            item.winner_bundle_id = winner.bundle_id

        self.cluster.emit(
            "heal-committed", heal_id=heal_id, session_id=fence.session_id,
            path=fence.path, epoch=fence.heal_epoch,
            authoritative=winner.bundle_id, decision=decision,
            applied_bricks=applied_bricks, at_s=now,
        )
        return record

    def run_repair(self, volume_id: str, path: str, *, at_s: Optional[float] = None,
                   auto_recovery_s: float = 0.0) -> Dict[str, Any]:
        """Full automatic repair attempt.

        Returns a dict with ``outcome`` = ``"committed"`` or ``"conflict"``.
        """
        fence = self.begin_repair(volume_id, path, at_s=at_s)
        candidates = self.collect_candidates(fence)
        decision = self.arbitrate(fence, candidates)
        if decision.kind == "conflict":
            conflict = self.open_conflict(fence, candidates, decision)
            return {
                "outcome": "conflict",
                "fence": fence,
                "candidates": candidates,
                "decision": decision,
                "conflict": conflict,
                "record": None,
            }
        winner = self.cluster.bundle_registry.get(decision.winner_bundle_id)
        if winner is None:
            winner = candidates[[c.bundle.bundle_id for c in candidates].index(
                decision.winner_bundle_id)].bundle
        record = self.apply_winner(
            fence, winner, decision=decision.kind,
            winner_brick=next((c.brick_id for c in candidates
                               if c.bundle.bundle_id == winner.bundle_id), None),
            auto_recovery_s=auto_recovery_s,
        )
        return {
            "outcome": "committed",
            "fence": fence,
            "candidates": candidates,
            "decision": decision,
            "conflict": None,
            "record": record,
        }

    # -- read gate --------------------------------------------------------

    def read(self, volume_id: str, path: str, *, client_id: str = "client",
             at_s: Optional[float] = None) -> FileBundle:
        now = self._now(at_s)
        conflict = self.open_conflict_record(volume_id, path)
        if conflict is not None:
            observation = ReadObservation(
                at_s=now, volume_id=volume_id, path=path, bundle_id=None,
                served_by="blocked", content_digest=None, content_prefix=None,
                blocked_code="CONFLICT_BLOCKED", whole=True, client_id=client_id,
            )
            self.read_log.append(observation)
            self._reject(at_s=now, volume_id=volume_id, path=path, brick_id=None,
                         code="CONFLICT_BLOCKED",
                         reason=f"open conflict {conflict.conflict_id}; wrong data delivery blocked",
                         action="block-read",
                         details={"conflict_id": conflict.conflict_id,
                                  "marker_path": conflict.marker_path})
            raise ConflictBlocked(
                f"path {path!r} has unresolved conflict {conflict.conflict_id}",
                details={"conflict_id": conflict.conflict_id,
                         "marker_path": conflict.marker_path},
            )

        published = self.published.get((volume_id, path))
        if published is None:
            raise InvalidState(
                f"no published version for {volume_id!r}:{path!r}",
                code="PUBLISHED_VERSION_MISSING",
                details={"volume_id": volume_id, "path": path},
            )
        bundle = self.cluster.bundle_registry.get(published.bundle_id)
        if bundle is None:
            for brick in self.cluster.bricks_of(volume_id):
                if path in brick.store:
                    bundle = brick.store[path]
                    break
        if bundle is None:
            raise InvalidState(
                f"published bundle missing for {volume_id!r}:{path!r}",
                code="PUBLISHED_BUNDLE_MISSING",
            )

        observation = ReadObservation(
            at_s=now, volume_id=volume_id, path=path, bundle_id=bundle.bundle_id,
            served_by="published", content_digest=bundle.data.digest,
            content_prefix=bundle.content_prefix(), whole=bundle.is_whole(),
            client_id=client_id,
        )
        self.read_log.append(observation)
        return bundle

    # -- write / commit gates ---------------------------------------------

    def _gate(self, volume_id: str, path: str, at_s: float,
              brick_id: Optional[str]) -> Optional[Rejection]:
        conflict = self.open_conflict_record(volume_id, path)
        if conflict is not None:
            return self._reject(
                at_s=at_s, volume_id=volume_id, path=path, brick_id=brick_id,
                code="CONFLICT_BLOCKED",
                reason=f"conflict {conflict.conflict_id} must be resolved explicitly",
                action="reject", details={"conflict_id": conflict.conflict_id},
            )
        fence = self.is_fenced(volume_id, path)
        if fence is not None:
            return self._reject(
                at_s=at_s, volume_id=volume_id, path=path, brick_id=brick_id,
                code="PATH_FENCED",
                reason=f"repair epoch {fence.heal_epoch} active since {fence.started_s}; "
                       "old bricks must not commit this path",
                action="reject",
                details={"heal_epoch": fence.heal_epoch, "session_id": fence.session_id},
            )
        return None

    def submit_client_write(self, volume_id: str, bundle: FileBundle, *,
                            client_id: str = "client",
                            at_s: Optional[float] = None) -> FileBundle:
        """Mediated whole-bundle write used by healthy/non-conflicted volumes."""
        now = self._now(at_s)
        rejection = self._gate(volume_id, bundle.path, now, None)
        if rejection is not None:
            if rejection.code == "PATH_FENCED":
                raise PathFenced(rejection.reason, code=rejection.code,
                                 details=rejection.details)
            raise ConflictBlocked(rejection.reason, code=rejection.code,
                                 details=rejection.details)
        self.cluster.replicate_bundle(volume_id, bundle)
        epoch = self.cluster.volume(volume_id).repair_epoch
        self._publish(volume_id, bundle, epoch, now)
        self.cluster.emit("client-write-accepted", volume_id=volume_id,
                          path=bundle.path, bundle_id=bundle.bundle_id,
                          client_id=client_id, at_s=now)
        return bundle

    def receive_brick_commit(self, brick_id: str, bundle: FileBundle, *,
                              reported_heal_epoch: Optional[int] = None,
                              at_s: Optional[float] = None) -> CommitResult:
        """Gate a brick-initiated state commit (including a restarted brick)."""
        now = self._now(at_s)
        brick = self.cluster.brick(brick_id)
        volume_id = brick.volume_id
        path = bundle.path
        rejection = self._gate(volume_id, path, now, brick_id)
        if rejection is not None:
            return CommitResult(False, rejection)

        key = (volume_id, path)
        committed_epoch = self.path_barrier.get(key, 0)
        reported = brick.fence_epoch_seen if reported_heal_epoch is None else reported_heal_epoch
        published = self.published.get(key)
        published_id = published.bundle_id if published else None

        if published_id is not None and bundle.bundle_id == published_id:
            brick.put_bundle(bundle)
            return CommitResult(True, None, bundle)

        is_new_descendant = (
            published_id is not None
            and self._descends(bundle, published_id)
        )
        if is_new_descendant:
            self.cluster.register_bundle(bundle)
            brick.put_bundle(bundle)
            self._publish(volume_id, bundle, self.cluster.volume(volume_id).repair_epoch, now)
            self.cluster.emit("late-brick-new-version-accepted", brick_id=brick_id,
                              path=path, bundle_id=bundle.bundle_id, at_s=now)
            return CommitResult(True, None, bundle)

        rejection = self._reject(
            at_s=now, volume_id=volume_id, path=path, brick_id=brick_id,
            code="STALE_HEAL_EPOCH",
            reason="brick state is not the authoritative bundle and does not descend "
                   "from the published version; late metadata cannot overwrite a healed path",
            action="resync",
            details={
                "reported_heal_epoch": reported,
                "committed_heal_epoch": committed_epoch,
                "bundle_id": bundle.bundle_id,
                "published_bundle_id": published_id,
                "bundle_kind": bundle.kind,
            },
        )
        parent = parent_dir(path)
        self._dir_task_seq += 1
        self.pending_dirs.enqueue(DirSyncTask(
            task_id=f"dir-task-{self._dir_task_seq:04d}",
            volume_id=volume_id, dir_path=parent, brick_id=brick_id,
            target_dir_version=brick.ensure_dir(parent).dir_version, at_s=now,
        ))
        return CommitResult(False, rejection)

    # -- reconciliation ---------------------------------------------------

    def reconcile_brick(self, brick_id: str, *, at_s: Optional[float] = None,
                        paths: Optional[List[str]] = None) -> List[str]:
        """Push every committed authoritative version the brick is missing."""
        now = self._now(at_s)
        brick = self.cluster.brick(brick_id)
        synced: List[str] = []
        for record in self.heal_records.values():
            if record.volume_id != brick.volume_id:
                continue
            if paths is not None and record.path not in paths:
                continue
            winner = self.cluster.bundle_registry.get(record.authoritative_bundle_id)
            if winner is None:
                for candidate_brick in self.cluster.bricks_of(record.volume_id):
                    if record.path in candidate_brick.store:
                        winner = candidate_brick.store[record.path]
                        break
            if winner is None:
                continue
            brick.put_bundle(winner)
            key = record.heal_id
            if key not in brick.applied_heal_keys:
                brick.applied_heal_keys.append(key)
            brick.fence_epoch_seen = max(brick.fence_epoch_seen, record.heal_epoch)
            synced.append(record.path)
        if brick.state in ("rejoining", "quarantined", "partitioned", "offline"):
            brick.state = "online"
        brick.last_seen_s = now
        self.cluster.emit("brick-reconciled", brick_id=brick_id,
                          synced=synced, at_s=now)
        return synced

    def flush_pending_directories(self) -> List[DirSyncTask]:
        tasks: List[DirSyncTask] = []
        while len(self.pending_dirs):
            tasks.append(self.pending_dirs.dequeue())
        return tasks

    def rejected_codes(self) -> List[str]:
        return [r.code for r in self.rejections]
