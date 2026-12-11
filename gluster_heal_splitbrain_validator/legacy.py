"""Legacy arrival-order self-heal: the deliberate negative control.

This module reproduces the incident described in the task without any of the
safe coordinator's fences, epochs or whole-bundle atomicity:

* each heal sub-operation (data blocks / metadata / xattrs+ACL / directory
  entry) picks its source by *response arrival order*;
* components from different source bundles are stitched into one mixed file;
* the namespace merge keeps both directory-entry versions;
* client checkpoint reads record the content hash alternation (the visible
  "flip");
* a restarted brick re-entering the heal with its old local bundle overwrites
  the just-completed heal because no generation barrier exists.

It is a simulation/validation oracle of the failure class, not a Gluster patch.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .cluster import Cluster
from .errors import ViolationCode
from .models import (
    DirectoryEntry,
    FileBundle,
    ReadObservation,
    parent_dir,
)


@dataclass
class LegacyHealOutcome:
    volume_id: str
    path: str
    arrival: Dict[str, List[str]]
    choices: Dict[str, str]
    observations: List[ReadObservation] = field(default_factory=list)
    codes: List[str] = field(default_factory=list)
    mixed: Optional[FileBundle] = None
    staged: List[FileBundle] = field(default_factory=list)
    dual_entries: List[DirectoryEntry] = field(default_factory=list)
    completion_marker: Optional[str] = None
    timeline: List[Dict[str, Any]] = field(default_factory=list)

    def adjacent_digest_changes(self) -> int:
        digests = [o.content_digest for o in self.observations if o.content_digest]
        return sum(1 for a, b in zip(digests, digests[1:]) if a != b)

    def alternates(self) -> bool:
        """At least one change away from a digest and a later change back."""
        digests = [o.content_digest for o in self.observations if o.content_digest]
        if len(digests) < 3:
            return False
        for i in range(len(digests) - 2):
            if digests[i] != digests[i + 1] and digests[i + 1] != digests[i + 2] \
                    and digests[i] == digests[i + 2]:
                return True
        return False

    def to_dict(self) -> Dict[str, Any]:
        return {
            "volume_id": self.volume_id,
            "path": self.path,
            "arrival": self.arrival,
            "choices": self.choices,
            "codes": list(self.codes),
            "adjacent_digest_changes": self.adjacent_digest_changes(),
            "alternates": self.alternates(),
            "mixed": self.mixed.to_summary() if self.mixed else None,
            "dual_entries": [e.core() for e in self.dual_entries],
            "completion_marker": self.completion_marker,
            "observations": [o.to_dict() for o in self.observations],
            "timeline": self.timeline,
        }


@dataclass
class LateOverwriteResult:
    brick_id: str
    at_s: float
    completed_marker: str
    incoming_bundle_id: str
    final_bundle_id: str
    code: str
    observation: ReadObservation

    def to_dict(self) -> Dict[str, Any]:
        return {
            "brick_id": self.brick_id,
            "at_s": self.at_s,
            "completed_marker": self.completed_marker,
            "incoming_bundle_id": self.incoming_bundle_id,
            "final_bundle_id": self.final_bundle_id,
            "code": self.code,
            "observation": self.observation.to_dict(),
        }


class LegacyHealer:
    """The buggy arrival-order healer used as the negative control."""

    def __init__(self, cluster: Cluster) -> None:
        self.cluster = cluster
        self.completion_markers: Dict[Tuple[str, str], str] = {}

    # -- observation helpers --------------------------------------------

    def checkpoint_read(self, brick_id: str, path: str, at_s: float,
                        *, client_id: str = "legacy-client") -> ReadObservation:
        self.cluster.set_time(at_s)
        bundle = self.cluster.brick_read(brick_id, path)
        observation = ReadObservation(
            at_s=at_s, volume_id=self.cluster.brick(brick_id).volume_id,
            path=path, bundle_id=bundle.bundle_id, served_by=f"brick:{brick_id}",
            content_digest=bundle.data.digest, content_prefix=bundle.content_prefix(),
            whole=bundle.is_whole(), client_id=client_id,
        )
        self.cluster.emit("legacy-client-read", **observation.to_dict())
        return observation

    def _stage_observation(self, stage: FileBundle, at_s: float,
                            label: str) -> ReadObservation:
        observation = ReadObservation(
            at_s=at_s, volume_id=stage.brick_id and self._volume_of_brick(stage.brick_id) or "",
            path=stage.path, bundle_id=stage.bundle_id, served_by=f"heal-stage:{label}",
            content_digest=stage.data.digest, content_prefix=stage.content_prefix(),
            whole=False, client_id="legacy-client",
        )
        return observation

    def _volume_of_brick(self, brick_id: str) -> str:
        return self.cluster.brick(brick_id).volume_id

    @staticmethod
    def _choose(arrival: Sequence[str], available: Dict[str, FileBundle],
                component: str) -> str:
        """First responding brick in the per-component arrival order wins."""
        for brick_id in arrival:
            if brick_id in available:
                return brick_id
        raise KeyError(f"no source for component {component} in arrival order {list(arrival)}")

    # -- the naive heal ---------------------------------------------------

    def naive_heal_path(
        self,
        volume_id: str,
        path: str,
        *,
        data_arrival: Sequence[str],
        metadata_arrival: Sequence[str],
        xattr_arrival: Sequence[str],
        dir_arrival: Sequence[str],
        at_s: float = 14.0,
        record_checkpoints: bool = True,
    ) -> LegacyHealOutcome:
        outcome = LegacyHealOutcome(
            volume_id=volume_id, path=path,
            arrival={
                "data": list(data_arrival),
                "metadata": list(metadata_arrival),
                "xattrs_acl": list(xattr_arrival),
                "directory": list(dir_arrival),
            },
            choices={},
        )
        bricks = self.cluster.bricks_of(volume_id)
        available: Dict[str, FileBundle] = {}
        for brick in bricks:
            if path in brick.store:
                available[brick.brick_id] = brick.store[path]
        if len(available) < 2:
            raise ValueError("legacy split-brain heal requires at least two divergent bricks")

        def timeline(stage: str, t: float, **extra: Any) -> None:
            outcome.timeline.append({"at_s": t, "stage": stage, **extra})

        # Pre-heal client reads routed to different bricks already show the
        # split-brain content divergence.
        if record_checkpoints:
            t = at_s
            for brick_id in data_arrival:
                if brick_id in available:
                    outcome.observations.append(
                        self.checkpoint_read(brick_id, path, t)
                    )
                    t += 0.2

        data_src = self._choose(data_arrival, available, "data")
        meta_src = self._choose(metadata_arrival, available, "metadata")
        xattr_src = self._choose(xattr_arrival, available, "xattrs")
        dir_src = self._choose(dir_arrival, available, "directory")
        outcome.choices = {
            "data": data_src,
            "metadata": meta_src,
            "xattrs_acl": xattr_src,
            "directory": dir_src,
        }
        outcome.codes.append(ViolationCode.ARRIVAL_ORDER_SELECTION)
        timeline("component-source-selection", at_s + 0.5, choices=outcome.choices)
        self.cluster.emit(
            "legacy-arrival-selection", volume_id=volume_id, path=path,
            choices=outcome.choices,
        )

        data_bundle = available[data_src]
        meta_bundle = available[meta_src]
        xattr_bundle = available[xattr_src]
        dir_bundle = available[dir_src]

        # Stage 1: data blocks have been copied from the arrival-winning data
        # source while metadata/xattr heal has not happened yet.  Clients that
        # observe the in-progress assembly see a hybrid view.
        stage_data_only = FileBundle.assemble_mixed(
            path,
            data_source=data_bundle,
            metadata_source=meta_bundle,
            xattr_source=xattr_bundle,
            dir_entry_source=dir_bundle,
            brick_id=data_src,
            commit_seq=100,
            clock_s=at_s + 1.0,
            assembly_note="data-heal-stage",
        )
        outcome.staged.append(stage_data_only)
        outcome.observations.append(
            self._stage_observation(stage_data_only, at_s + 1.0, "data-copied")
        )
        timeline("data-blocks-healed", at_s + 1.0, source=data_src,
                 data_digest=data_bundle.data.digest[:16])

        # Stage 2: metadata + xattrs/ACL arrive from a *different* arrival
        # winner; the full Frankenstein bundle is assembled.
        mixed = FileBundle.assemble_mixed(
            path,
            data_source=data_bundle,
            metadata_source=meta_bundle,
            xattr_source=xattr_bundle,
            dir_entry_source=dir_bundle,
            brick_id=dir_src,
            commit_seq=101,
            clock_s=at_s + 2.0,
            assembly_note="arrival-order-mixed-heal",
        )
        outcome.mixed = mixed
        outcome.staged.append(mixed)
        outcome.codes.append(ViolationCode.MIXED_BUNDLE_ASSEMBLY)
        timeline("mixed-bundle-assembled", at_s + 2.0,
                 mixed_id=mixed.bundle_id, provenance=sorted(mixed.provenance_ids()))

        # Namespace "merge": keep both directory entry versions instead of
        # converging to one authoritative entry.
        parent = parent_dir(path)
        seen_entry_hashes = set()
        for brick in bricks:
            dir_state = brick.ensure_dir(parent)
            canonical = dir_bundle.dir_entry
            dir_state.put_entry(canonical)
            for other_id, other_bundle in available.items():
                if other_id == dir_src:
                    continue
                alternate = other_bundle.dir_entry
                if alternate.hash() not in seen_entry_hashes:
                    dir_state.alternate_versions.append(alternate)
                    outcome.dual_entries.append(alternate)
                    seen_entry_hashes.add(alternate.hash())
            dir_state.dir_version = max(dir_state.dir_version,
                                       canonical.entry_version + len(dir_state.alternate_versions))
        if outcome.dual_entries:
            outcome.codes.append(ViolationCode.DIRECTORY_DUAL_ENTRY)
        timeline("directory-entries-merged-dual", at_s + 2.4,
                 dual=[e.core() for e in outcome.dual_entries])

        # Legacy declares heal complete and publishes the mixed bundle to all
        # bricks (no atomic switch / consistency validation).
        for brick_id in available:
            self.cluster.ingest_brick_write(brick_id, mixed, at_s=at_s + 2.6)
        outcome.completion_marker = mixed.bundle_id
        self.completion_markers[(volume_id, path)] = mixed.bundle_id

        # A post-heal client read routed to a brick now serves the mixed file;
        # its data digest matches the data-side source while metadata/ACL are
        # the other side's.
        final_read = self.checkpoint_read(
            list(available)[0], path, at_s + 2.8, client_id="flip-client"
        )
        outcome.observations.append(final_read)

        if outcome.adjacent_digest_changes() >= 1:
            outcome.codes.append(ViolationCode.CLIENT_CONTENT_FLIP)
        timeline("heal-complete", at_s + 2.8, marker=mixed.bundle_id,
                 flip_transitions=outcome.adjacent_digest_changes())
        return outcome

    # -- late brick rejoin -------------------------------------------------

    def late_rejoin_overwrite(
        self,
        outcome: LegacyHealOutcome,
        stale_bundle: FileBundle,
        *,
        restart_brick_id: str,
        at_s: float = 20.0,
    ) -> LateOverwriteResult:
        """Restart a brick and let its stale local bundle win the next heal."""
        key = (outcome.volume_id, outcome.path)
        completed_marker = self.completion_markers.get(key, outcome.completion_marker or "")
        self.cluster.restart_brick(restart_brick_id, at_s=at_s)

        # The restarted brick re-advertises its pre-heal metadata/state; the
        # legacy heal has no epoch barrier and treats the newest arrival as
        # authoritative, overwriting every brick with the stale whole bundle.
        for brick in self.cluster.bricks_of(outcome.volume_id):
            self.cluster.ingest_brick_write(brick.brick_id, stale_bundle, at_s=at_s + 0.4)
        self.completion_markers[key] = stale_bundle.bundle_id

        observation = self.checkpoint_read(
            restart_brick_id, outcome.path, at_s + 0.6, client_id="post-restart-client"
        )
        result = LateOverwriteResult(
            brick_id=restart_brick_id,
            at_s=at_s,
            completed_marker=completed_marker,
            incoming_bundle_id=stale_bundle.bundle_id,
            final_bundle_id=observation.bundle_id or stale_bundle.bundle_id,
            code=ViolationCode.LATE_METADATA_OVERWRITE,
            observation=observation,
        )
        outcome.codes.append(ViolationCode.LATE_METADATA_OVERWRITE)
        outcome.observations.append(observation)
        outcome.timeline.append({
            "at_s": at_s + 0.6,
            "stage": "late-rejoin-overwrite",
            "code": ViolationCode.LATE_METADATA_OVERWRITE,
            "completed_marker": completed_marker,
            "incoming_bundle": stale_bundle.bundle_id,
        })
        self.cluster.emit("legacy-late-overwrite", **result.to_dict())
        return result
