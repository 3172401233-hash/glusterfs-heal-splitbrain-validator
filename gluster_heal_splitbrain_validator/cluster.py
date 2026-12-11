"""In-memory Gluster-style cluster topology and physical brick state.

The cluster owns the four hard-capped registries at the topology level
(volumes and brick states) plus the byte budget for heal buffers and the
diagnostic event ring.  Writes that happen *during a partition* go through
:meth:`Cluster.ingest_brick_write` directly to one brick, reproducing the
dangerous split-brain window; mediated writes go through the coordinator.
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional

from .bounded import BoundedMap, ByteBudget, MemoryLimits, RingBuffer
from .errors import InvalidState
from .models import (
    Brick,
    FileBundle,
    LogicalClock,
    Volume,
)


class Cluster:
    def __init__(self, limits: Optional[MemoryLimits] = None,
                 clock: Optional[LogicalClock] = None) -> None:
        self.limits = limits or MemoryLimits()
        self.limits.validate()
        self.clock = clock or LogicalClock()
        self.volumes: BoundedMap[str, Volume] = BoundedMap(
            self.limits.max_volumes, "volumes"
        )
        self.bricks: BoundedMap[str, Brick] = BoundedMap(
            self.limits.max_bricks, "brick_states"
        )
        self.buffer_budget = ByteBudget(
            self.limits.max_bundle_buffer_bytes, "heal_buffer_bytes"
        )
        self.events: RingBuffer[Dict[str, Any]] = RingBuffer(
            self.limits.max_events_ring, "event_ring"
        )
        # Every bundle ever materialized, used for causal-lineage reachability.
        self.bundle_registry: Dict[str, FileBundle] = {}
        self._event_seq = 0

    # -- topology ---------------------------------------------------------

    def add_volume(self, volume_id: str, name: Optional[str] = None) -> Volume:
        volume = Volume(volume_id=volume_id, name=name or volume_id)
        self.volumes.put(volume_id, volume)
        self.emit("volume-created", volume_id=volume_id, name=volume.name)
        return volume

    def add_brick(self, brick_id: str, volume_id: str, *, at_s: Optional[float] = None) -> Brick:
        if volume_id not in self.volumes:
            raise InvalidState(f"unknown volume {volume_id!r}",
                                details={"volume_id": volume_id})
        brick = Brick(brick_id=brick_id, volume_id=volume_id,
                      last_seen_s=self.clock.now_s if at_s is None else at_s)
        self.bricks.put(brick_id, brick)
        self.volumes[volume_id].brick_ids.append(brick_id)
        self.emit("brick-added", brick_id=brick_id, volume_id=volume_id)
        return brick

    def volume(self, volume_id: str) -> Volume:
        if volume_id not in self.volumes:
            raise InvalidState(f"unknown volume {volume_id!r}")
        return self.volumes[volume_id]

    def brick(self, brick_id: str) -> Brick:
        if brick_id not in self.bricks:
            raise InvalidState(f"unknown brick {brick_id!r}")
        return self.bricks[brick_id]

    def bricks_of(self, volume_id: str) -> List[Brick]:
        return [self.bricks[bid] for bid in self.volume(volume_id).brick_ids]

    # -- lifecycle --------------------------------------------------------

    def set_time(self, at_s: float) -> float:
        return self.clock.set(at_s)

    def advance(self, delta_s: float) -> float:
        return self.clock.advance(delta_s)

    def partition_brick(self, brick_id: str, at_s: Optional[float] = None) -> Brick:
        brick = self.brick(brick_id)
        if at_s is not None:
            self.clock.set(at_s)
        brick.state = "partitioned"
        brick.last_seen_s = self.clock.now_s
        self.volume(brick.volume_id).state = "degraded"
        self.emit("brick-partitioned", brick_id=brick_id, at_s=self.clock.now_s)
        return brick

    def reconnect_brick(self, brick_id: str, at_s: Optional[float] = None) -> Brick:
        brick = self.brick(brick_id)
        if at_s is not None:
            self.clock.set(at_s)
        brick.state = "online"
        brick.last_seen_s = self.clock.now_s
        self.emit("brick-reconnected", brick_id=brick_id, at_s=self.clock.now_s)
        return brick

    def restart_brick(self, brick_id: str, at_s: Optional[float] = None) -> Brick:
        """Restart a brick process.

        The local brick store (including stale divergent metadata) survives the
        restart; only the incarnation increments and the state becomes
        ``rejoining``.  This is the precondition for the late-overwrite bug.
        """
        brick = self.brick(brick_id)
        if at_s is not None:
            self.clock.set(at_s)
        brick.incarnation += 1
        brick.state = "rejoining"
        brick.last_seen_s = self.clock.now_s
        self.emit(
            "brick-restarted",
            brick_id=brick_id,
            incarnation=brick.incarnation,
            paths=list(brick.store.keys()),
            at_s=self.clock.now_s,
        )
        return brick

    # -- writes -----------------------------------------------------------

    def register_bundle(self, bundle: FileBundle) -> FileBundle:
        self.bundle_registry[bundle.bundle_id] = bundle
        return bundle

    def ingest_brick_write(self, brick_id: str, bundle: FileBundle,
                           *, at_s: Optional[float] = None) -> FileBundle:
        """Commit a write directly into one brick's local store.

        Used for writes accepted by a brick while the replica set is split:
        there is no coordinator fence in the legacy/incident window.
        """
        brick = self.brick(brick_id)
        if at_s is not None:
            self.clock.set(at_s)
        self.register_bundle(bundle)
        brick.put_bundle(bundle)
        brick.last_seen_s = self.clock.now_s
        self.emit(
            "brick-write",
            brick_id=brick_id,
            path=bundle.path,
            bundle_id=bundle.bundle_id,
            bundle_kind=bundle.kind,
            at_s=self.clock.now_s,
        )
        return bundle

    def replicate_bundle(self, volume_id: str, bundle: FileBundle,
                         *, brick_ids: Optional[List[str]] = None) -> List[Brick]:
        """Commit one whole bundle to every (or selected) brick of a volume."""
        targets = self.bricks_of(volume_id) if brick_ids is None else [
            self.brick(bid) for bid in brick_ids
        ]
        self.register_bundle(bundle)
        for brick in targets:
            brick.put_bundle(bundle)
            brick.last_seen_s = self.clock.now_s
        self.emit("replicate-write", volume_id=volume_id, path=bundle.path,
                  bundle_id=bundle.bundle_id, bricks=[b.brick_id for b in targets])
        return targets

    def brick_read(self, brick_id: str, path: str) -> FileBundle:
        brick = self.brick(brick_id)
        if path not in brick.store:
            raise InvalidState(f"brick {brick_id} has no {path!r}")
        return brick.store[path]

    # -- observability / memory -----------------------------------------

    def emit(self, kind: str, **fields: Any) -> Dict[str, Any]:
        event = {"seq": self._event_seq, "at_s": self.clock.now_s, "kind": kind, **fields}
        self._event_seq += 1
        self.events.append(event)
        return event

    def memory_usage(self) -> Dict[str, Any]:
        return {
            "volumes": self.volumes.usage(),
            "brick_states": self.bricks.usage(),
            "heal_buffer_bytes": self.buffer_budget.usage(),
            "event_ring": self.events.usage(),
            "bundle_registry": {"used": len(self.bundle_registry), "limit": None},
        }

    def limits_dict(self) -> Dict[str, int]:
        return {
            "max_volumes": self.limits.max_volumes,
            "max_bricks": self.limits.max_bricks,
            "max_heal_items": self.limits.max_heal_items,
            "max_conflict_files": self.limits.max_conflict_files,
            "max_pending_directories": self.limits.max_pending_directories,
            "max_events_ring": self.limits.max_events_ring,
            "max_bundle_buffer_bytes": self.limits.max_bundle_buffer_bytes,
        }
