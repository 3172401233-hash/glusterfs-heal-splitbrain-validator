"""Shared deterministic worlds used by scenarios, chaos and tests.

The canonical primary incident is encoded once here so that the legacy negative
control and the safe coordinator replay exactly the same divergent writes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .bounded import MemoryLimits
from .cluster import Cluster
from .coordinator import Coordinator
from .models import (
    AclEntry,
    FileBundle,
    LogicalClock,
    XAttr,
    XAttrSet,
)

GFID = "11111111-2222-3333-4444-555555555555"
PRIMARY_VOLUME = "vol-replicated"
PRIMARY_PATH = "/report.txt"
BRICK_A = "brick-a"
BRICK_B = "brick-b"

V0_PAYLOAD = (
    b"GSB REPORT v0\n"
    b"shared baseline content before the network partition\n"
)
A_PAYLOAD = (
    b"GSB REPORT vA\n"
    b"DATA-BLOCKS-FROM-BRICK-A alpha payload line 001\n"
    b"DATA-BLOCKS-FROM-BRICK-A alpha payload line 002\n"
)
# Brick B changes metadata/xattrs/ACL but keeps the old data blocks.
B_PAYLOAD = V0_PAYLOAD

ACL_OLD = (
    AclEntry("user", "alice", 6),
    AclEntry("group", "dev", 4),
    AclEntry("mask", "", 6),
    AclEntry("other", "", 4),
)
ACL_NEW_FROM_B = (
    AclEntry("user", "alice", 4),   # weakened on B
    AclEntry("user", "bob", 6),     # new grant from B's ACL
    AclEntry("group", "dev", 4),
    AclEntry("mask", "", 6),
    AclEntry("other", "", 4),
)


@dataclass
class SplitWorld:
    cluster: Cluster
    coord: Coordinator
    limits: MemoryLimits
    vid: str = PRIMARY_VOLUME
    path: str = PRIMARY_PATH
    brick_a: str = BRICK_A
    brick_b: str = BRICK_B
    v0: Optional[FileBundle] = None
    va: Optional[FileBundle] = None
    vb: Optional[FileBundle] = None
    acl_old: tuple = ACL_OLD
    acl_new: tuple = ACL_NEW_FROM_B
    other_volumes: List[Dict[str, Any]] = field(default_factory=list)

    def key(self) -> tuple:
        return (self.vid, self.path)


def _baseline_bundle(brick_id: str, *, clock_s: float = 1.0) -> FileBundle:
    return FileBundle.make(
        PRIMARY_PATH,
        payload=V0_PAYLOAD,
        brick_id=brick_id,
        commit_seq=1,
        clock_s=clock_s,
        gfid=GFID,
        entry_version=1,
        inode_version=10,
        mtime_s=1000.0,
        acl=ACL_OLD,
        xattrs=XAttrSet((XAttr("user.origin", b"baseline"),)),
    )


def _add_other_volume(cluster: Cluster, coord: Coordinator, volume_id: str,
                      name: str, brick_ids: List[str], path: str,
                      payload: bytes) -> Dict[str, Any]:
    cluster.add_volume(volume_id, name)
    for bid in brick_ids:
        cluster.add_brick(bid, volume_id, at_s=0.0)
    bundle = FileBundle.make(
        path, payload=payload, brick_id=brick_ids[0], commit_seq=1, clock_s=1.0,
        gfid=f"gfid-{volume_id}", entry_version=1, inode_version=1,
        mtime_s=100.0, xattrs=XAttrSet((XAttr("user.volume", volume_id.encode()),)),
    )
    cluster.replicate_bundle(volume_id, bundle)
    coord.publish_initial(volume_id, bundle, at_s=1.0)
    return {"volume_id": volume_id, "name": name, "brick_ids": brick_ids,
            "path": path, "bundle": bundle}


def build_base_world(*, limits: Optional[MemoryLimits] = None,
                     with_other_volumes: bool = True,
                     clock_start_s: float = 0.0) -> SplitWorld:
    """Build a healthy 2-brick replicated volume with a shared baseline."""
    limits = limits or MemoryLimits()
    cluster = Cluster(limits=limits, clock=LogicalClock(clock_start_s))
    coord = Coordinator(cluster)

    cluster.add_volume(PRIMARY_VOLUME, "replicated-main")
    cluster.add_brick(BRICK_A, PRIMARY_VOLUME, at_s=0.0)
    cluster.add_brick(BRICK_B, PRIMARY_VOLUME, at_s=0.0)

    v0 = _baseline_bundle(BRICK_A)
    cluster.replicate_bundle(PRIMARY_VOLUME, v0)
    coord.publish_initial(PRIMARY_VOLUME, v0, at_s=1.0)

    world = SplitWorld(cluster=cluster, coord=coord, limits=limits, v0=v0)

    if with_other_volumes:
        world.other_volumes.append(_add_other_volume(
            cluster, coord, "vol-other-1", "ops-assets",
            ["ops-c1", "ops-c2"], "/data/runbook.txt",
            b"OTHER VOLUME ops-assets baseline content\n",
        ))
        world.other_volumes.append(_add_other_volume(
            cluster, coord, "vol-other-2", "metrics",
            ["met-d1", "met-d2"], "/metrics/series.txt",
            b"OTHER VOLUME metrics baseline content\n",
        ))
    return world


def inject_primary_split(world: SplitWorld, *,
                         t_partition: float = 10.0,
                         t_a: float = 12.0,
                         t_b: float = 13.0) -> tuple[FileBundle, FileBundle]:
    """Inject the canonical split-brain writes.

    Brick A commits new data blocks (but keeps the old ACL/metadata lineage);
    brick B commits new xattrs/ACL and stat metadata (but keeps old data).
    Both descend only from V0, so the versions are concurrent.
    """
    cluster = world.cluster
    cluster.set_time(t_partition)
    cluster.partition_brick(world.brick_a, at_s=t_partition)
    cluster.partition_brick(world.brick_b, at_s=t_partition)

    va = FileBundle.make(
        world.path,
        payload=A_PAYLOAD,
        brick_id=world.brick_a,
        commit_seq=2,
        clock_s=t_a,
        gfid=GFID,
        entry_version=2,
        inode_version=11,
        mtime_s=t_a,
        acl=ACL_OLD,
        xattrs=XAttrSet((
            XAttr("user.origin", b"baseline"),
            XAttr("user.writer", b"alice"),
        )),
        lineage=(world.v0.bundle_id,),
    )
    cluster.ingest_brick_write(world.brick_a, va, at_s=t_a)

    vb = FileBundle.make(
        world.path,
        payload=B_PAYLOAD,
        brick_id=world.brick_b,
        commit_seq=2,
        clock_s=t_b,
        gfid=GFID,
        entry_version=2,
        inode_version=12,
        mtime_s=t_b,
        acl=ACL_NEW_FROM_B,
        xattrs=XAttrSet((
            XAttr("user.origin", b"baseline"),
            XAttr("user.heal-note", b"acl-and-xattr-from-b"),
        )),
        lineage=(world.v0.bundle_id,),
    )
    cluster.ingest_brick_write(world.brick_b, vb, at_s=t_b)

    world.va = va
    world.vb = vb
    return va, vb


def build_causal_world(*, seed: int = 0,
                       limits: Optional[MemoryLimits] = None) -> SplitWorld:
    """One side keeps serving and produces a complete descendant; the other
    brick stays at the shared baseline.  Auto-heal must pick the descendant."""
    world = build_base_world(limits=limits, with_other_volumes=False)
    t = 20.0 + seed * 0.01
    payload = (
        f"CAUSAL v1 seed={seed}\n".encode("utf-8")
        + b"newer complete bundle: data + metadata + ACL all move together\n"
    )
    v1 = FileBundle.make(
        world.path,
        payload=payload,
        brick_id=world.brick_a,
        commit_seq=2,
        clock_s=t,
        gfid=GFID,
        entry_version=2,
        inode_version=11 + seed,
        mtime_s=t,
        acl=ACL_NEW_FROM_B,
        xattrs=XAttrSet((
            XAttr("user.origin", b"baseline"),
            XAttr("user.rev", f"causal-{seed}".encode()),
        )),
        lineage=(world.v0.bundle_id,),
    )
    world.cluster.ingest_brick_write(world.brick_a, v1, at_s=t)
    world.va = v1
    world.vb = world.v0
    return world


def build_concurrent_conflict_world(*, seed: int = 0,
                                    limits: Optional[MemoryLimits] = None) -> SplitWorld:
    """Two concurrent whole versions with complementary component changes."""
    world = build_base_world(limits=limits, with_other_volumes=False)
    inject_primary_split(
        world,
        t_partition=10.0 + seed * 0.01,
        t_a=12.0 + seed * 0.01,
        t_b=13.0 + seed * 0.01,
    )
    return world
