"""Seeded deterministic chaos over random split-brain event sequences.

Every seed builds two identical worlds from one seeded script: one driven by
the safe coordinator (invariants must always hold, conflicts must stay
blocked until an explicit choice) and one driven by the legacy arrival-order
healer (violations are recorded as the negative control).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from .bounded import MemoryLimits
from .cluster import Cluster
from .coordinator import Coordinator
from .errors import ConflictBlocked
from .legacy import LegacyHealer
from .models import AclEntry, FileBundle, XAttr, XAttrSet
from .oracle import InvariantOracle

CHAOS_GFID = "chaos-gfid-0000-0000-0000-000000000000"
CHAOS_PATH = "/chaos-file.bin"
ACL_POOL = [
    (AclEntry("user", "alice", 6), AclEntry("group", "dev", 4),
     AclEntry("mask", "", 6), AclEntry("other", "", 4)),
    (AclEntry("user", "bob", 6), AclEntry("group", "ops", 5),
     AclEntry("mask", "", 7), AclEntry("other", "", 5)),
    (AclEntry("user", "carol", 4), AclEntry("user", "alice", 6),
     AclEntry("group", "dev", 4), AclEntry("mask", "", 6),
     AclEntry("other", "", 0)),
]


@dataclass
class ChaosScript:
    seed: int
    brick_ids: List[str]
    writes: List[Dict[str, Any]] = field(default_factory=list)
    late_brick: Optional[str] = None
    late_bundle_index: int = -1


def build_chaos_script(seed: int) -> ChaosScript:
    rng = random.Random(seed)
    brick_count = rng.choice([2, 2, 3, 3, 4])
    brick_ids = [f"chaos-b{i}" for i in range(brick_count)]
    script = ChaosScript(seed=seed, brick_ids=brick_ids)
    write_count = rng.randint(2, 5)
    latest_by_brick: Dict[str, str] = {bid: "v0" for bid in brick_ids}
    for index in range(write_count):
        brick_id = rng.choice(brick_ids)
        payload = bytes(rng.randint(97, 122) for _ in range(rng.randint(8, 180)))
        acl = ACL_POOL[rng.randrange(len(ACL_POOL))]
        xattr_count = rng.randint(0, 2)
        xattrs = XAttrSet(tuple(
            XAttr(f"user.k{i}", bytes([rng.randint(0, 255) for _ in range(rng.randint(1, 12))]))
            for i in range(xattr_count)
        ))
        causal = rng.random() < 0.45
        lineage = (latest_by_brick[brick_id],) if causal and latest_by_brick[brick_id] != "v0" \
            else ("chaos-v0",)
        bundle = FileBundle.make(
            CHAOS_PATH, payload=payload, brick_id=brick_id,
            commit_seq=index + 2, clock_s=100.0 + index * 1.7 + rng.random(),
            gfid=CHAOS_GFID, entry_version=index + 2,
            inode_version=20 + index, mtime_s=100.0 + index,
            acl=acl, xattrs=xattrs, lineage=lineage, chunk_size=32,
        )
        latest_by_brick[brick_id] = bundle.bundle_id
        script.writes.append({
            "brick_id": brick_id,
            "bundle": bundle,
            "lineage": lineage,
        })
    script.late_brick = rng.choice(brick_ids)
    script.late_bundle_index = rng.randrange(len(script.writes))
    return script


def build_chaos_world(script: ChaosScript, *, limits: Optional[MemoryLimits] = None
                     ) -> Tuple[Cluster, Coordinator]:
    cluster = Cluster(limits=limits or MemoryLimits())
    coord = Coordinator(cluster)
    cluster.add_volume("vol-chaos", "chaos-volume")
    for bid in script.brick_ids:
        cluster.add_brick(bid, "vol-chaos", at_s=0.0)
    v0 = FileBundle.make(
        CHAOS_PATH, payload=b"chaos baseline v0\n", brick_id=script.brick_ids[0],
        commit_seq=1, clock_s=1.0, gfid=CHAOS_GFID, entry_version=1,
        inode_version=1, mtime_s=1.0,
        acl=ACL_POOL[0], xattrs=XAttrSet((XAttr("user.base", b"1"),)),
    )
    # Make the baseline id stable/recognizable in lineage.
    cluster.replicate_bundle("vol-chaos", v0)
    coord.publish_initial("vol-chaos", v0, at_s=1.0)
    for write in script.writes:
        cluster.ingest_brick_write(write["brick_id"], write["bundle"],
                                   at_s=write["bundle"].clock_s)
    return cluster, coord


def run_safe_seed(script: ChaosScript) -> Dict[str, Any]:
    cluster, coord = build_chaos_world(script)
    oracle = InvariantOracle(cluster, coord)
    outcome = coord.run_repair("vol-chaos", CHAOS_PATH, at_s=200.0)
    expected_id: Optional[str] = None
    decision = outcome["decision"].kind
    blocked_reads = 0

    if outcome["outcome"] == "conflict":
        try:
            coord.read("vol-chaos", CHAOS_PATH, at_s=201.0)
        except ConflictBlocked:
            blocked_reads += 1
        conflict = outcome["conflict"]
        choice_brick = conflict.candidate_bricks[0]
        _, record = coord.resolve_conflict(
            conflict.conflict_id, brick_id=choice_brick, at_s=202.0
        )
        expected_id = record.authoritative_bundle_id
    else:
        expected_id = outcome["record"].authoritative_bundle_id

    # A random late brick re-enters with one of its old divergent bundles.
    late_write = script.writes[script.late_bundle_index]
    late_push = coord.receive_brick_commit(
        script.late_brick, late_write["bundle"], at_s=203.0
    )
    coord.reconcile_brick(script.late_brick, at_s=204.0)
    coord.flush_pending_directories()

    findings = oracle.audit_convergence("vol-chaos", CHAOS_PATH, expected_id)
    baseline_id = coord.published[("vol-chaos", CHAOS_PATH)].bundle_id
    findings += oracle.audit_read_sequence(
        [baseline_id, expected_id or baseline_id],
        require_blocked=(outcome["outcome"] == "conflict"),
    )
    findings += oracle.audit_caps()
    failed = [
        {"check_id": f.check_id, "detail": f.detail, "code": f.code}
        for f in findings if not f.passed
    ]
    return {
        "seed": script.seed,
        "side": "safe",
        "brick_count": len(script.brick_ids),
        "write_count": len(script.writes),
        "outcome": outcome["outcome"],
        "decision": decision,
        "blocked_reads": blocked_reads,
        "late_push_accepted": late_push.accepted,
        "late_push_code": late_push.rejection.code if late_push.rejection else None,
        "expected_authority": expected_id,
        "safe_ok": not failed,
        "failures": failed,
        "memory_usage": {
            key: coord.memory_usage()[key]
            for key in ("heal_items", "conflict_files", "brick_states",
                        "pending_directories")
        },
    }


def run_legacy_seed(script: ChaosScript) -> Dict[str, Any]:
    cluster, _coord = build_chaos_world(script)
    healer = LegacyHealer(cluster)
    rng = random.Random(script.seed ^ 0x5EED)
    arrivals = {
        component: rng.sample(script.brick_ids, len(script.brick_ids))
        for component in ("data", "metadata", "xattr", "dir")
    }
    outcome = healer.naive_heal_path(
        "vol-chaos", CHAOS_PATH,
        data_arrival=arrivals["data"],
        metadata_arrival=arrivals["metadata"],
        xattr_arrival=arrivals["xattr"],
        dir_arrival=arrivals["dir"],
        at_s=300.0,
    )
    late = None
    if rng.random() < 0.8:
        stale = script.writes[script.late_bundle_index]["bundle"]
        late = healer.late_rejoin_overwrite(
            outcome, stale, restart_brick_id=script.late_brick, at_s=320.0
        )
    return {
        "seed": script.seed,
        "side": "legacy",
        "codes": list(outcome.codes),
        "mixed": outcome.mixed is not None and outcome.mixed.kind == "mixed",
        "provenance_size": len(outcome.mixed.provenance_ids()) if outcome.mixed else 0,
        "flip_transitions": outcome.adjacent_digest_changes(),
        "dual_entries": len(outcome.dual_entries),
        "late_overwrite": late.code if late else None,
    }


def run_chaos_suite(case_count: int = 32, seed_base: int = 81433) -> Dict[str, Any]:
    safe_results: List[Dict[str, Any]] = []
    legacy_results: List[Dict[str, Any]] = []
    for offset in range(case_count):
        seed = seed_base + offset
        script = build_chaos_script(seed)
        safe_results.append(run_safe_seed(script))
        legacy_results.append(run_legacy_seed(script))

    passed_cases = sum(1 for result in safe_results if result["safe_ok"])
    decision_counts: Dict[str, int] = {}
    for result in safe_results:
        decision_counts[result["decision"]] = decision_counts.get(result["decision"], 0) + 1
    legacy_code_counts: Dict[str, int] = {}
    for result in legacy_results:
        for code in result["codes"]:
            legacy_code_counts[code] = legacy_code_counts.get(code, 0) + 1
    legacy_mixed_cases = sum(1 for r in legacy_results if r["mixed"])
    return {
        "case_count": case_count,
        "seed_base": seed_base,
        "passed_cases": passed_cases,
        "ok": passed_cases == case_count,
        "decision_counts": decision_counts,
        "legacy_code_counts": legacy_code_counts,
        "legacy_mixed_cases": legacy_mixed_cases,
        "safe_results": safe_results,
        "legacy_results": legacy_results,
    }
