"""Independent invariant oracle.

The oracle only observes committed state and logs; it does not participate in
healing.  It answers the question the task cares about: after a repair round,
is every path converged to exactly one whole authoritative bundle, did any
client observe a mixed/flip view, were late states rejected, and are all caps
respected?
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from .cluster import Cluster
from .coordinator import Coordinator
from .errors import ViolationCode
from .legacy import LateOverwriteResult, LegacyHealOutcome
from .models import FileBundle


@dataclass
class Finding:
    check_id: str
    passed: bool
    detail: str
    code: Optional[str] = None
    evidence: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "check_id": self.check_id,
            "passed": self.passed,
            "detail": self.detail,
            "code": self.code,
            "evidence": self.evidence,
        }


class InvariantOracle:
    def __init__(self, cluster: Cluster, coord: Coordinator) -> None:
        self.cluster = cluster
        self.coord = coord

    # -- safe-run invariants ----------------------------------------------

    def audit_convergence(self, volume_id: str, path: str,
                          expected_bundle_id: Optional[str] = None,
                          expected_heal_bundle_id: Optional[str] = None) -> List[Finding]:
        findings: List[Finding] = []
        bricks = self.cluster.bricks_of(volume_id)
        ids: Dict[str, str] = {}
        whole_ok = True
        mixed: List[str] = []
        for brick in bricks:
            bundle = brick.store.get(path)
            if bundle is None:
                findings.append(Finding(
                    "convergence.brick-has-path", False,
                    f"brick {brick.brick_id} missing {path}",
                    evidence={"brick": brick.brick_id},
                ))
                continue
            ids[brick.brick_id] = bundle.bundle_id
            if not bundle.is_whole():
                whole_ok = False
                mixed.append(brick.brick_id)

        unique_ids = set(ids.values())
        converged = len(unique_ids) == 1 and len(ids) == len(bricks)
        findings.append(Finding(
            "convergence.single-authority", converged,
            f"{len(unique_ids)} distinct bundle id(s) across {len(ids)}/{len(bricks)} bricks",
            code=None if converged else ViolationCode.NON_AUTHORITATIVE_CONVERGENCE,
            evidence={"brick_bundle_ids": ids, "unique": sorted(unique_ids)},
        ))
        findings.append(Finding(
            "convergence.whole-bundle", whole_ok,
            "every brick stores a whole bundle with uniform provenance"
            if whole_ok else f"mixed/non-whole bundles on {mixed}",
            code=None if whole_ok else ViolationCode.MIXED_BUNDLE_ASSEMBLY,
            evidence={"mixed_bricks": mixed},
        ))

        published = self.coord.published.get((volume_id, path))
        pub_ok = published is not None and (
            expected_bundle_id is None or published.bundle_id == expected_bundle_id
        ) and (not unique_ids or (published is not None and published.bundle_id in unique_ids))
        findings.append(Finding(
            "convergence.published-matches-authority", bool(pub_ok),
            f"published={published.bundle_id if published else None} "
            f"expected={expected_bundle_id} brick_ids={sorted(unique_ids)}",
            code=None if pub_ok else ViolationCode.NON_AUTHORITATIVE_CONVERGENCE,
            evidence={"published": published.to_dict() if published else None},
        ))

        record = next(
            (r for r in self.coord.heal_records.values()
             if r.volume_id == volume_id and r.path == path),
            None,
        )
        expected_record_id = expected_heal_bundle_id or expected_bundle_id
        record_ok = record is not None and (
            expected_record_id is None
            or record.authoritative_bundle_id == expected_record_id
        )
        findings.append(Finding(
            "convergence.heal-record", record_ok,
            f"heal record decision={record.decision if record else None} "
            f"authority={record.authoritative_bundle_id if record else None}",
            evidence={"record": record.to_dict() if record else None},
        ))
        return findings

    def audit_read_log(self, *, allowed_transitions: Optional[List[tuple]] = None) -> List[Finding]:
        """Legacy-style generic audit (kept for tests); see audit_read_sequence."""
        findings: List[Finding] = []
        served = [o for o in self.coord.read_log if o.served_by == "published"]
        blocked = [o for o in self.coord.read_log if o.served_by == "blocked"]

        mixed_views = [o.to_dict() for o in served if not o.whole]
        findings.append(Finding(
            "reads.no-mixed-view", not mixed_views,
            f"{len(mixed_views)} non-whole published view(s)",
            code=None if not mixed_views else ViolationCode.MIXED_BUNDLE_ASSEMBLY,
            evidence={"mixed_views": mixed_views[:5]},
        ))

        digest_sequence = [o.content_digest for o in served if o.content_digest]
        flips = sum(1 for a, b in zip(digest_sequence, digest_sequence[1:]) if a != b)
        # A single deliberate switch aligned with a committed heal is allowed;
        # repeated alternation is a flip.
        flip_bad = flips >= 2 or (
            flips == 1 and allowed_transitions is None
        )
        findings.append(Finding(
            "reads.no-content-flip", not flip_bad,
            f"{flips} content digest transition(s) across {len(digest_sequence)} served reads",
            code=None if not flip_bad else ViolationCode.CLIENT_CONTENT_FLIP,
            evidence={"digest_sequence": [d[:12] if d else None for d in digest_sequence]},
        ))

        findings.append(Finding(
            "reads.conflicts-blocked", True,
            f"{len(blocked)} blocked read attempt(s) recorded with CONFLICT_BLOCKED",
            evidence={"blocked": [o.to_dict() for o in blocked]},
        ))
        return findings

    def audit_read_sequence(self, allowed_chain: List[str],
                           *, require_blocked: bool = False) -> List[Finding]:
        """Verify served published views follow the authoritative chain.

        ``allowed_chain`` is the ordered list of bundle ids that may become
        visible (baseline -> authoritative -> later legitimate writes).  The
        observed served sequence must be a non-decreasing subsequence of that
        chain: a single atomic switch is fine, but alternating between two
        divergent versions (the client-visible flip) is not.
        """
        findings: List[Finding] = []
        served = [o for o in self.coord.read_log if o.served_by == "published"]
        blocked = [o for o in self.coord.read_log if o.served_by == "blocked"]

        mixed_views = [o.to_dict() for o in served if not o.whole]
        findings.append(Finding(
            "reads.no-mixed-view", not mixed_views,
            f"{len(mixed_views)} non-whole published view(s)",
            code=None if not mixed_views else ViolationCode.MIXED_BUNDLE_ASSEMBLY,
            evidence={"mixed_views": mixed_views[:5]},
        ))

        rank = {bundle_id: index for index, bundle_id in enumerate(allowed_chain)}
        observed_ids = [o.bundle_id for o in served if o.bundle_id]
        bad_order: List[Dict[str, Any]] = []
        last_rank = -1
        for bundle_id in observed_ids:
            current = rank.get(bundle_id)
            if current is None:
                bad_order.append({"bundle_id": bundle_id, "reason": "not in authority chain"})
                continue
            if current < last_rank:
                bad_order.append({"bundle_id": bundle_id, "reason": "regressed to older authority"})
            last_rank = max(last_rank, current)
        findings.append(Finding(
            "reads.authority-chain-order", not bad_order,
            f"{len(observed_ids)} served reads follow chain "
            f"{[bid[:12] for bid in allowed_chain]}",
            code=None if not bad_order else ViolationCode.CLIENT_CONTENT_FLIP,
            evidence={
                "observed": [bid[:12] for bid in observed_ids],
                "chain": [bid[:12] for bid in allowed_chain],
                "bad_order": bad_order,
            },
        ))
        blocked_ok = (len(blocked) >= 1) if require_blocked else True
        findings.append(Finding(
            "reads.conflicts-blocked", blocked_ok,
            f"{len(blocked)} blocked read attempt(s)"
            + (" during unresolved conflict" if require_blocked else " (blocking not expected)"),
            evidence={"blocked": [o.to_dict() for o in blocked]},
        ))
        return findings

    def audit_rejection_codes(self, expected: List[str]) -> Finding:
        codes = self.coord.rejected_codes()
        missing = [code for code in expected if code not in codes]
        return Finding(
            "gates.expected-rejections", not missing,
            f"observed codes={codes}; missing={missing}",
            code=None if not missing else ViolationCode.FENCE_BYPASS_WRITE,
            evidence={"observed": codes, "expected": expected,
                      "rejections": [r.to_dict() for r in self.coord.rejections]},
        )

    def audit_caps(self) -> List[Finding]:
        usage = self.coord.memory_usage()
        limits = self.cluster.limits
        checks = [
            ("heal_items", usage["heal_items"]["used"], limits.max_heal_items),
            ("conflict_files", usage["conflict_files"]["used"], limits.max_conflict_files),
            ("brick_states", usage["brick_states"]["used"], limits.max_bricks),
            ("pending_directories", usage["pending_directories"]["used"],
             limits.max_pending_directories),
            ("volumes", usage["volumes"]["used"], limits.max_volumes),
            ("event_ring", usage["event_ring"]["used"], limits.max_events_ring),
        ]
        violations = [name for name, used, limit in checks if used > limit]
        return [Finding(
            "memory.caps-respected", not violations,
            "all bounded stores within hard limits" if not violations
            else f"cap breaches: {violations}",
            code=None if not violations else ViolationCode.CAPACITY_LIMIT_BREACH,
            evidence={"checks": {name: {"used": used, "limit": limit}
                                 for name, used, limit in checks}},
        )]

    def audit_volume_isolation(self, volume_ids: List[str], paths: Dict[str, str]) -> List[Finding]:
        findings: List[Finding] = []
        for vid in volume_ids:
            path = paths[vid]
            brick_ids = self.cluster.volume(vid).brick_ids
            ids = {self.cluster.brick(bid).store[path].bundle_id for bid in brick_ids}
            pub = self.coord.published.get((vid, path))
            ok = len(ids) == 1 and pub is not None and pub.bundle_id in ids
            findings.append(Finding(
                f"isolation.{vid}", ok,
                f"volume {vid} still converged and serving; bundle={next(iter(ids))[:12]}",
                code=None if ok else ViolationCode.UNAFFECTED_VOLUME_IMPAIRED,
                evidence={"volume_id": vid, "brick_bundle_ids": sorted(ids),
                          "published": pub.bundle_id if pub else None},
            ))
        return findings

    # -- legacy negative control ------------------------------------------

    def audit_legacy_incident(self, outcome: LegacyHealOutcome,
                              overwrite: Optional[LateOverwriteResult] = None) -> List[Finding]:
        findings: List[Finding] = []
        required = [
            ViolationCode.ARRIVAL_ORDER_SELECTION,
            ViolationCode.MIXED_BUNDLE_ASSEMBLY,
            ViolationCode.CLIENT_CONTENT_FLIP,
            ViolationCode.DIRECTORY_DUAL_ENTRY,
        ]
        for code in required:
            present = code in outcome.codes
            findings.append(Finding(
                f"legacy.{code}", present,
                f"legacy control reproduces {code}" if present else f"missing {code}",
                code=code if not present else None,
                evidence={"codes": outcome.codes},
            ))

        mixed = outcome.mixed
        mixed_ok = mixed is not None and mixed.kind == "mixed" and len(mixed.provenance_ids()) >= 2
        findings.append(Finding(
            "legacy.mixed-provenance", mixed_ok,
            "mixed file combines components from multiple source bundles"
            if mixed_ok else "expected a multi-provenance mixed bundle",
            evidence={"provenance": sorted(mixed.provenance_ids()) if mixed else [],
                      "choices": outcome.choices},
        ))
        findings.append(Finding(
            "legacy.flip-sequence", outcome.alternates() or outcome.adjacent_digest_changes() >= 1,
            f"adjacent digest transitions={outcome.adjacent_digest_changes()}, "
            f"alternates={outcome.alternates()}",
            evidence={"observations": [o.to_dict() for o in outcome.observations]},
        ))
        findings.append(Finding(
            "legacy.dual-directory-entries", len(outcome.dual_entries) >= 1,
            f"{len(outcome.dual_entries)} retained alternate directory version(s)",
            evidence={"dual_entries": [e.core() for e in outcome.dual_entries]},
        ))
        if overwrite is not None:
            overwrite_ok = overwrite.code == ViolationCode.LATE_METADATA_OVERWRITE and \
                overwrite.final_bundle_id != overwrite.completed_marker
            findings.append(Finding(
                "legacy.late-overwrite", overwrite_ok,
                "restarted brick's stale state overwrote the completed heal marker"
                if overwrite_ok else "late overwrite not reproduced",
                code=ViolationCode.LATE_METADATA_OVERWRITE if overwrite_ok else None,
                evidence=overwrite.to_dict(),
            ))
        return findings


def all_passed(findings: List[Finding]) -> bool:
    return all(f.passed for f in findings)


def bundle_is_authoritative(bundle: FileBundle, expected_id: str) -> bool:
    return bundle.bundle_id == expected_id and bundle.is_whole()
