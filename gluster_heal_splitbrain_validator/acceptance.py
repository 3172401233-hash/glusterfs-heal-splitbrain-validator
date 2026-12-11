"""Acceptance checks, JSON report and command-line interface.

Commands::

    python -m gluster_heal_splitbrain_validator demo
    python -m gluster_heal_splitbrain_validator acceptance --strict \
        --output artifacts/glusterfs-heal-splitbrain-report.json
    python -m gluster_heal_splitbrain_validator chaos --cases 32
    python -m gluster_heal_splitbrain_validator benchmark
    python -m gluster_heal_splitbrain_validator probe
"""

from __future__ import annotations

import argparse
import ast
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from . import __version__
from .chaos import run_chaos_suite
from .performance import (
    evaluate_slo,
    measure_read_path_probe,
    measure_repair_probe,
)
from .scenarios import (
    run_all_scenarios,
    run_primary_legacy_scenario,
    run_primary_safe_scenario,
)

DEFAULT_REPORT_PATH = Path("artifacts/glusterfs-heal-splitbrain-report.json")
PACKAGE_NAME = "gluster_heal_splitbrain_validator"


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _check(check_id: str, title: str, passed: bool, detail: str,
           evidence: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    return {
        "id": check_id,
        "title": title,
        "passed": bool(passed),
        "detail": detail,
        "evidence": evidence or {},
    }


def stdlib_only_check() -> Dict[str, Any]:
    """Statically verify the package imports only the standard library."""
    package_dir = Path(__file__).resolve().parent
    local_modules = {path.stem for path in package_dir.glob("*.py")}
    third_party: Dict[str, List[str]] = {}
    scanned: List[str] = []
    for path in sorted(package_dir.glob("*.py")):
        scanned.append(path.name)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            roots: List[str] = []
            if isinstance(node, ast.Import):
                roots = [alias.name.split(".")[0] for alias in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module:
                roots = [node.module.split(".")[0]]
            for root in roots:
                if root in local_modules or root == PACKAGE_NAME:
                    continue
                if root not in sys.stdlib_module_names:
                    third_party.setdefault(root, []).append(path.name)
    passed = not third_party
    return _check(
        "stdlib-only",
        "运行时仅依赖 Python 标准库（静态扫描全部包模块）",
        passed,
        f"scanned={len(scanned)} modules; third_party={sorted(third_party)}",
        {"scanned_modules": scanned, "third_party": third_party,
         "python": sys.version.split()[0]},
    )


def build_report(*, quick: bool = False, chaos_cases: Optional[int] = None,
                 strict: bool = False) -> Dict[str, Any]:
    bundle = run_all_scenarios(quick=quick)
    scenarios: List[Dict[str, Any]] = bundle["scenarios"]
    by_id = {scenario["id"]: scenario for scenario in scenarios}
    slo = bundle["slo"]
    gates = slo["gates"]

    case_count = chaos_cases if chaos_cases is not None else (4 if quick else 32)
    chaos = run_chaos_suite(case_count=case_count)
    probe = measure_read_path_probe(iterations=20_000 if quick else 50_000)
    repair_probe = measure_repair_probe(cases=16 if quick else 64)
    stdlib_check = stdlib_only_check()

    checks: List[Dict[str, Any]] = []

    # Top-level scenario rollups, then every individual scenario check.
    for scenario in scenarios:
        checks.append(_check(
            f"scenario:{scenario['id']}",
            scenario["title"],
            scenario["ok"],
            scenario["summary"],
            {"checks_total": len(scenario["checks"]),
             "checks_passed": sum(item["passed"] for item in scenario["checks"])},
        ))
        checks.extend(scenario["checks"])

    # SLO gates.
    checks.append(_check(
        "slo:recovery-deadline-10s",
        "自动恢复时间 <= 10 秒（确定性阶段模型，64MiB/32 文件代表负载）",
        gates["recovery_ok"],
        f"modeled_recovery_s={gates['recovery_s']:.3f} <= {gates['recovery_deadline_s']}",
        {"timeline": slo["timeline"]},
    ))
    checks.append(_check(
        "slo:throughput-ratio-ge-0.70",
        "受影响卷读吞吐 >= 基线 70%（4K/64K/1M 三档最坏值）",
        gates["throughput_ok"],
        f"min_throughput_ratio={gates['throughput_ratio']:.3f} >= "
        f"{gates['throughput_min_ratio']}",
        {"read_profiles": slo["read_profiles"]},
    ))
    checks.append(_check(
        "slo:p99-ratio-le-1.20",
        "P99 读延迟增幅 <= 20%（确定性抖动样本）",
        gates["p99_ok"],
        f"max_p99_ratio={gates['p99_ratio']:.3f} <= {gates['p99_max_ratio']}",
        {"read_profiles": slo["read_profiles"]},
    ))
    checks.append(_check(
        "probe:read-path-wallclock",
        "真实协调器读路径探针 P99 < 5ms（证据性，不作 SLO 闸门）",
        probe["p99_under_5ms"],
        f"guarded_p50={probe['guarded_p50_ns']}ns p99={probe['guarded_p99_ns']}ns "
        f"ops/s={probe['guarded_throughput_ops_s']}",
        probe,
    ))
    checks.append(_check(
        "probe:repair-wallclock",
        "真实端到端因果修复探针最大耗时远低于 10s",
        repair_probe["well_under_10s"],
        f"cases={repair_probe['cases']} avg={repair_probe['avg_ms']}ms "
        f"p99={repair_probe['p99_ms']}ms max={repair_probe['max_ms']}ms",
        repair_probe,
    ))
    checks.append(stdlib_check)

    # Chaos rollup and per-seed checks.
    checks.append(_check(
        "chaos:suite",
        f"{chaos['case_count']} 个确定性混沌种子安全侧不变量全部成立",
        chaos["ok"],
        f"passed={chaos['passed_cases']}/{chaos['case_count']}; "
        f"decisions={chaos['decision_counts']}; "
        f"legacy_codes={chaos['legacy_code_counts']}",
        {
            "decision_counts": chaos["decision_counts"],
            "legacy_code_counts": chaos["legacy_code_counts"],
            "legacy_mixed_cases": chaos["legacy_mixed_cases"],
        },
    ))
    for result in chaos["safe_results"]:
        checks.append(_check(
            f"chaos:seed-{result['seed']}",
            f"混沌种子 {result['seed']} ({result['decision']}, {result['brick_count']} bricks)",
            result["safe_ok"],
            f"outcome={result['outcome']}; blocked_reads={result['blocked_reads']}; "
            f"late_code={result['late_push_code']}; failures={len(result['failures'])}",
            {"failures": result["failures"], "memory_usage": result["memory_usage"]},
        ))
    checks.append(_check(
        "chaos:legacy-negative-control",
        "混沌脚本中旧版 heal 持续复现混合/翻转/双目录项等违例",
        chaos["legacy_mixed_cases"] >= max(1, chaos["case_count"] // 4),
        f"legacy_mixed_cases={chaos['legacy_mixed_cases']}/{chaos['case_count']}; "
        f"code_counts={chaos['legacy_code_counts']}",
        {"legacy_results": [
            {k: r[k] for k in ("seed", "codes", "mixed", "provenance_size",
                               "flip_transitions", "dual_entries", "late_overwrite")}
            for r in chaos["legacy_results"]
        ]},
    ))

    primary_safe = by_id["primary-safe"]
    primary_legacy = by_id["primary-legacy"]
    causal = by_id["causal-auto-heal"]
    fence = by_id["fence-enforcement"]
    late = by_id["late-rejoin-barrier"]
    unaffected = by_id["unaffected-volumes"]
    capacity = by_id["memory-caps"]

    requirements = {
        "single_authoritative_version_per_file": (
            primary_safe["ok"] and causal["ok"]
        ),
        "no_mixed_data_metadata_acl_bundle": (
            primary_safe["ok"] and primary_legacy["ok"]
        ),
        "repair_fence_blocks_old_brick_commits": fence["ok"],
        "completed_heal_immune_to_late_state": late["ok"]
        and all(c["passed"] for c in primary_safe["checks"]
                if c["id"] in {"safe:late-restart-overwrite-rejected",
                               "safe:barrier-persistent-and-idempotent"}),
        "unresolvable_conflict_preserved_and_delivery_blocked": (
            all(c["passed"] for c in primary_safe["checks"]
                if c["id"] in {"safe:conflict-record-and-marker",
                               "safe:conflict-read-blocked",
                               "safe:operator-whole-bundle-choice"})
        ),
        "recovery_within_10_seconds": gates["recovery_ok"],
        "read_throughput_ratio_ge_0_70": gates["throughput_ok"],
        "p99_ratio_increase_le_20_percent": gates["p99_ok"],
        "hard_memory_caps_for_heal_conflict_brick_pending_dirs": capacity["ok"],
        "unaffected_volumes_normal_read_write": unaffected["ok"],
        "legacy_negative_control_reproduces_incident": primary_legacy["ok"],
        "safe_path_no_client_content_flip": all(
            c["passed"] for c in primary_safe["checks"]
            if c["id"].startswith("safe:reads.")
        ),
        "deterministic_chaos_invariants": chaos["ok"],
        "stdlib_only": stdlib_check["passed"],
    }

    passed = sum(1 for item in checks if item["passed"])
    report = {
        "ok": passed == len(checks) and all(requirements.values()),
        "generated_at": utc_now_iso(),
        "version": __version__,
        "mode": "strict" if strict else "full",
        "task": "glusterfs-heal-splitbrain-validator",
        "requirements": requirements,
        "requirements_passed": sum(1 for value in requirements.values() if value),
        "requirements_total": len(requirements),
        "passed_checks": passed,
        "total_checks": len(checks),
        "slo": slo,
        "read_probe": probe,
        "repair_probe": repair_probe,
        "chaos_summary": {
            key: chaos[key] for key in (
                "case_count", "passed_cases", "ok", "decision_counts",
                "legacy_code_counts", "legacy_mixed_cases",
            )
        },
        "scenarios": [
            {
                "id": scenario["id"],
                "title": scenario["title"],
                "ok": scenario["ok"],
                "summary": scenario["summary"],
            }
            for scenario in scenarios
        ],
        "checks": checks,
    }
    return report


def write_report(report: Dict[str, Any], output_path: Optional[str | Path]) -> Path:
    path = Path(output_path) if output_path else DEFAULT_REPORT_PATH
    if not path.is_absolute():
        path = Path.cwd() / path
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n",
                    encoding="utf-8")
    return path


def _print_summary(report: Dict[str, Any]) -> None:
    print(f"GlusterFS split-brain heal validator v{report['version']}")
    print(f"generated_at: {report['generated_at']}")
    print(f"checks: {report['passed_checks']}/{report['total_checks']} passed")
    print(f"requirements: {report['requirements_passed']}/{report['requirements_total']}")
    print("requirement gates:")
    for key, value in report["requirements"].items():
        print(f"  [{'PASS' if value else 'FAIL'}] {key}")
    gates = report["slo"]["gates"]
    print(
        f"SLO: recovery={gates['recovery_s']:.3f}s/{gates['recovery_deadline_s']}s; "
        f"throughput_ratio={gates['throughput_ratio']:.3f}>={gates['throughput_min_ratio']}; "
        f"p99_ratio={gates['p99_ratio']:.3f}<={gates['p99_max_ratio']}"
    )
    if not report["ok"]:
        print("\nFailed checks:")
        for item in report["checks"]:
            if not item["passed"]:
                print(f"  - {item['id']}: {item['detail']}")


def cmd_acceptance(args: argparse.Namespace) -> int:
    report = build_report(quick=args.quick, chaos_cases=args.chaos_cases,
                          strict=args.strict)
    path = write_report(report, args.output)
    _print_summary(report)
    print(f"\nreport written: {path}")
    if args.strict and not report["ok"]:
        return 1
    return 0


def cmd_demo(_args: argparse.Namespace) -> int:
    legacy = run_primary_legacy_scenario()
    safe = run_primary_safe_scenario()
    print("=" * 78)
    print("主事故：两 brick 脑裂后同路径并发写入，旧 arrival-order heal 的后果")
    print("=" * 78)
    legacy_evidence = legacy["evidence"]["result"]
    print(f"到达顺序选择: {legacy_evidence['choices']}")
    print(f"违例码: {legacy_evidence['codes']}")
    print(f"客户端内容翻转相邻次数: {legacy_evidence['adjacent_digest_changes']}")
    print(f"混合束 provenance: {legacy_evidence['mixed']['provenance']}")
    print(f"保留的目录项版本数: {len(legacy_evidence['dual_entries'])}")
    overwrite = legacy["evidence"]["overwrite"]
    print(f"重启迟到覆盖: marker={overwrite['completed_marker'][:12]} "
          f"final={overwrite['final_bundle_id'][:12]} code={overwrite['code']}")
    print()
    print("-" * 78)
    print("安全协调器处理同一事故")
    print("-" * 78)
    print(safe["summary"])
    for item in safe["checks"]:
        if item["id"].startswith("safe:") and (
            "fence" in item["id"] or "arbitration" in item["id"]
            or "conflict" in item["id"] or "late" in item["id"]
            or "operator" in item["id"] or "barrier" in item["id"]
        ):
            print(f"  [{'PASS' if item['passed'] else 'FAIL'}] {item['title']}")
    final = safe["evidence"]["final_authority"]
    print(f"最终权威版本: {final['bundle_id'][:12]} "
          f"whole={final['whole']} prefix={final['content_prefix']!r}")
    print("=" * 78)
    return 0 if safe["ok"] and legacy["ok"] else 1


def cmd_chaos(args: argparse.Namespace) -> int:
    suite = run_chaos_suite(case_count=args.cases, seed_base=args.seed_base)
    print(json.dumps({
        "case_count": suite["case_count"],
        "passed_cases": suite["passed_cases"],
        "ok": suite["ok"],
        "decision_counts": suite["decision_counts"],
        "legacy_code_counts": suite["legacy_code_counts"],
        "legacy_mixed_cases": suite["legacy_mixed_cases"],
    }, ensure_ascii=False, indent=2))
    return 0 if suite["ok"] else 1


def cmd_benchmark(_args: argparse.Namespace) -> int:
    slo = evaluate_slo()
    probe = measure_read_path_probe(iterations=20_000)
    repair = measure_repair_probe(cases=32)
    print(json.dumps({"slo": slo, "read_probe": probe, "repair_probe": repair},
                     ensure_ascii=False, indent=2))
    return 0 if slo["ok"] else 1


def cmd_probe(_args: argparse.Namespace) -> int:
    print(json.dumps(measure_read_path_probe(iterations=50_000),
                     ensure_ascii=False, indent=2))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="glusterfs-heal-splitbrain-validator",
        description="Deterministic validator for Gluster replicate split-brain heal safety",
    )
    sub = parser.add_subparsers(dest="command")

    p_acc = sub.add_parser("acceptance", help="run all checks and write JSON report")
    p_acc.add_argument("--output", "-o", default=str(DEFAULT_REPORT_PATH),
                       help="report JSON path")
    p_acc.add_argument("--quick", action="store_true", help="smaller chaos/probe profile")
    p_acc.add_argument("--chaos-cases", type=int, default=None, help="chaos seed count")
    p_acc.add_argument("--strict", action="store_true",
                       help="exit non-zero if any check fails")
    p_acc.set_defaults(func=cmd_acceptance)

    p_demo = sub.add_parser("demo", help="print the primary incident vs safe recovery")
    p_demo.set_defaults(func=cmd_demo)

    p_chaos = sub.add_parser("chaos", help="run seeded chaos suite")
    p_chaos.add_argument("--cases", type=int, default=32)
    p_chaos.add_argument("--seed-base", type=int, default=81433)
    p_chaos.set_defaults(func=cmd_chaos)

    p_bench = sub.add_parser("benchmark", help="print deterministic SLO model + probes")
    p_bench.set_defaults(func=cmd_benchmark)

    p_probe = sub.add_parser("probe", help="run the real read-path wall-clock probe")
    p_probe.set_defaults(func=cmd_probe)

    return parser


def main(argv: Optional[List[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if not getattr(args, "func", None):
        parser.print_help()
        return 0
    return int(args.func(args))


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
