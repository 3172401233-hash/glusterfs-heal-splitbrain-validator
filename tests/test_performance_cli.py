import json
import tempfile
import unittest
from pathlib import Path

from gluster_heal_splitbrain_validator.acceptance import build_report, main
from gluster_heal_splitbrain_validator.performance import (
    P99_MAX_RATIO,
    THROUGHPUT_MIN_RATIO,
    RECOVERY_DEADLINE_S,
    evaluate_slo,
    read_profile,
    recovery_timeline,
)


class SLOModelTests(unittest.TestCase):
    def test_recovery_within_10_seconds(self):
        slo = evaluate_slo()
        gates = slo["gates"]
        self.assertLessEqual(gates["recovery_s"], RECOVERY_DEADLINE_S)
        self.assertTrue(gates["recovery_ok"])
        # Even a heavy 256 MiB heal set stays under the deadline in the model.
        heavy = recovery_timeline(heal_bytes=256 * 1024 * 1024, file_count=512)
        self.assertLess(heavy["total_s"], RECOVERY_DEADLINE_S)

    def test_throughput_and_p99_gates(self):
        slo = evaluate_slo()
        gates = slo["gates"]
        self.assertGreaterEqual(gates["throughput_ratio"], THROUGHPUT_MIN_RATIO)
        self.assertLessEqual(gates["p99_ratio"], P99_MAX_RATIO)
        self.assertTrue(slo["ok"])

    def test_read_profile_ratios_are_sane(self):
        profile = read_profile(read_size_bytes=4096, samples=2_000, seed=1)
        self.assertGreater(profile["throughput_ratio"], 0.5)
        self.assertGreater(profile["p99_ratio"], 1.0)
        self.assertLess(profile["p99_ratio"], 1.3)
        self.assertGreater(profile["guarded_throughput_mbps"], 0)

    def test_timeline_phases_cover_required_steps(self):
        timeline = recovery_timeline()
        names = {phase["phase"] for phase in timeline["phases"]}
        for required in (
            "split-detection",
            "repair-fence",
            "collect-candidates",
            "data-transfer",
            "arbitration",
            "atomic-apply",
            "publish-switch",
            "late-brick-reconcile",
        ):
            self.assertIn(required, names)


class AcceptanceReportCLITests(unittest.TestCase):
    def test_build_report_full_contract(self):
        report = build_report(quick=True, chaos_cases=4)
        self.assertTrue(report["ok"],
                        [c["id"] for c in report["checks"] if not c["passed"]])
        self.assertEqual(report["requirements_total"], 14)
        self.assertTrue(all(report["requirements"].values()))
        self.assertEqual(report["passed_checks"], report["total_checks"])
        self.assertGreaterEqual(report["total_checks"], 60)

    def test_cli_acceptance_strict_writes_report_and_exits_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "nested" / "report.json"
            rc = main([
                "acceptance", "--quick", "--strict",
                "--chaos-cases", "4", "--output", str(output),
            ])
            self.assertEqual(rc, 0)
            self.assertTrue(output.exists())
            data = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(data["ok"])
            self.assertEqual(data["passed_checks"], data["total_checks"])

    def test_cli_demo_runs(self):
        rc = main(["demo"])
        self.assertEqual(rc, 0)

    def test_cli_chaos_and_benchmark(self):
        self.assertEqual(main(["chaos", "--cases", "4"]), 0)
        self.assertEqual(main(["benchmark"]), 0)

    def test_module_entry_point(self):
        import subprocess
        import sys

        repo_root = Path(__file__).resolve().parents[1]
        proc = subprocess.run(
            [sys.executable, "-m", "gluster_heal_splitbrain_validator",
             "acceptance", "--quick", "--output",
             str(Path(tempfile.mkdtemp()) / "m.json")],
            cwd=repo_root, capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        self.assertIn("checks:", proc.stdout)


if __name__ == "__main__":
    unittest.main()
