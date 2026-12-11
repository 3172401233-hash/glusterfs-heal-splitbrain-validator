import unittest

from gluster_heal_splitbrain_validator.chaos import (
    build_chaos_script,
    run_chaos_suite,
)


class ChaosTests(unittest.TestCase):
    def test_seeded_script_is_deterministic(self):
        first = build_chaos_script(81433)
        second = build_chaos_script(81433)
        self.assertEqual(len(first.brick_ids), len(second.brick_ids))
        self.assertEqual(
            [w["bundle"].bundle_id for w in first.writes],
            [w["bundle"].bundle_id for w in second.writes],
        )
        other = build_chaos_script(81434)
        self.assertNotEqual(
            [w["bundle"].bundle_id for w in first.writes],
            [w["bundle"].bundle_id for w in other.writes],
        )

    def test_full_32_seed_suite_safe_invariants_hold(self):
        suite = run_chaos_suite(case_count=32, seed_base=81433)
        self.assertEqual(suite["case_count"], 32)
        self.assertEqual(suite["passed_cases"], 32,
                        [r["seed"] for r in suite["safe_results"] if not r["safe_ok"]])
        self.assertTrue(suite["ok"])
        # The safe side never loses a case; every conflict seed blocked reads
        # and every seed ended converged or explicitly resolved.
        for result in suite["safe_results"]:
            self.assertTrue(result["safe_ok"], result["failures"])
            self.assertIn(result["decision"],
                          {"identical", "causal-descendant", "quorum", "conflict"})
            if result["outcome"] == "conflict":
                self.assertGreaterEqual(result["blocked_reads"], 1)

    def test_legacy_chaos_consistently_reproduces_violations(self):
        suite = run_chaos_suite(case_count=16, seed_base=90001)
        self.assertGreaterEqual(suite["legacy_mixed_cases"], 1)
        self.assertIn("MIXED_BUNDLE_ASSEMBLY", suite["legacy_code_counts"])
        self.assertIn("ARRIVAL_ORDER_SELECTION", suite["legacy_code_counts"])


if __name__ == "__main__":
    unittest.main()
