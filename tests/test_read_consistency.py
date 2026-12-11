import unittest

from gluster_heal_splitbrain_validator.fixtures import (
    build_base_world,
    inject_primary_split,
)
from gluster_heal_splitbrain_validator.oracle import InvariantOracle
from gluster_heal_splitbrain_validator.scenarios import run_primary_safe_scenario


class ReadConsistencyTests(unittest.TestCase):
    def test_primary_safe_scenario_reads_never_flip(self):
        scenario = run_primary_safe_scenario()
        self.assertTrue(scenario["ok"], scenario["summary"])
        read_ids = [
            obs["bundle_id"] for obs in scenario["evidence"]["read_sequence"]
            if obs["served_by"] == "published"
        ]
        # Baseline -> chosen A -> later legitimate rewrite: monotonic chain.
        self.assertEqual(read_ids[0], scenario["evidence"]["initial_baseline"]["bundle_id"])
        self.assertEqual(read_ids[-1], scenario["evidence"]["final_authority"]["bundle_id"])
        for obs in scenario["evidence"]["read_sequence"]:
            if obs["served_by"] == "published":
                self.assertTrue(obs["whole"])

    def test_safe_gateway_serves_baseline_during_fence(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        coord = world.coord
        before = coord.read(world.vid, world.path, at_s=18.0)
        self.assertEqual(before.bundle_id, world.v0.bundle_id)
        coord.begin_repair(world.vid, world.path, at_s=20.0)
        during = coord.read(world.vid, world.path, at_s=20.5)
        # While the fence is active and no new authority is published, the
        # client keeps seeing the same consistent baseline.
        self.assertEqual(during.bundle_id, world.v0.bundle_id)
        self.assertTrue(during.is_whole())

    def test_oracle_detects_legacy_flip_sequence(self):
        from gluster_heal_splitbrain_validator.legacy import LegacyHealer

        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        outcome = LegacyHealer(world.cluster).naive_heal_path(
            world.vid, world.path,
            data_arrival=[world.brick_a, world.brick_b],
            metadata_arrival=[world.brick_b, world.brick_a],
            xattr_arrival=[world.brick_b, world.brick_a],
            dir_arrival=[world.brick_b, world.brick_a],
        )
        oracle = InvariantOracle(world.cluster, world.coord)
        findings = oracle.audit_legacy_incident(outcome)
        by_id = {f.check_id: f for f in findings}
        self.assertTrue(by_id["legacy.CLIENT_CONTENT_FLIP"].passed)
        self.assertTrue(by_id["legacy.mixed-provenance"].passed)


if __name__ == "__main__":
    unittest.main()
