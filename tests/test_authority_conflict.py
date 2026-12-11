import unittest

from gluster_heal_splitbrain_validator.errors import ConflictBlocked
from gluster_heal_splitbrain_validator.fixtures import (
    build_base_world,
    build_causal_world,
    inject_primary_split,
)
from gluster_heal_splitbrain_validator.models import ACL_XATTR_NAME
from gluster_heal_splitbrain_validator.oracle import InvariantOracle


class AuthorityElectionTests(unittest.TestCase):
    def test_identical_bundles_converge_without_conflict(self):
        world = build_base_world(with_other_volumes=False)
        result = world.coord.run_repair(world.vid, world.path, at_s=10.0)
        self.assertEqual(result["outcome"], "committed")
        self.assertEqual(result["decision"].kind, "identical")
        self.assertEqual(result["record"].authoritative_bundle_id,
                         world.v0.bundle_id)

    def test_causal_descendant_is_single_winner(self):
        world = build_causal_world(seed=5)
        result = world.coord.run_repair(world.vid, world.path, at_s=25.0)
        self.assertEqual(result["outcome"], "committed")
        self.assertEqual(result["decision"].kind, "causal-descendant")
        self.assertEqual(result["record"].authoritative_bundle_id,
                         world.va.bundle_id)
        oracle = InvariantOracle(world.cluster, world.coord)
        findings = oracle.audit_convergence(world.vid, world.path,
                                            world.va.bundle_id)
        self.assertTrue(all(f.passed for f in findings),
                        [f.detail for f in findings if not f.passed])
        for brick_id in world.cluster.volume(world.vid).brick_ids:
            bundle = world.cluster.brick(brick_id).store[world.path]
            self.assertEqual(bundle.bundle_id, world.va.bundle_id)
            self.assertTrue(bundle.is_whole())

    def test_concurrent_complementary_versions_become_conflict(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        fence = world.coord.begin_repair(world.vid, world.path, at_s=20.0)
        candidates = world.coord.collect_candidates(fence)
        decision = world.coord.arbitrate(fence, candidates)
        self.assertEqual(decision.kind, "conflict")
        self.assertIsNone(decision.winner_bundle_id)
        self.assertIn("data", decision.component_divergence)
        self.assertIn("xattrs", decision.component_divergence)

    def test_conflict_blocks_reads_and_never_serves_mixed(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        result = world.coord.run_repair(world.vid, world.path, at_s=20.0)
        self.assertEqual(result["outcome"], "conflict")
        conflict = result["conflict"]
        with self.assertRaises(ConflictBlocked) as ctx:
            world.coord.read(world.vid, world.path, at_s=21.0)
        self.assertEqual(ctx.exception.code, "CONFLICT_BLOCKED")
        self.assertEqual(ctx.exception.details["conflict_id"], conflict.conflict_id)
        blocked = [o for o in world.coord.read_log if o.served_by == "blocked"]
        self.assertEqual(len(blocked), 1)
        # The marker is preserved in the parent directory namespace.
        parent = world.cluster.brick(world.brick_a).dirs["/"]
        self.assertIn(conflict.marker_path.rsplit("/", 1)[-1], parent.entries)

    def test_operator_choice_converges_to_one_whole_bundle_no_mixing(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        result = world.coord.run_repair(world.vid, world.path, at_s=20.0)
        conflict = result["conflict"]
        record, heal = world.coord.resolve_conflict(
            conflict.conflict_id, brick_id=world.brick_a, at_s=30.0
        )
        self.assertEqual(record.status, "resolved")
        self.assertEqual(heal.decision, "operator-choice")
        self.assertEqual(heal.authoritative_bundle_id, world.va.bundle_id)
        for brick_id in (world.brick_a, world.brick_b):
            bundle = world.cluster.brick(brick_id).store[world.path]
            self.assertEqual(bundle.bundle_id, world.va.bundle_id)
            self.assertTrue(bundle.is_whole())
            # Chosen A keeps A data and A's old ACL; B's ACL is NOT stitched in.
            self.assertIn(b"DATA-BLOCKS-FROM-BRICK-A", bundle.data.payload)
            self.assertNotIn("user:bob:6",
                             bundle.xattrs.get(ACL_XATTR_NAME).decode("utf-8"))
        read_back = world.coord.read(world.vid, world.path, at_s=30.5)
        self.assertEqual(read_back.bundle_id, world.va.bundle_id)

    def test_operator_choice_must_be_a_candidate(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        result = world.coord.run_repair(world.vid, world.path, at_s=20.0)
        with self.assertRaises(ValueError):
            world.coord.resolve_conflict(
                result["conflict"].conflict_id,
                bundle_id=world.v0.bundle_id,
                at_s=30.0,
            )


if __name__ == "__main__":
    unittest.main()
