import unittest

from gluster_heal_splitbrain_validator.errors import ViolationCode
from gluster_heal_splitbrain_validator.fixtures import (
    ACL_NEW_FROM_B,
    ACL_OLD,
    build_base_world,
    inject_primary_split,
)
from gluster_heal_splitbrain_validator.legacy import LegacyHealer
from gluster_heal_splitbrain_validator.models import encode_acl
from gluster_heal_splitbrain_validator.scenarios import run_primary_legacy_scenario


class LegacyIncidentTests(unittest.TestCase):
    def test_canonical_legacy_scenario_reproduces_all_failure_modes(self):
        scenario = run_primary_legacy_scenario()
        self.assertTrue(scenario["ok"], scenario["summary"])
        result = scenario["evidence"]["result"]
        codes = result["codes"]
        for code in (
            ViolationCode.ARRIVAL_ORDER_SELECTION,
            ViolationCode.MIXED_BUNDLE_ASSEMBLY,
            ViolationCode.CLIENT_CONTENT_FLIP,
            ViolationCode.DIRECTORY_DUAL_ENTRY,
            ViolationCode.LATE_METADATA_OVERWRITE,
        ):
            self.assertIn(code, codes)

    def test_component_sources_come_from_different_bricks(self):
        world = build_base_world(with_other_volumes=False)
        va, vb = inject_primary_split(world)
        outcome = LegacyHealer(world.cluster).naive_heal_path(
            world.vid, world.path,
            data_arrival=[world.brick_a, world.brick_b],
            metadata_arrival=[world.brick_b, world.brick_a],
            xattr_arrival=[world.brick_b, world.brick_a],
            dir_arrival=[world.brick_b, world.brick_a],
            at_s=14.0,
        )
        self.assertEqual(outcome.choices["data"], world.brick_a)
        self.assertEqual(outcome.choices["xattrs_acl"], world.brick_b)
        mixed = outcome.mixed
        # Data blocks are A's new payload...
        self.assertEqual(mixed.data.digest, va.data.digest)
        self.assertIn(b"DATA-BLOCKS-FROM-BRICK-A", mixed.data.payload)
        # ...while the ACL is B's new ACL with bob granted.
        acl_blob = mixed.xattrs.get("system.posix_acl_access")
        self.assertEqual(acl_blob, vb.xattrs.get("system.posix_acl_access"))
        self.assertIn(b"user:bob:6", acl_blob)
        self.assertNotEqual(acl_blob, encode_acl(ACL_OLD))
        # The mixed file is not a coherent whole version.
        self.assertFalse(mixed.is_whole())
        self.assertGreaterEqual(len(mixed.provenance_ids()), 2)

    def test_client_observations_flip_between_digests(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        outcome = LegacyHealer(world.cluster).naive_heal_path(
            world.vid, world.path,
            data_arrival=[world.brick_a, world.brick_b],
            metadata_arrival=[world.brick_b, world.brick_a],
            xattr_arrival=[world.brick_b, world.brick_a],
            dir_arrival=[world.brick_b, world.brick_a],
        )
        self.assertGreaterEqual(outcome.adjacent_digest_changes(), 2)
        digests = [o.content_digest for o in outcome.observations if o.content_digest]
        self.assertIn(world.va.data.digest, digests)
        self.assertIn(world.vb.data.digest, digests)

    def test_directory_retains_two_versions(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        outcome = LegacyHealer(world.cluster).naive_heal_path(
            world.vid, world.path,
            data_arrival=[world.brick_a, world.brick_b],
            metadata_arrival=[world.brick_b, world.brick_a],
            xattr_arrival=[world.brick_b, world.brick_a],
            dir_arrival=[world.brick_b, world.brick_a],
        )
        self.assertGreaterEqual(len(outcome.dual_entries), 1)
        parent_dir_state = world.cluster.brick(world.brick_a).dirs["/"]
        self.assertTrue(parent_dir_state.alternate_versions)

    def test_late_restart_overwrites_completed_marker(self):
        world = build_base_world(with_other_volumes=False)
        inject_primary_split(world)
        healer = LegacyHealer(world.cluster)
        outcome = healer.naive_heal_path(
            world.vid, world.path,
            data_arrival=[world.brick_a, world.brick_b],
            metadata_arrival=[world.brick_b, world.brick_a],
            xattr_arrival=[world.brick_b, world.brick_a],
            dir_arrival=[world.brick_b, world.brick_a],
        )
        marker = outcome.completion_marker
        result = healer.late_rejoin_overwrite(
            outcome, world.vb, restart_brick_id=world.brick_b, at_s=20.0
        )
        self.assertEqual(result.code, ViolationCode.LATE_METADATA_OVERWRITE)
        self.assertEqual(result.completed_marker, marker)
        self.assertNotEqual(result.final_bundle_id, marker)
        for brick_id in (world.brick_a, world.brick_b):
            self.assertEqual(
                world.cluster.brick(brick_id).store[world.path].bundle_id,
                world.vb.bundle_id,
            )

    def test_new_acl_differs_from_old(self):
        from gluster_heal_splitbrain_validator.models import encode_acl
        self.assertNotEqual(encode_acl(ACL_OLD), encode_acl(ACL_NEW_FROM_B))


if __name__ == "__main__":
    unittest.main()
