import unittest

from gluster_heal_splitbrain_validator.errors import PathFenced
from gluster_heal_splitbrain_validator.fixtures import (
    build_base_world,
    inject_primary_split,
)
from gluster_heal_splitbrain_validator.models import FileBundle


class FenceTests(unittest.TestCase):
    def setUp(self):
        self.world = build_base_world()
        inject_primary_split(self.world)
        self.cluster = self.world.cluster
        self.coord = self.world.coord

    def test_begin_repair_installs_monotonic_epoch_fence(self):
        first = self.coord.begin_repair(self.world.vid, self.world.path, at_s=20.0)
        self.assertEqual(first.heal_epoch, 1)
        self.assertIs(self.coord.is_fenced(self.world.vid, self.world.path), first)
        second = self.coord.begin_repair(self.world.vid, "/other.txt", at_s=20.1)
        self.assertEqual(second.heal_epoch, 2)
        self.assertEqual(self.cluster.volume(self.world.vid).repair_epoch, 2)

    def test_old_brick_commit_rejected_after_repair_starts(self):
        fence = self.coord.begin_repair(self.world.vid, self.world.path, at_s=20.0)
        result = self.coord.receive_brick_commit(
            self.world.brick_a, self.world.va, at_s=20.1
        )
        self.assertFalse(result.accepted)
        self.assertEqual(result.rejection.code, "PATH_FENCED")
        self.assertEqual(result.rejection.action, "reject")
        # The rejected commit never mutated the brick store.
        self.assertEqual(
            self.cluster.brick(self.world.brick_a).store[self.world.path].bundle_id,
            self.world.va.bundle_id,
        )
        # Fence acknowledgement does not weaken enforcement.
        self.coord.ack_fence(self.world.brick_a, fence, at_s=20.2)
        again = self.coord.receive_brick_commit(
            self.world.brick_a, self.world.va, at_s=20.3
        )
        self.assertEqual(again.rejection.code, "PATH_FENCED")

    def test_mediated_client_write_raises_while_fenced(self):
        self.coord.begin_repair(self.world.vid, self.world.path, at_s=20.0)
        probe = FileBundle.make(
            self.world.path, payload=b"blocked\n", brick_id="client",
            commit_seq=9, clock_s=20.2, gfid=self.world.v0.gfid,
        )
        with self.assertRaises(PathFenced):
            self.coord.submit_client_write(self.world.vid, probe, at_s=20.2)

    def test_fence_is_scoped_to_volume_and_path(self):
        self.coord.begin_repair(self.world.vid, self.world.path, at_s=20.0)
        other = self.world.other_volumes[0]
        other_vid, other_path = other["volume_id"], other["path"]
        self.assertIsNone(self.coord.is_fenced(other_vid, other_path))
        bundle = FileBundle.make(
            other_path, payload=b"other volume keeps working\n",
            brick_id=other["brick_ids"][0], commit_seq=2, clock_s=21.0,
            gfid=f"gfid-{other_vid}", lineage=(other["bundle"].bundle_id,),
        )
        accepted = self.coord.submit_client_write(other_vid, bundle, at_s=21.0)
        read_back = self.coord.read(other_vid, other_path, at_s=21.1)
        self.assertEqual(accepted.bundle_id, bundle.bundle_id)
        self.assertEqual(read_back.bundle_id, bundle.bundle_id)
        # Other-volume traffic produces no rejection records; the fence did not
        # leak beyond the fenced (volume, path) key.
        self.assertEqual(self.coord.rejected_codes(), [])
        self.assertIsNotNone(self.coord.is_fenced(self.world.vid, self.world.path))

    def test_fence_releases_after_commit(self):
        world = build_base_world(with_other_volumes=False)
        result = world.coord.run_repair(world.vid, world.path, at_s=30.0)
        self.assertEqual(result["outcome"], "committed")
        self.assertIsNone(world.coord.is_fenced(world.vid, world.path))
        # A new legitimate write is accepted after the fence releases.
        newer = FileBundle.make(
            world.path, payload=b"post-heal new write\n", brick_id=world.brick_a,
            commit_seq=3, clock_s=31.0, gfid=world.v0.gfid,
            lineage=(world.v0.bundle_id,),
        )
        accepted = world.coord.submit_client_write(world.vid, newer, at_s=31.0)
        self.assertEqual(accepted.bundle_id, newer.bundle_id)


if __name__ == "__main__":
    unittest.main()
