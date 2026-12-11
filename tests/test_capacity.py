import unittest

from gluster_heal_splitbrain_validator.bounded import MemoryLimits
from gluster_heal_splitbrain_validator.errors import CapacityExceeded
from gluster_heal_splitbrain_validator.fixtures import build_base_world
from gluster_heal_splitbrain_validator.scenarios import run_capacity_scenario


class CapacityScenarioTests(unittest.TestCase):
    def test_capacity_scenario_all_caps_enforced(self):
        scenario = run_capacity_scenario()
        self.assertTrue(scenario["ok"], scenario["summary"])
        ids = {c["id"] for c in scenario["checks"]}
        for expected in (
            "capacity:volumes",
            "capacity:brick-states",
            "capacity:heal-items",
            "capacity:conflict-files",
            "capacity:pending-directories",
            "capacity:buffer-bytes",
            "capacity:event-ring-evicts",
            "capacity:usage-snapshot",
        ):
            self.assertIn(expected, ids)

    def test_four_named_stores_have_real_limits(self):
        limits = MemoryLimits(
            max_heal_items=1,
            max_conflict_files=1,
            max_bricks=2,
            max_pending_directories=1,
        )
        world = build_base_world(limits=limits, with_other_volumes=False)
        coord = world.coord
        # Topology already uses the two brick slots.
        with self.assertRaises(CapacityExceeded):
            world.cluster.add_brick("brick-overflow", world.vid)
        coord.begin_repair(world.vid, "/a", at_s=1.0)
        with self.assertRaises(CapacityExceeded):
            coord.begin_repair(world.vid, "/b", at_s=1.1)
        from gluster_heal_splitbrain_validator.models import ConflictRecord

        record = ConflictRecord(
            conflict_id="cf-1", volume_id=world.vid, path="/a",
            marker_path="/a.marker", heal_epoch=1,
            candidate_bundle_ids=("x", "y"),
            candidate_bricks=(world.brick_a, world.brick_b),
            reason="test", created_s=0.0,
        )
        coord.conflicts.put("cf-1", record)
        with self.assertRaises(CapacityExceeded):
            coord.conflicts.put("cf-2", record)
        from gluster_heal_splitbrain_validator.models import DirSyncTask

        coord.pending_dirs.enqueue(
            DirSyncTask("t1", world.vid, "/", world.brick_a, 1, 0.0)
        )
        with self.assertRaises(CapacityExceeded):
            coord.pending_dirs.enqueue(
                DirSyncTask("t2", world.vid, "/", world.brick_b, 1, 0.0)
            )
        usage = coord.memory_usage()
        self.assertLessEqual(usage["heal_items"]["used"], limits.max_heal_items)
        self.assertLessEqual(usage["conflict_files"]["used"], limits.max_conflict_files)
        self.assertLessEqual(usage["brick_states"]["used"], limits.max_bricks)
        self.assertLessEqual(
            usage["pending_directories"]["used"], limits.max_pending_directories
        )


if __name__ == "__main__":
    unittest.main()
