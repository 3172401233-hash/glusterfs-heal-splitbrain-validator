import unittest

from gluster_heal_splitbrain_validator.scenarios import run_unaffected_volumes_scenario


class UnaffectedVolumesTests(unittest.TestCase):
    def test_other_volumes_keep_reading_and_writing(self):
        scenario = run_unaffected_volumes_scenario()
        self.assertTrue(scenario["ok"], scenario["summary"])
        passed = {c["id"]: c["passed"] for c in scenario["checks"]}
        self.assertTrue(passed["unaffected:vol-other-1-rw"])
        self.assertTrue(passed["unaffected:vol-other-2-rw"])
        self.assertTrue(passed["unaffected:isolation.vol-other-1"])
        self.assertTrue(passed["unaffected:isolation.vol-other-2"])
        self.assertTrue(passed["unaffected:no-fence-leak"])

    def test_other_volume_reads_succeed_directly_during_repair(self):
        from gluster_heal_splitbrain_validator.fixtures import build_base_world
        from gluster_heal_splitbrain_validator.fixtures import inject_primary_split

        world = build_base_world()
        inject_primary_split(world)
        world.coord.run_repair(world.vid, world.path, at_s=60.0)
        for other in world.other_volumes:
            bundle = world.coord.read(other["volume_id"], other["path"], at_s=61.0)
            self.assertEqual(bundle.bundle_id, other["bundle"].bundle_id)
            self.assertTrue(bundle.is_whole())


if __name__ == "__main__":
    unittest.main()
