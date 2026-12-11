import unittest

from gluster_heal_splitbrain_validator.fixtures import build_causal_world
from gluster_heal_splitbrain_validator.scenarios import run_late_rejoin_scenario


class LateRejoinTests(unittest.TestCase):
    def test_scenario_all_checks_pass(self):
        scenario = run_late_rejoin_scenario()
        self.assertTrue(scenario["ok"], scenario["summary"])

    def test_restarted_brick_stale_push_rejected_and_resynced(self):
        world = build_causal_world(seed=11)
        cluster, coord = world.cluster, world.coord
        result = coord.run_repair(world.vid, world.path, at_s=50.0)
        record = result["record"]
        winner_id = record.authoritative_bundle_id

        cluster.restart_brick(world.brick_b, at_s=51.0)
        push = coord.receive_brick_commit(world.brick_b, world.v0, at_s=51.2)
        self.assertFalse(push.accepted)
        self.assertEqual(push.rejection.code, "STALE_HEAL_EPOCH")
        self.assertEqual(push.rejection.action, "resync")
        # A pending directory sync task was queued.
        self.assertGreaterEqual(len(coord.pending_dirs), 1)

        synced = coord.reconcile_brick(world.brick_b, at_s=51.5)
        self.assertEqual(synced, [world.path])
        self.assertEqual(cluster.brick(world.brick_b).state, "online")
        self.assertEqual(
            cluster.brick(world.brick_b).store[world.path].bundle_id, winner_id
        )

        # The completed heal record is untouched and the same stale push is
        # still rejected after reconciliation.
        again = coord.receive_brick_commit(world.brick_b, world.v0, at_s=52.0)
        self.assertFalse(again.accepted)
        self.assertEqual(again.rejection.code, "STALE_HEAL_EPOCH")
        self.assertEqual(
            coord.heal_records.require(record.heal_id).authoritative_bundle_id,
            winner_id,
        )

    def test_same_heal_replay_is_idempotent(self):
        world = build_causal_world(seed=13)
        coord = world.coord
        result = coord.run_repair(world.vid, world.path, at_s=50.0)
        fence = result["fence"]
        record = result["record"]
        seq_before = coord._publish_seq
        replay = coord.apply_winner(
            fence, world.va, decision="causal-descendant", at_s=50.5
        )
        self.assertIs(replay, record)
        self.assertEqual(coord._publish_seq, seq_before)
        self.assertEqual(len(coord.heal_records), 1)

    def test_new_descendant_write_from_rejoined_brick_is_accepted(self):
        world = build_causal_world(seed=17)
        coord = world.coord
        coord.run_repair(world.vid, world.path, at_s=50.0)
        # A genuinely new write that descends from the published authority is
        # a new version, not a late overwrite.
        from gluster_heal_splitbrain_validator.models import FileBundle

        newer = FileBundle.make(
            world.path, payload=b"legitimate post-heal descendant write\n",
            brick_id=world.brick_b, commit_seq=3, clock_s=55.0, gfid=world.v0.gfid,
            lineage=(world.va.bundle_id,),
        )
        push = coord.receive_brick_commit(world.brick_b, newer, at_s=55.0)
        self.assertTrue(push.accepted)
        self.assertEqual(coord.read(world.vid, world.path, at_s=55.1).bundle_id,
                         newer.bundle_id)


if __name__ == "__main__":
    unittest.main()
