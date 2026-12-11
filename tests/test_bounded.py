import unittest

from gluster_heal_splitbrain_validator.bounded import (
    BoundedMap,
    BoundedQueue,
    ByteBudget,
    MemoryLimits,
    RingBuffer,
)
from gluster_heal_splitbrain_validator.errors import CapacityExceeded


class BoundedMapTests(unittest.TestCase):
    def test_hard_cap_fails_closed(self):
        store = BoundedMap(max_size=2, name="test-map")
        store.put("a", 1)
        store.put("b", 2)
        with self.assertRaises(CapacityExceeded) as ctx:
            store.put("c", 3)
        self.assertEqual(ctx.exception.code, "CAPACITY_EXCEEDED")
        self.assertEqual(ctx.exception.details["limit"], 2)
        self.assertEqual(len(store), 2)

    def test_update_existing_key_does_not_consume_slot(self):
        store = BoundedMap(max_size=1)
        store.put("a", 1)
        store.put("a", 2)
        self.assertEqual(store["a"], 2)
        self.assertEqual(len(store), 1)

    def test_usage_snapshot(self):
        store = BoundedMap(max_size=3)
        store.put("a", 1)
        self.assertEqual(store.usage(), {"used": 1, "limit": 3})


class BoundedQueueTests(unittest.TestCase):
    def test_fifo_and_cap(self):
        queue = BoundedQueue(max_size=2, name="test-queue")
        queue.enqueue("one")
        queue.enqueue("two")
        self.assertEqual(queue.dequeue(), "one")
        queue.enqueue("three")
        self.assertEqual(len(queue), 2)
        with self.assertRaises(CapacityExceeded):
            queue.enqueue("four")

    def test_empty_dequeue_raises_index_error(self):
        queue = BoundedQueue(max_size=1)
        with self.assertRaises(IndexError):
            queue.dequeue()


class RingBufferTests(unittest.TestCase):
    def test_drops_oldest_and_counts(self):
        ring = RingBuffer(capacity=3, name="ring")
        for value in range(6):
            ring.append(value)
        self.assertEqual(ring.list(), [3, 4, 5])
        self.assertEqual(len(ring), 3)
        self.assertEqual(ring.dropped, 3)
        self.assertEqual(ring.appended, 6)


class ByteBudgetTests(unittest.TestCase):
    def test_reserve_release_and_peak(self):
        budget = ByteBudget(max_bytes=100)
        budget.reserve(60)
        budget.reserve(40)
        with self.assertRaises(CapacityExceeded):
            budget.reserve(1)
        budget.release(40)
        self.assertEqual(budget.used, 60)
        budget.reserve(40)
        self.assertEqual(budget.used, 100)
        self.assertEqual(budget.peak, 100)


class MemoryLimitsTests(unittest.TestCase):
    def test_defaults_are_real_finite_limits(self):
        limits = MemoryLimits()
        for value in (
            limits.max_heal_items,
            limits.max_conflict_files,
            limits.max_bricks,
            limits.max_pending_directories,
            limits.max_bundle_buffer_bytes,
        ):
            self.assertIsInstance(value, int)
            self.assertGreater(value, 0)
        limits.validate()

    def test_invalid_limits_rejected(self):
        with self.assertRaises(ValueError):
            MemoryLimits(max_heal_items=0).validate()


if __name__ == "__main__":
    unittest.main()
