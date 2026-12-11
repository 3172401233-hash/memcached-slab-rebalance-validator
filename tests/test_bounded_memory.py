import unittest

from memcached_slab_rebalance_validator.bounded import (
    BoundedQueue,
    BoundedRing,
    HardBoundedMap,
    MemoryBudget,
    MemoryLimits,
)
from memcached_slab_rebalance_validator.engine import CacheNode
from memcached_slab_rebalance_validator.errors import CapacityExceeded
from memcached_slab_rebalance_validator.models import EntryRecord, KeyId
from memcached_slab_rebalance_validator.slab import SlabAllocator


class BoundedContainerTest(unittest.TestCase):
    def test_slo_and_memory_limits_match_task(self) -> None:
        limits = MemoryLimits()
        self.assertEqual(limits.rebalance_deadline_ms, 5000.0)
        self.assertAlmostEqual(limits.throughput_min_ratio, 0.75)
        self.assertAlmostEqual(limits.p99_max_ratio, 1.15)
        for value in (
            limits.max_slab_pages,
            limits.max_entry_markers,
            limits.max_cas_states,
            limits.max_rebalance_jobs,
        ):
            self.assertGreater(value, 0)
        self.assertGreater(limits.total_byte_limit(), 0)

    def test_queue_enforces_count_and_bytes(self) -> None:
        queue = BoundedQueue[int](capacity=2, item_bytes=10, byte_limit=20)
        queue.append(1)
        queue.append(2)
        with self.assertRaises(CapacityExceeded):
            queue.append(3)
        self.assertEqual(queue.rejected, 1)
        self.assertEqual(queue.popleft(), 1)
        queue.append(3, size=10)
        self.assertEqual(len(queue), 2)

    def test_hard_map_fails_closed_for_new_key(self) -> None:
        values = HardBoundedMap[str, int](capacity=2)
        values["a"] = 1
        values["b"] = 2
        with self.assertRaises(CapacityExceeded):
            values["c"] = 3
        self.assertEqual(values.rejected, 1)
        self.assertEqual(set(values.keys()), {"a", "b"})

    def test_ring_evicts_old_items(self) -> None:
        ring = BoundedRing[int](capacity=2)
        ring.append(1)
        ring.append(2)
        ring.append(3)
        self.assertEqual(ring.snapshot(), [2, 3])
        self.assertEqual(ring.evicted, 1)

    def test_memory_budget_peak_and_rejection(self) -> None:
        budget = MemoryBudget(limit_bytes=10)
        budget.reserve(6)
        budget.reserve(4)
        with self.assertRaises(CapacityExceeded):
            budget.reserve(1)
        self.assertEqual(budget.peak_bytes, 10)
        self.assertEqual(budget.rejections, 1)
        budget.release(4)
        budget.reserve(4)
        self.assertEqual(budget.used_bytes, 10)


class SlabMemoryCapTest(unittest.TestCase):
    def test_slab_page_and_marker_caps_are_real(self) -> None:
        limits = MemoryLimits(
            max_slab_pages=2,
            slab_page_bytes=4096,
            max_entry_markers=2,
            entry_marker_bytes=128,
            max_cas_states=4,
            max_rebalance_jobs=2,
        )
        allocator = SlabAllocator(limits)
        first = allocator.allocate_page("slab-64")
        second = allocator.allocate_page("slab-64")
        with self.assertRaises(CapacityExceeded):
            allocator.allocate_page("slab-64")

        key = KeyId("tenant", "ns", "key")
        entry = EntryRecord(
            key=key,
            lifecycle_id=1,
            version=1,
            cas=1,
            value=b"value",
            created_tick=0,
            updated_tick=0,
        )
        allocator.allocate_marker(first, key, entry)
        allocator.allocate_marker(second, key, entry)
        with self.assertRaises(CapacityExceeded):
            allocator.allocate_marker(first, KeyId("tenant", "ns", "other"), entry)

        report = allocator.memory_report()
        self.assertLessEqual(report["slab_pages"]["entries"], 2)
        self.assertLessEqual(report["slab_pages"]["bytes"], limits.slab_page_byte_limit)
        self.assertLessEqual(report["entry_markers"]["entries"], 2)
        self.assertLessEqual(report["entry_markers"]["bytes"], limits.entry_marker_byte_limit)

    def test_node_memory_report_stays_within_limits(self) -> None:
        node = CacheNode("bounded-node", MemoryLimits())
        for index in range(20):
            node.set_value(KeyId("tenant", "ns", f"key-{index}"), f"value-{index}".encode())
        report = node.memory_report()
        for category, stats in report.items():
            self.assertLessEqual(stats["entries"], stats["entry_limit"], category)
            self.assertLessEqual(stats["bytes"], stats["byte_limit"], category)
        self.assertEqual(node.validate_invariants(), [])


if __name__ == "__main__":
    unittest.main()
