import unittest

from memcached_slab_rebalance_validator.bounded import MemoryLimits
from memcached_slab_rebalance_validator.engine import CacheNode, RebalanceOrchestrator
from memcached_slab_rebalance_validator.errors import CapacityExceeded
from memcached_slab_rebalance_validator.models import KeyId
from memcached_slab_rebalance_validator.scenarios import run_primary_scenario


class PrimaryScenarioTest(unittest.TestCase):
    def test_primary_incident_chain_is_safe(self) -> None:
        result = run_primary_scenario()
        self.assertTrue(
            result["ok"],
            msg=[check for check in result["checks"] if not check["passed"]],
        )
        self.assertEqual(
            result["summary"]["passed_checks"],
            result["summary"]["check_count"],
        )
        self.assertLessEqual(result["summary"]["rebalance_duration_ms"], 5000.0)
        self.assertLessEqual(result["summary"]["rebalance_wall_ms"], 5000.0)
        self.assertEqual(result["cluster_issues"], [])
        self.assertEqual(result["traffic_errors"], [])


class RebalanceProtocolTest(unittest.TestCase):
    def test_page_has_one_ownership_state_and_read_snapshot_survives_zero(self) -> None:
        node = CacheNode("rebalance-node")
        key = KeyId("tenant", "ns", "snapshot-key")
        page = node.allocator.allocate_page("slab-64")
        node.set_value(key, b"before-zero", preferred_page_id=page.page_id)
        hit = node.get(key)
        assert hit is not None
        snapshot = hit.value
        old_generation = hit.page_generation

        orchestrator = RebalanceOrchestrator(node)
        job = orchestrator.plan(page_id=page.page_id, target_class_id="slab-256")
        completed = orchestrator.run_next()
        assert completed is not None
        self.assertEqual(completed.state.value, "completed")
        self.assertEqual(completed.migration_count, 1)
        self.assertLessEqual(completed.duration_ms or 0, 5000.0)

        page_after = node.allocator.pages[page.page_id]
        membership_count = sum(
            page.page_id in members for members in node.allocator.membership.values()
        )
        self.assertEqual(membership_count, 1)
        self.assertEqual(page_after.class_id, "slab-256")
        self.assertEqual(page_after.generation, old_generation + 1)
        self.assertEqual(page_after.marker_ids, [])
        self.assertEqual(page_after.zero_count, 1)
        self.assertEqual(snapshot, b"before-zero")

        current = node.get(key)
        assert current is not None
        self.assertEqual(current.value, b"before-zero")
        self.assertNotEqual(current.page_id, page.page_id)
        self.assertEqual(node.validate_invariants(), [])

    def test_rebalance_queue_hard_capacity(self) -> None:
        limits = MemoryLimits(max_rebalance_jobs=1)
        node = CacheNode("queue-node", limits)
        first_page = node.allocator.allocate_page("slab-64")
        second_page = node.allocator.allocate_page("slab-64")
        first_key = KeyId("t", "n", "first")
        second_key = KeyId("t", "n", "second")
        node.set_value(first_key, b"first", preferred_page_id=first_page.page_id)
        node.set_value(second_key, b"second", preferred_page_id=second_page.page_id)

        orchestrator = RebalanceOrchestrator(node)
        orchestrator.plan(page_id=first_page.page_id, target_class_id="slab-256")
        with self.assertRaises(CapacityExceeded):
            orchestrator.plan(page_id=second_page.page_id, target_class_id="slab-256")
        self.assertEqual(orchestrator.queue_report()["pending_jobs"], 1)
        self.assertEqual(orchestrator.queue_report()["rejected"], 1)


if __name__ == "__main__":
    unittest.main()
