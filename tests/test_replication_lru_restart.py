import unittest

from memcached_slab_rebalance_validator.engine import CacheCluster, CacheNode
from memcached_slab_rebalance_validator.models import (
    CasRequest,
    EntryStatus,
    ReplicationKind,
    ReplicationMessage,
    KeyId,
)


class ReplicationOrderingTest(unittest.TestCase):
    def test_late_replication_with_lower_cas_is_rejected(self) -> None:
        cluster = CacheCluster(node_ids=("rep-a", "rep-b"), cas_start=100)
        source = cluster.nodes["rep-a"]
        target = cluster.nodes["rep-b"]
        key = KeyId("tenant", "ns", "replica")
        first = source.set_value(key, b"v1")
        second = source.compare_and_swap(
            CasRequest(
                request_id="rep-cas-v2",
                key=key,
                expected_cas=first.cas,
                value=b"v2",
            )
        )
        self.assertTrue(second.ok)
        late = ReplicationMessage(
            message_id="late-v1",
            kind=ReplicationKind.ENTRY_UPSERT,
            source_node_id="rep-a",
            source_epoch=1,
            tick=0,
            key=key,
            cas=first.cas,
            version=1,
            lifecycle_id=1,
            value=b"late-v1",
        )
        outcome = target.apply_replication(late)
        self.assertFalse(outcome["applied"])
        self.assertEqual(outcome["reason"], "stale_cas")
        hit = target.get(key)
        assert hit is not None
        self.assertEqual(hit.value, b"v2")
        self.assertEqual(hit.cas, second.cas)
        target.release_lease(hit.lease_id)
        self.assertEqual(cluster.validate(), [])


class LruFenceTest(unittest.TestCase):
    def test_late_lru_report_does_not_resurrect_expired_entry(self) -> None:
        cluster = CacheCluster(node_ids=("lru-a", "lru-b"))
        source = cluster.nodes["lru-a"]
        target = cluster.nodes["lru-b"]
        key = KeyId("tenant", "sessions", "expired")
        source.set_value(key, b"expired-value", ttl_ticks=1)
        report = source.build_lru_reports()[0]
        report.value = b"full-payload-carried-by-lru"

        cluster.clock.advance(ticks=2)
        self.assertEqual(source.expire_due(), 1)
        self.assertEqual(target.expire_due(), 1)

        self.assertFalse(target.apply_lru_report(report))
        self.assertIsNone(target.get(key))
        fence = target.fences[key]
        self.assertEqual(fence.status, EntryStatus.EXPIRED)
        self.assertNotIn(key, target.index)
        self.assertGreaterEqual(target.counters.stale_lru_rejected, 1)
        self.assertEqual(cluster.validate(), [])

    def test_lru_report_updates_only_existing_identity(self) -> None:
        node = CacheNode("lru-metadata")
        key = KeyId("tenant", "ns", "live")
        node.set_value(key, b"live-value")
        report = node.build_lru_reports()[0]
        report.last_access_tick = 1234
        report.access_count = 9
        self.assertTrue(node.apply_lru_report(report))
        marker = node.allocator.markers[node.index[key].marker_id]
        self.assertEqual(marker.entry.last_access_tick, 1234)
        self.assertEqual(marker.entry.access_count, 9)
        self.assertEqual(marker.entry.value, b"live-value")


class RollingRestartTest(unittest.TestCase):
    def test_restart_rebuilds_latest_highest_cas_and_fences_old_lru(self) -> None:
        cluster = CacheCluster(node_ids=("restart-a", "restart-b", "restart-c"), cas_start=300)
        key = KeyId("tenant", "ns", "restart-key")
        unaffected = KeyId("platform", "analytics", "unaffected")
        first = cluster.nodes["restart-a"].set_value(key, b"before-restart")
        cluster.nodes["restart-a"].compare_and_swap(
            CasRequest(
                request_id="restart-cas",
                key=key,
                expected_cas=first.cas,
                value=b"after-cas",
            )
        )
        cluster.nodes["restart-a"].set_value(unaffected, b"analytics-hit")

        old_node, new_node, rebuild = cluster.restart_node("restart-b")
        self.assertEqual(new_node.epoch, old_node.epoch + 1)
        self.assertEqual(rebuild["installed_keys"], rebuild["candidate_keys"])
        hit = new_node.get(key)
        assert hit is not None
        self.assertEqual(hit.value, b"after-cas")
        new_node.release_lease(hit.lease_id)
        analytics = new_node.get(unaffected)
        assert analytics is not None
        self.assertEqual(analytics.value, b"analytics-hit")
        new_node.release_lease(analytics.lease_id)

        stale_report = cluster.nodes["restart-a"].build_lru_reports()
        key_report = next(report for report in stale_report if report.key == key)
        key_report.cas = 1
        key_report.version = 1
        key_report.lifecycle_id = 1
        self.assertFalse(new_node.apply_lru_report(key_report))
        self.assertEqual(cluster.validate(), [])


if __name__ == "__main__":
    unittest.main()
