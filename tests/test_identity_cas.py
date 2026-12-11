import unittest

from memcached_slab_rebalance_validator.engine import CacheNode
from memcached_slab_rebalance_validator.models import CasRequest, KeyId


class TenantIdentityTest(unittest.TestCase):
    def test_same_raw_key_is_isolated_by_tenant_and_namespace(self) -> None:
        node = CacheNode("identity-node")
        old_key = KeyId("tenant-a", "commerce", "shared")
        new_key = KeyId("tenant-b", "billing", "shared")
        node.set_value(old_key, b"tenant-a-value")
        node.set_value(new_key, b"tenant-b-value")

        old_hit = node.get(old_key)
        new_hit = node.get(new_key)
        self.assertIsNotNone(old_hit)
        self.assertIsNotNone(new_hit)
        self.assertEqual(old_hit.value, b"tenant-a-value")
        self.assertEqual(new_hit.value, b"tenant-b-value")
        self.assertNotEqual(old_hit.cas, new_hit.cas)
        node.release_lease(old_hit.lease_id)
        node.release_lease(new_hit.lease_id)


class CasFenceTest(unittest.TestCase):
    def setUp(self) -> None:
        self.node = CacheNode("cas-node")
        self.key = KeyId("tenant", "ns", "cas-key")
        self.first = self.node.set_value(self.key, b"v1")
        self.hit = self.node.get(self.key)
        assert self.hit is not None

    def test_wrong_expected_cas_does_not_mutate(self) -> None:
        result = self.node.compare_and_swap(
            CasRequest(
                request_id="bad-cas",
                key=self.key,
                expected_cas=self.hit.cas + 1000,
                value=b"must-not-write",
            )
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.error_code, "CAS_MISMATCH")
        current = self.node.get(self.key)
        assert current is not None
        self.assertEqual(current.value, b"v1")
        self.assertEqual(current.cas, self.hit.cas)
        self.node.release_lease(current.lease_id)

    def test_successful_cas_advances_monotonic_version_and_cas(self) -> None:
        result = self.node.compare_and_swap(
            CasRequest(
                request_id="good-cas",
                key=self.key,
                expected_cas=self.hit.cas,
                value=b"v2",
                expected_version=self.hit.version,
                lifecycle_id=self.hit.lifecycle_id,
            )
        )
        self.assertTrue(result.ok, result.detail)
        self.assertEqual(result.version, self.hit.version + 1)
        self.assertGreater(result.cas or 0, self.hit.cas)
        stale = self.node.compare_and_swap(
            CasRequest(
                request_id="stale-cas",
                key=self.key,
                expected_cas=self.hit.cas,
                value=b"stale",
            )
        )
        self.assertFalse(stale.ok)
        self.assertEqual(stale.error_code, "CAS_MISMATCH")

    def test_old_page_generation_fence_rejects_late_page_request(self) -> None:
        page_id = self.hit.page_id
        old_generation = self.hit.page_generation
        page = self.node.allocator.pages[page_id]
        page.generation += 1
        result = self.node.compare_and_swap(
            CasRequest(
                request_id="old-page-fence",
                key=self.key,
                expected_cas=self.hit.cas,
                value=b"old-page-write",
                source_page_id=page_id,
                source_page_generation=old_generation,
            )
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.error_code, "STALE_PAGE_FENCE")
        current = self.node.get(self.key)
        assert current is not None
        self.assertEqual(current.value, b"v1")
        self.node.release_lease(current.lease_id)

    def test_recreation_advances_lifecycle_and_old_cas_fails(self) -> None:
        old_cas = self.hit.cas
        self.assertTrue(self.node.evict_key(self.key))
        reborn = self.node.set_value(self.key, b"reborn")
        self.assertEqual(reborn.lifecycle_id, self.hit.lifecycle_id + 1)
        self.assertGreater(reborn.cas, old_cas)
        result = self.node.compare_and_swap(
            CasRequest(
                request_id="late-after-rebirth",
                key=self.key,
                expected_cas=old_cas,
                value=b"late-overwrite",
                lifecycle_id=self.hit.lifecycle_id,
            )
        )
        self.assertFalse(result.ok)
        self.assertEqual(result.error_code, "STALE_LIFECYCLE")
        current = self.node.get(self.key)
        assert current is not None
        self.assertEqual(current.value, b"reborn")
        self.node.release_lease(current.lease_id)


if __name__ == "__main__":
    unittest.main()
