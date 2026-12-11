import unittest

from memcached_slab_rebalance_validator.chaos import run_chaos_suite
from memcached_slab_rebalance_validator.stress import run_concurrency_stress


class ChaosTest(unittest.TestCase):
    def test_four_deterministic_chaos_seeds_pass(self) -> None:
        result = run_chaos_suite(case_count=4, steps=20)
        self.assertTrue(result["ok"], msg=result["violations"])
        self.assertEqual(result["case_count"], 4)


class ConcurrencyTest(unittest.TestCase):
    def test_small_real_thread_stress_is_clean(self) -> None:
        result = run_concurrency_stress(cases=1, threads=4)
        self.assertTrue(result["ok"], msg=result["violations"])
        self.assertEqual(result["cases"], 1)
        self.assertLess(result["duration_ms"], 5000.0)
        case = result["results"][0]
        self.assertTrue(case["threads_drained"])
        self.assertEqual(case["thread_errors"], [])
        self.assertEqual(case["cluster_issues"], [])
        self.assertEqual(case["rebalance"]["state"], "completed")
        self.assertLessEqual(case["rebalance"]["duration_ms"], 5000.0)


if __name__ == "__main__":
    unittest.main()
