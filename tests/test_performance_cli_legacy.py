import json
import tempfile
import unittest
from pathlib import Path

from memcached_slab_rebalance_validator.cli import main
from memcached_slab_rebalance_validator.legacy import run_legacy_incident
from memcached_slab_rebalance_validator.performance import (
    measure_wallclock_probe,
    percentile,
    run_modeled_slo,
)


class PerformanceTest(unittest.TestCase):
    def test_percentile_interpolation(self) -> None:
        self.assertEqual(percentile([1, 2, 3, 4], 0), 1)
        self.assertEqual(percentile([1, 2, 3, 4], 100), 4)
        self.assertAlmostEqual(percentile([1, 2, 3, 4], 50), 2.5)

    def test_modeled_slo_gates(self) -> None:
        result = run_modeled_slo(operations=2000)
        self.assertTrue(result["passed"])
        self.assertGreaterEqual(
            result["ratios"]["throughput_safe_over_baseline"], 0.75
        )
        self.assertLessEqual(result["ratios"]["p99_safe_over_baseline"], 1.15)
        self.assertLessEqual(result["rebalance_model"]["modeled_duration_ms"], 5000)

    def test_wall_probe_is_healthy(self) -> None:
        result = measure_wallclock_probe(operations=64, repetitions=1)
        self.assertTrue(result["smoke_passed"], result["critical_violations"])
        self.assertEqual(result["critical_violations"], [])
        self.assertLess(result["safe_total_wall_ms"], 5000)


class LegacyNegativeTest(unittest.TestCase):
    def test_legacy_reproduces_all_failure_classes(self) -> None:
        result = run_legacy_incident()
        self.assertTrue(result["reproduced"])
        required = {
            "DUAL_SLAB_CLASS_OWNERSHIP",
            "RETURNED_HIT_CORRUPTED_BY_PAGE_CLEAR",
            "CROSS_TENANT_RAW_KEY_LEAK",
            "OLD_CAS_OVERWRITES_REINCARNATED_VERSION",
            "STALE_LRU_RESURRECTS_EXPIRED",
            "STALE_REPLICATION_OVERWRITES_NEW",
            "UNBOUNDED_CACHE_STATE",
        }
        self.assertTrue(required.issubset(set(result["codes"])))
        self.assertIn("new-tenant-beta-value", result["counters"]["cross_tenant_leaked_value"])
        self.assertEqual(result["counters"]["resurrected_lru_value"], "expired-cache-payload")


class CliAcceptanceTest(unittest.TestCase):
    def test_quick_acceptance_cli_writes_valid_report(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "report.json"
            exit_code = main(["acceptance", "--quick", "--output", str(output)])
            self.assertEqual(exit_code, 0)
            report = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(report["ok"])
            self.assertEqual(report["passed_checks"], report["total_checks"])
            self.assertGreaterEqual(report["total_checks"], 40)

    def test_legacy_cli_returns_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "legacy.json"
            exit_code = main(["legacy", "--output", str(output)])
            self.assertEqual(exit_code, 0)
            payload = json.loads(output.read_text(encoding="utf-8"))
            self.assertTrue(payload["reproduced"])


if __name__ == "__main__":
    unittest.main()
