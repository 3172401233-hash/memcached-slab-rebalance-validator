"""Strict JSON acceptance gate for the slab rebalance validator."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import __version__
from .bounded import BoundedQueue, MemoryLimits
from .chaos import run_chaos_suite
from .legacy import run_legacy_incident
from .performance import measure_wallclock_probe, run_modeled_slo
from .scenarios import run_primary_scenario
from .stress import run_concurrency_stress

DEFAULT_REPORT_PATH = "artifacts/memcached-slab-rebalance-report.json"


def _add_check(
    checks: list[dict[str, Any]],
    check_id: str,
    title: str,
    passed: bool,
    detail: str = "",
    evidence: dict[str, Any] | None = None,
) -> bool:
    checks.append(
        {
            "id": check_id,
            "title": title,
            "passed": bool(passed),
            "detail": detail,
            "evidence": evidence or {},
        }
    )
    return bool(passed)


def _bounded_container_self_check() -> dict[str, Any]:
    queue = BoundedQueue[str](capacity=2, item_bytes=16)
    queue.append("job-1")
    queue.append("job-2")
    overflow_rejected = False
    try:
        queue.append("job-3")
    except Exception as exc:
        overflow_rejected = type(exc).__name__ == "CapacityExceeded"
    limits = MemoryLimits()
    return {
        "queue_count_within_capacity": len(queue) == 2,
        "overflow_fail_closed": overflow_rejected and queue.rejected == 1,
        "limits": {
            "max_slab_pages": limits.max_slab_pages,
            "max_entry_markers": limits.max_entry_markers,
            "max_cas_states": limits.max_cas_states,
            "max_rebalance_jobs": limits.max_rebalance_jobs,
            "rebalance_deadline_ms": limits.rebalance_deadline_ms,
            "throughput_min_ratio": limits.throughput_min_ratio,
            "p99_max_ratio": limits.p99_max_ratio,
        },
    }


def run_acceptance(
    *,
    output: str | Path | None = DEFAULT_REPORT_PATH,
    strict: bool = False,
    quick: bool = False,
    chaos_cases: int | None = None,
) -> dict[str, Any]:
    limits = MemoryLimits()
    scenario = run_primary_scenario()
    legacy = run_legacy_incident()
    slo = run_modeled_slo()
    probe = measure_wallclock_probe(operations=256 if quick else 512, repetitions=1 if quick else 2)
    stress = run_concurrency_stress(cases=1 if quick else 2, threads=8)
    chaos = run_chaos_suite(
        case_count=4 if quick else (chaos_cases or 16),
        steps=16 if quick else 24,
    )
    bounds = _bounded_container_self_check()

    checks: list[dict[str, Any]] = list(scenario["checks"])
    scenario_passed = {check["id"]: check["passed"] for check in scenario["checks"]}

    def gate(
        check_id: str,
        title: str,
        passed: bool,
        detail: str = "",
        evidence: dict[str, Any] | None = None,
    ) -> bool:
        return _add_check(checks, check_id, title, passed, detail, evidence)

    gate(
        "acceptance-primary-scenario",
        "主故障链 16 个确定性检查全部通过",
        scenario["ok"] and scenario["summary"]["passed_checks"] == scenario["summary"]["check_count"],
        f"{scenario['summary']['passed_checks']}/{scenario['summary']['check_count']}",
        scenario["summary"],
    )
    gate(
        "acceptance-legacy-negative-control",
        "故意缺陷的 legacy 对照复现全部故障类别",
        legacy["reproduced"],
        ",".join(legacy["codes"]),
        {"codes": legacy["codes"], "counters": legacy["counters"]},
    )
    for code in legacy["required_codes"]:
        gate(
            f"legacy-code-{code.lower()}",
            f"负向对照包含 {code}",
            code in legacy["codes"],
            "legacy violation code reproduced",
        )
    gate(
        "acceptance-modeled-slo",
        "确定性 SLO 成本模型满足吞吐和 P99 门槛",
        slo["passed"],
        json.dumps(slo["ratios"], ensure_ascii=False),
        {"ratios": slo["ratios"], "thresholds": slo["thresholds"]},
    )
    gate(
        "acceptance-wallclock-probe",
        "真实安全代码路径探针无不变量违规且总耗时低于 5 秒",
        probe["smoke_passed"],
        f"wall={probe['safe_total_wall_ms']}ms p99={probe['latency_p99_us']}us",
        {key: value for key, value in probe.items() if key not in {"memory"}},
    )
    gate(
        "acceptance-concurrency-stress",
        "真实线程并发读/CAS/复制/重平衡压力无违规",
        stress["ok"],
        f"cases={stress['cases']} duration={stress['duration_ms']}ms violations={len(stress['violations'])}",
        {"violations": stress["violations"], "results": [
            {"case": item["case"], "traffic": item["traffic"], "rebalance": item["rebalance"]}
            for item in stress["results"]
        ]},
    )
    gate(
        "acceptance-chaos-suite",
        f"{chaos['case_count']} 个固定混沌种子全部通过",
        chaos["ok"],
        f"violations={len(chaos['violations'])}",
        {"case_count": chaos["case_count"], "violations": chaos["violations"]},
    )
    for result in chaos["results"]:
        gate(
            f"chaos-seed-{result['seed']}",
            f"混沌种子 {result['seed']} 状态机不变量成立",
            result["ok"],
            (
                f"actions={result['actions']} rebalances={result['rebalances']} "
                f"restarts={result['restarts']} rejections={result['expected_rejections']}"
            ),
            {
                "errors": result["errors"],
                "invariant_issues": result["invariant_issues"],
                "memory_ok": result["memory_ok"],
            },
        )
    for result in stress["results"]:
        gate(
            f"stress-case-{result['case']}",
            f"并发压力案例 {result['case']} 线程全部退出且重平衡完成",
            not result["thread_errors"]
            and result["threads_drained"]
            and not result["cluster_issues"]
            and result["rebalance"]["state"] == "completed",
            json.dumps(result["traffic"], ensure_ascii=False),
            {"traffic": result["traffic"], "rebalance": result["rebalance"]},
        )

    requirement_checks = {
        "same-key-version-one-valid-entry": (
            scenario["cluster_issues"] == []
            and scenario_passed["primary-migrated-versions-preserved"]
            and scenario_passed["primary-evicted-key-reincarnation-fenced"]
        ),
        "old-page-old-cas-cannot-overwrite-new-version": (
            scenario_passed["primary-late-old-cas-rejected-cross-tenant-chain"]
            and scenario_passed["primary-evicted-key-reincarnation-fenced"]
        ),
        "cross-tenant-no-wrong-delivery": scenario_passed[
            "primary-recycled-page-new-tenant"
        ],
        "page-no-dual-slab-ownership": scenario_passed[
            "primary-page-single-slab-ownership"
        ],
        "returned-hit-immune-to-later-zero": scenario_passed[
            "primary-returned-hit-snapshot-survives-zero"
        ],
        "stale-lru-cannot-resurrect-expired": scenario_passed[
            "primary-stale-lru-cannot-resurrect-expired"
        ],
        "late-replication-cannot-overwrite": scenario_passed[
            "primary-late-replication-cas-ordered"
        ],
        "rebalance-within-5-seconds": (
            scenario["summary"]["rebalance_duration_ms"] <= limits.rebalance_deadline_ms
            and scenario["summary"]["rebalance_wall_ms"] <= limits.rebalance_deadline_ms
        ),
        "throughput-at-least-75-percent": slo["ratios"][
            "throughput_safe_over_baseline"
        ]
        >= limits.throughput_min_ratio,
        "p99-increase-at-most-15-percent": slo["ratios"]["p99_safe_over_baseline"]
        <= limits.p99_max_ratio,
        "memory-has-real-bounds": scenario["summary"]["memory_within_limits"]
        and bounds["overflow_fail_closed"],
        "unaffected-namespace-keeps-hits": scenario_passed[
            "primary-unaffected-namespace-hits"
        ],
        "rolling-restart-safe": scenario_passed["primary-rolling-restart-rebuilds-and-fences"],
        "concurrent-traffic-clean": scenario_passed["primary-concurrent-traffic-clean"],
    }
    requirement_titles = {
        "same-key-version-one-valid-entry": "同一 key/version 仅一个有效条目",
        "old-page-old-cas-cannot-overwrite-new-version": "旧页面和旧 CAS 不能覆盖新版本",
        "cross-tenant-no-wrong-delivery": "租户隔离且不向其他租户返回条目",
        "page-no-dual-slab-ownership": "页面重分配不出现双所有权状态",
        "returned-hit-immune-to-later-zero": "已返回读快照不受后续清零影响",
        "stale-lru-cannot-resurrect-expired": "迟到 LRU 状态不能复活过期/驱逐条目",
        "late-replication-cannot-overwrite": "迟到跨节点复制不能覆盖新版本",
        "rebalance-within-5-seconds": "重平衡 5 秒内完成",
        "throughput-at-least-75-percent": "吞吐不低于基线 75%",
        "p99-increase-at-most-15-percent": "P99 增幅不超过 15%",
        "memory-has-real-bounds": "页面/标记/CAS/队列内存有真实上限",
        "unaffected-namespace-keeps-hits": "未受影响 namespace 保持命中",
        "rolling-restart-safe": "滚动重启后重建和栅栏正确",
        "concurrent-traffic-clean": "真实并发流量无不变量违规",
    }
    for requirement_id, passed in requirement_checks.items():
        gate(
            f"requirement-{requirement_id}",
            requirement_titles[requirement_id],
            passed,
            "see linked scenario, chaos, stress and SLO evidence",
        )

    category_names = sorted({
        category
        for node_report in scenario["memory"].values()
        for category in node_report
    })
    for category in category_names:
        category_ok = True
        details: dict[str, Any] = {}
        for node_id, node_report in scenario["memory"].items():
            stats = node_report.get(category)
            if stats is None:
                continue
            category_ok = (
                category_ok
                and stats["entries"] <= stats["entry_limit"]
                and stats["bytes"] <= stats["byte_limit"]
            )
            details[node_id] = stats
        gate(
            f"memory-category-{category}",
            f"内存类别 {category} 未超过硬上限",
            category_ok,
            json.dumps(details, ensure_ascii=False)[:1200],
            {"category": category, "nodes": details},
        )

    gate(
        "bounded-container-fail-closed",
        "有界队列在溢出时拒绝而不是无限增长",
        bounds["queue_count_within_capacity"] and bounds["overflow_fail_closed"],
        json.dumps(bounds, ensure_ascii=False),
        bounds,
    )

    passed_checks = sum(1 for check in checks if check["passed"])
    ok = passed_checks == len(checks) and all(requirement_checks.values())
    report = {
        "ok": ok,
        "strict": strict,
        "profile": "quick" if quick else "standard",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "version": __version__,
        "requirements": {
            **{key: value for key, value in requirement_checks.items()},
            "rebalance_deadline_ms": limits.rebalance_deadline_ms,
            "throughput_min_ratio": limits.throughput_min_ratio,
            "p99_max_ratio": limits.p99_max_ratio,
            "memory_limits": bounds["limits"],
        },
        "passed_checks": passed_checks,
        "total_checks": len(checks),
        "checks": checks,
        "scenario_summary": scenario["summary"],
        "legacy": legacy,
        "slo": slo,
        "wallclock_probe": probe,
        "concurrency_stress": {
            key: value
            for key, value in stress.items()
            if key != "results"
        },
        "concurrency_cases": [
            {
                "case": item["case"],
                "traffic": item["traffic"],
                "rebalance": item["rebalance"],
                "cluster_issues": item["cluster_issues"],
                "thread_errors": item["thread_errors"],
            }
            for item in stress["results"]
        ],
        "chaos": chaos,
        "memory": scenario["memory"],
    }

    if output is not None:
        output_path = Path(output)
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(
            json.dumps(report, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
            encoding="utf-8",
        )
    return report
