"""Seeded deterministic chaos suite for the safe cache cluster."""

from __future__ import annotations

import random
from typing import Any

from .bounded import MemoryLimits
from .engine import CacheCluster, RebalanceOrchestrator
from .models import CasRequest, ReplicationKind, ReplicationMessage, KeyId


def _make_key_pool() -> list[KeyId]:
    return [
        KeyId(tenant_id=f"tenant-{index % 3}", namespace=f"namespace-{index % 2}", key=f"key-{index % 4}")
        for index in range(8)
    ]


def run_chaos_case(seed: int, steps: int) -> dict[str, Any]:
    rng = random.Random(seed)
    limits = MemoryLimits()
    cluster = CacheCluster(
        cluster_id=f"chaos-{seed}",
        limits=limits,
        node_ids=("chaos-a", "chaos-b", "chaos-c"),
        cas_start=7000 + seed * 1009,
    )
    keys = _make_key_pool()
    seed_node = cluster.nodes["chaos-a"]
    for index, key in enumerate(keys):
        seed_node.set_value(
            key,
            f"chaos-seed-{seed}-{index}".encode(),
            ttl_ticks=3,
        )

    actions = 0
    expected_rejections = 0
    rebalances = 0
    restarts = 0
    errors: list[str] = []
    invariant_issues: list[str] = []

    for step in range(steps):
        action = rng.randrange(11)
        node_id = rng.choice(tuple(cluster.nodes))
        node = cluster.nodes[node_id]
        key = rng.choice(keys)
        try:
            if action == 0:
                node.set_value(key, f"chaos-write-{step}".encode())
                actions += 1
            elif action == 1:
                hit = node.get(key)
                if hit is not None:
                    node.release_lease(hit.lease_id)
                actions += 1
            elif action == 2:
                hit = node.get(key)
                if hit is not None:
                    node.release_lease(hit.lease_id)
                    result = node.compare_and_swap(
                        CasRequest(
                            request_id=f"chaos-cas-{seed}-{step}",
                            key=key,
                            expected_cas=hit.cas,
                            value=f"chaos-cas-{step}".encode(),
                            tick=cluster.clock.tick,
                            source_node_id=node.node_id,
                            source_epoch=node.epoch,
                        )
                    )
                    if not result.ok:
                        expected_rejections += 1
                actions += 1
            elif action == 3:
                old_hit = node.get(key)
                if old_hit is not None:
                    old_cas = old_hit.cas
                    node.release_lease(old_hit.lease_id)
                    node.set_value(key, f"chaos-stale-cas-new-{step}".encode())
                    result = node.compare_and_swap(
                        CasRequest(
                            request_id=f"chaos-stale-cas-{seed}-{step}",
                            key=key,
                            expected_cas=old_cas,
                            value=b"chaos-stale-cas-must-fail",
                        )
                    )
                    if not result.ok:
                        expected_rejections += 1
                    else:
                        errors.append("stale CAS unexpectedly succeeded")
                actions += 1
            elif action == 4:
                fence = node.fences.get(key)
                if fence is not None:
                    late_message = ReplicationMessage(
                        message_id=f"chaos-late-rep-{seed}-{step}",
                        kind=ReplicationKind.ENTRY_UPSERT,
                        source_node_id="chaos-a",
                        source_epoch=node.epoch,
                        tick=cluster.clock.tick,
                        key=key,
                        cas=max(1, fence.cas - 1),
                        version=fence.version,
                        lifecycle_id=fence.lifecycle_id,
                        value=b"chaos-late-old-version",
                    )
                    outcome = node.apply_replication(late_message)
                    if not outcome.get("applied"):
                        expected_rejections += 1
                    else:
                        errors.append("late replication unexpectedly applied")
                else:
                    node.set_value(key, f"chaos-replica-reseed-{step}".encode())
                actions += 1
            elif action == 5:
                cluster.clock.advance(ticks=10 + rng.randrange(5))
                for current_node in cluster.nodes.values():
                    current_node.expire_due()
                stale_report = ReplicationMessage(
                    message_id=f"chaos-stale-lru-{seed}-{step}",
                    kind=ReplicationKind.LRU_REPORT,
                    source_node_id=node_id,
                    source_epoch=node.epoch,
                    tick=cluster.clock.tick,
                    key=key,
                    cas=9_999_999,
                    version=999,
                    lifecycle_id=999,
                    last_access_tick=0,
                    access_count=999,
                    report_seq=step,
                    value=b"chaos-lru-payload-must-be-ignored",
                )
                if not node.apply_lru_report(stale_report):
                    expected_rejections += 1
                actions += 1
            elif action == 6:
                candidate_pages = [
                    page
                    for page in node.allocator.pages.values()
                    if page.marker_ids and page.state.value == "active"
                ]
                if candidate_pages:
                    page = rng.choice(candidate_pages)
                    target_class = (
                        "slab-256" if page.class_id != "slab-256" else "slab-128"
                    )
                    orchestrator = RebalanceOrchestrator(node)
                    job = orchestrator.plan(
                        page_id=page.page_id, target_class_id=target_class
                    )
                    completed = orchestrator.run_next()
                    rebalances += 1
                    if completed is None or completed.state.value != "completed":
                        errors.append(f"chaos rebalance failed: {job.error}")
                actions += 1
            elif action == 7:
                _, new_node, rebuild = cluster.restart_node(node_id)
                restarts += 1
                for check_key in keys[:3]:
                    hit = new_node.get(check_key)
                    if hit is not None:
                        new_node.release_lease(hit.lease_id)
                if rebuild["installed_keys"] != rebuild["candidate_keys"]:
                    errors.append(f"restart rebuild too small: {rebuild}")
                actions += 1
            elif action == 8:
                source_id = rng.choice(tuple(cluster.nodes))
                targets = [nid for nid in cluster.nodes if nid != source_id]
                cluster.exchange_lru_reports(source_id, targets)
                actions += 1
            elif action == 9:
                node.delete(key)
                actions += 1
            else:
                hit = node.get(key)
                if hit is not None:
                    node.release_lease(hit.lease_id)
                node.set_value(key, f"chaos-refresh-{step}".encode())
                actions += 1

            if step % 4 == 3:
                issues = cluster.validate()
                invariant_issues.extend(issues)
        except Exception as exc:  # pragma: no cover - chaos diagnostic
            errors.append(f"step={step} action={action} node={node_id}: {type(exc).__name__}: {exc}")

    final_issues = cluster.validate()
    invariant_issues.extend(final_issues)
    memory_ok = True
    memory_report: dict[str, Any] = {}
    for current_id, current_node in cluster.nodes.items():
        report = current_node.memory_report()
        memory_report[current_id] = report
        for category, stats in report.items():
            if stats["entries"] > stats["entry_limit"] or stats["bytes"] > stats["byte_limit"]:
                memory_ok = False
                invariant_issues.append(f"{current_id}/{category} memory cap exceeded")

    return {
        "seed": seed,
        "steps": steps,
        "actions": actions,
        "expected_rejections": expected_rejections,
        "rebalances": rebalances,
        "restarts": restarts,
        "errors": errors,
        "invariant_issues": sorted(set(invariant_issues)),
        "memory_ok": memory_ok,
        "ok": not errors and not invariant_issues and memory_ok,
        "memory": memory_report,
    }


def run_chaos_suite(*, case_count: int = 16, steps: int = 24, seed_base: int = 80341) -> dict[str, Any]:
    results = [run_chaos_case(seed_base + case_index, steps) for case_index in range(case_count)]
    violations: list[str] = []
    for result in results:
        if not result["ok"]:
            violations.extend(
                [f"seed-{result['seed']}: {error}" for error in result["errors"]]
            )
            violations.extend(
                [f"seed-{result['seed']}: {issue}" for issue in result["invariant_issues"]]
            )
    return {
        "ok": not violations,
        "case_count": case_count,
        "steps_per_case": steps,
        "seed_base": seed_base,
        "violations": violations,
        "results": [{key: value for key, value in result.items() if key != "memory"} for result in results],
    }
