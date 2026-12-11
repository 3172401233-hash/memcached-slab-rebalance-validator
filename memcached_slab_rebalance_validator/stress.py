"""Real-thread concurrency stress for the safe cache engine."""

from __future__ import annotations

import random
import threading
import time
from typing import Any, Sequence

from .bounded import MemoryLimits
from .engine import CacheCluster, RebalanceOrchestrator
from .models import CasRequest, KeyId


def run_background_traffic(
    node,
    keys: Sequence[KeyId],
    *,
    cas_keys: Sequence[KeyId] | None = None,
    threads: int = 6,
    duration_ms: float = 160.0,
    seed: int = 20261211,
) -> dict[str, Any]:
    """Run bounded mixed read/CAS traffic until duration or stop event."""

    cas_key_set = set(cas_keys or [])
    stop_event = threading.Event()
    errors: list[str] = []
    counters = {"gets": 0, "hits": 0, "cas_ok": 0, "cas_conflicts": 0, "leases_released": 0}
    counter_lock = threading.Lock()
    sequence = 0
    sequence_lock = threading.Lock()

    def worker(worker_id: int) -> None:
        nonlocal sequence
        rng = random.Random(seed + worker_id * 7919)
        deadline = time.perf_counter() + duration_ms / 1000.0
        while time.perf_counter() < deadline and not stop_event.is_set():
            key = rng.choice(list(keys))
            try:
                hit = node.get(key)
                with counter_lock:
                    counters["gets"] += 1
                    if hit is not None:
                        counters["hits"] += 1
                if hit is None:
                    continue
                node.release_lease(hit.lease_id)
                with counter_lock:
                    counters["leases_released"] += 1
                if key in cas_key_set and rng.random() < 0.55:
                    with sequence_lock:
                        sequence += 1
                        request_seq = sequence
                    request = CasRequest(
                        request_id=f"traffic-cas-{worker_id}-{request_seq}",
                        key=key,
                        expected_cas=hit.cas,
                        value=f"traffic-{worker_id}-{rng.randrange(1_000_000_000)}".encode(),
                        tick=node.clock.tick,
                        source_node_id=node.node_id,
                        source_epoch=node.epoch,
                    )
                    result = node.compare_and_swap(request)
                    with counter_lock:
                        if result.ok:
                            counters["cas_ok"] += 1
                        else:
                            counters["cas_conflicts"] += 1
            except Exception as exc:  # pragma: no cover - stress diagnostic
                with counter_lock:
                    errors.append(f"worker-{worker_id}: {type(exc).__name__}: {exc}")

    thread_list = [threading.Thread(target=worker, args=(worker_id,), daemon=True) for worker_id in range(threads)]
    for thread in thread_list:
        thread.start()
    return {
        "stop_event": stop_event,
        "threads": thread_list,
        "errors": errors,
        "counters": counters,
        "started_at": time.perf_counter(),
    }


def stop_background_traffic(traffic: dict[str, Any], *, timeout: float = 5.0) -> bool:
    traffic["stop_event"].set()
    for thread in traffic["threads"]:
        thread.join(timeout=timeout)
    return all(not thread.is_alive() for thread in traffic["threads"])


def run_concurrency_stress(*, cases: int = 3, threads: int = 8) -> dict[str, Any]:
    started = time.perf_counter()
    case_results: list[dict[str, Any]] = []
    violations: list[str] = []

    for case_index in range(cases):
        limits = MemoryLimits()
        cluster = CacheCluster(
            limits=limits,
            node_ids=("stress-a", "stress-b"),
            cas_start=9000 + case_index * 1000,
        )
        node = cluster.nodes["stress-a"]
        source_page = node.allocator.allocate_page("slab-64", created_tick=case_index)
        keys = [KeyId("tenant-stress", "cache", f"hot-{index}") for index in range(8)]
        for index, key in enumerate(keys):
            node.set_value(
                key,
                f"hot-value-{index}-{case_index}".encode(),
                preferred_page_id=source_page.page_id,
            )

        traffic = run_background_traffic(
            node,
            keys,
            cas_keys=keys,
            threads=threads,
            duration_ms=180,
            seed=4000 + case_index,
        )
        time.sleep(0.015)
        orchestrator = RebalanceOrchestrator(node)
        job = orchestrator.plan(page_id=source_page.page_id, target_class_id="slab-256")
        rebalance_error = None
        try:
            completed_job = orchestrator.run_next()
        except Exception as exc:  # pragma: no cover - reported as failure
            completed_job = job
            rebalance_error = f"{type(exc).__name__}: {exc}"
        drained = stop_background_traffic(traffic)
        cluster_issues = cluster.validate()
        if traffic["errors"]:
            violations.extend(traffic["errors"])
        if not drained:
            violations.append("background traffic threads did not stop")
        if cluster_issues:
            violations.extend(cluster_issues)
        if rebalance_error:
            violations.append(rebalance_error)
        if completed_job is None or completed_job.state.value != "completed":
            violations.append(f"rebalance did not complete: {completed_job}")

        case_results.append(
            {
                "case": case_index,
                "page_id": source_page.page_id,
                "threads": threads,
                "traffic": traffic["counters"],
                "thread_errors": traffic["errors"],
                "threads_drained": drained,
                "rebalance": completed_job.evidence() if completed_job is not None else None,
                "cluster_issues": cluster_issues,
                "memory": node.memory_report(),
            }
        )

    duration_ms = round((time.perf_counter() - started) * 1000, 3)
    return {
        "ok": not violations,
        "cases": cases,
        "threads_per_case": threads,
        "duration_ms": duration_ms,
        "violations": violations,
        "results": case_results,
    }

