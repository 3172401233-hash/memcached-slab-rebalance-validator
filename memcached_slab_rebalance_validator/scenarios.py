"""Deterministic end-to-end scenarios for the safe validator."""

from __future__ import annotations

import time
from typing import Any

from .bounded import MemoryLimits
from .engine import CacheCluster, RebalanceOrchestrator
from .models import (
    CasRequest,
    EntryStatus,
    LogicalClock,
    PageState,
    ReplicationKind,
    ReplicationMessage,
    KeyId,
)
from .stress import run_background_traffic, stop_background_traffic


def add_check(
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


def _key(tenant: str, namespace: str, key: str) -> KeyId:
    return KeyId(tenant_id=tenant, namespace=namespace, key=key)


def run_primary_scenario() -> dict[str, Any]:
    """Run the exact incident chain against the safe reference implementation."""

    limits = MemoryLimits()
    clock = LogicalClock(tick=10, logical_ms=1000.0)
    cluster = CacheCluster(
        cluster_id="memcached-slab-safe-cluster",
        limits=limits,
        node_ids=("cache-a", "cache-b", "cache-c"),
        cas_start=5000,
        clock=clock,
    )
    node_a = cluster.nodes["cache-a"]
    node_b = cluster.nodes["cache-b"]
    node_c = cluster.nodes["cache-c"]
    checks: list[dict[str, Any]] = []
    evidence: dict[str, Any] = {}

    old_tenant = "tenant-alpha"
    old_namespace = "commerce"
    new_tenant = "tenant-beta"
    new_namespace = "billing"
    shared_key = _key(old_tenant, old_namespace, "shared-key")
    new_shared_key = _key(new_tenant, new_namespace, "shared-key")
    cycle_key = _key(old_tenant, old_namespace, "cycle-key")
    expired_key = _key(old_tenant, "sessions", "lru-expire-key")
    replica_key = _key(old_tenant, old_namespace, "replica-key")
    order_keys = [_key(old_tenant, old_namespace, f"order-{index}") for index in range(1, 5)]
    unaffected_keys = [
        _key("platform", "analytics", f"dashboard-metric-{index}") for index in range(5)
    ]

    source_page = node_a.allocator.allocate_page("slab-64", created_tick=clock.tick)
    source_generation = source_page.generation
    migration_destination = node_a.allocator.allocate_page(
        "slab-64", created_tick=clock.tick
    )
    evidence["source_page"] = {
        "page_id": source_page.page_id,
        "class_id": source_page.class_id,
        "generation": source_page.generation,
        "destination_page_id": migration_destination.page_id,
    }

    shared_set = node_a.set_value(
        shared_key, b"old-shared-v1", preferred_page_id=source_page.page_id
    )
    old_shared_hit = node_a.get(shared_key)
    assert old_shared_hit is not None
    shared_v2 = node_a.compare_and_swap(
        CasRequest(
            request_id="cas-shared-v2",
            key=shared_key,
            expected_cas=old_shared_hit.cas,
            value=b"old-shared-v2",
            tick=clock.tick,
            source_node_id=node_a.node_id,
            source_epoch=node_a.epoch,
            source_page_id=source_page.page_id,
            source_page_generation=old_shared_hit.page_generation,
            lifecycle_id=old_shared_hit.lifecycle_id,
            expected_version=old_shared_hit.version,
        )
    )
    assert shared_v2.ok, shared_v2.detail
    shared_current_hit = node_a.get(shared_key)
    assert shared_current_hit is not None
    node_a.release_lease(shared_current_hit.lease_id)

    cycle_set = node_a.set_value(
        cycle_key, b"cycle-v1", preferred_page_id=source_page.page_id
    )
    cycle_old_hit = node_a.get(cycle_key)
    assert cycle_old_hit is not None
    cycle_v2 = node_a.compare_and_swap(
        CasRequest(
            request_id="cas-cycle-v2",
            key=cycle_key,
            expected_cas=cycle_old_hit.cas,
            value=b"cycle-v2",
            tick=clock.tick,
            source_node_id=node_a.node_id,
            source_epoch=node_a.epoch,
            source_page_id=source_page.page_id,
            source_page_generation=cycle_old_hit.page_generation,
            lifecycle_id=cycle_old_hit.lifecycle_id,
            expected_version=cycle_old_hit.version,
        )
    )
    assert cycle_v2.ok, cycle_v2.detail

    for index, order_key in enumerate(order_keys, start=1):
        node_a.set_value(
            order_key,
            f"order-value-{index}".encode(),
            preferred_page_id=source_page.page_id,
        )

    expired_set = node_a.set_value(
        expired_key,
        b"expired-lru-value",
        ttl_ticks=2,
        preferred_page_id=source_page.page_id,
    )
    stale_lru_reports = node_a.build_lru_reports()
    stale_lru_report = next(
        report for report in stale_lru_reports if report.key == expired_key
    )
    stale_lru_report.value = b"RESURRECTED-FROM-LRU-REPORT"

    replica_v1 = node_a.set_value(
        replica_key, b"replica-v1", preferred_page_id=source_page.page_id
    )
    replica_v2 = node_a.compare_and_swap(
        CasRequest(
            request_id="cas-replica-v2",
            key=replica_key,
            expected_cas=replica_v1.cas,
            value=b"replica-v2",
            tick=clock.tick,
            source_node_id=node_a.node_id,
            source_epoch=node_a.epoch,
        )
    )
    assert replica_v2.ok, replica_v2.detail
    late_replica_message = ReplicationMessage(
        message_id="late-replica-v1-after-v2",
        kind=ReplicationKind.ENTRY_UPSERT,
        source_node_id=node_a.node_id,
        source_epoch=node_a.epoch,
        tick=clock.tick,
        key=replica_key,
        cas=replica_v1.cas,
        version=1,
        lifecycle_id=1,
        value=b"replica-v1-late",
    )

    unaffected_baseline: dict[str, bytes] = {}
    for index, unaffected_key in enumerate(unaffected_keys):
        node_a.set_value(
            unaffected_key,
            f"unaffected-namespace-{index}".encode(),
            preferred_page_id=source_page.page_id,
        )
        hit = node_a.get(unaffected_key)
        assert hit is not None
        unaffected_baseline[unaffected_key.wire()] = hit.value
        node_a.release_lease(hit.lease_id)

    pre_cluster_issues = cluster.validate()
    add_check(
        checks,
        "primary-initial-cluster-consistent",
        "初始写入和同步复制后所有节点不变量为空",
        not pre_cluster_issues,
        f"issues={pre_cluster_issues}",
        {"node_count": len(cluster.nodes), "source_markers": len(source_page.marker_ids)},
    )

    traffic_keys = [shared_key, cycle_key, replica_key, *order_keys, *unaffected_keys]
    traffic = run_background_traffic(
        node_a,
        traffic_keys,
        cas_keys=order_keys,
        threads=6,
        duration_ms=260,
        seed=80341,
    )
    time.sleep(0.02)
    orchestrator = RebalanceOrchestrator(node_a)
    job = orchestrator.plan(page_id=source_page.page_id, target_class_id="slab-256")
    rebalance_started = time.perf_counter()
    completed_job = orchestrator.run_next()
    rebalance_wall_ms = round((time.perf_counter() - rebalance_started) * 1000, 3)
    traffic_drained = stop_background_traffic(traffic, timeout=5.0)

    page_after = node_a.allocator.pages[source_page.page_id]
    membership_count = sum(
        source_page.page_id in member_ids for member_ids in node_a.allocator.membership.values()
    )
    membership_issues = node_a.allocator.validate_membership()
    add_check(
        checks,
        "primary-rebalance-completes",
        "slab 页面重分配作业完成且无错误",
        completed_job is not None
        and completed_job.state.value == "completed"
        and not completed_job.error,
        completed_job.error if completed_job else "job missing",
        completed_job.evidence() if completed_job else {},
    )
    add_check(
        checks,
        "primary-rebalance-deadline-5s",
        "重平衡逻辑耗时和真实墙钟均低于 5000ms",
        bool(completed_job and completed_job.duration_ms <= limits.rebalance_deadline_ms
             and rebalance_wall_ms <= limits.rebalance_deadline_ms),
        f"modeled={completed_job.duration_ms if completed_job else None}ms wall={rebalance_wall_ms}ms",
        {"deadline_ms": limits.rebalance_deadline_ms, "wall_ms": rebalance_wall_ms},
    )
    add_check(
        checks,
        "primary-page-single-slab-ownership",
        "页面在重平衡后只属于一个 slab class，成员关系无重复",
        membership_count == 1
        and page_after.class_id == "slab-256"
        and page_after.generation == source_generation + 1
        and not membership_issues,
        f"membership_count={membership_count}, class={page_after.class_id}, "
        f"generation={page_after.generation}, issues={membership_issues}",
        {
            "membership": {
                class_id: sorted(member_ids)
                for class_id, member_ids in node_a.allocator.membership.items()
            },
            "page_generation": page_after.generation,
        },
    )
    add_check(
        checks,
        "primary-source-page-zeroed-once",
        "旧页面迁移后被清零并记录字节数",
        page_after.zero_count == 1
        and page_after.marker_ids == []
        and page_after.bytes_zeroed == limits.slab_page_bytes,
        f"zero_count={page_after.zero_count}, markers={len(page_after.marker_ids)}",
        {"zeroed_at_ms": page_after.zeroed_at_ms, "bytes_zeroed": page_after.bytes_zeroed},
    )

    shared_after = node_a.get(shared_key)
    cycle_after = node_a.get(cycle_key)
    assert shared_after is not None and cycle_after is not None
    node_a.release_lease(shared_after.lease_id)
    node_a.release_lease(cycle_after.lease_id)
    add_check(
        checks,
        "primary-returned-hit-snapshot-survives-zero",
        "重平衡前返回的命中值是独立快照，旧页面清零后仍保持 v1",
        old_shared_hit.value == b"old-shared-v1"
        and old_shared_hit.page_generation == 1
        and shared_after.value == b"old-shared-v2"
        and shared_after.page_id == migration_destination.page_id,
        f"returned={old_shared_hit.value_text()}, current={shared_after.value_text()}, "
        f"old_page_gen={old_shared_hit.page_generation}, current_page={shared_after.page_id}",
        {
            "returned_hit": old_shared_hit.evidence(),
            "current_hit": shared_after.evidence(),
        },
    )
    add_check(
        checks,
        "primary-migrated-versions-preserved",
        "迁移后的 key/version/CAS 保持唯一且可读取",
        cycle_after.value == b"cycle-v2"
        and shared_after.cas == shared_v2.cas
        and cycle_after.cas == cycle_v2.cas
        and len(node_a.validate_invariants()) == 0,
        f"shared_cas={shared_after.cas}/{shared_v2.cas}, cycle_cas={cycle_after.cas}/{cycle_v2.cas}",
        {
            "shared": shared_after.evidence(),
            "cycle": cycle_after.evidence(),
            "invariants": node_a.validate_invariants(),
        },
    )

    new_tenant_set = node_a.set_value(
        new_shared_key,
        b"new-tenant-beta-v1",
        preferred_page_id=source_page.page_id,
    )
    new_tenant_hit = node_a.get(new_shared_key)
    assert new_tenant_hit is not None
    node_a.release_lease(new_tenant_hit.lease_id)
    add_check(
        checks,
        "primary-recycled-page-new-tenant",
        "清零重分类后的同一物理页面可由新租户分配，但 KeyId 完全隔离",
        new_tenant_hit.value == b"new-tenant-beta-v1"
        and new_tenant_hit.page_id == source_page.page_id
        and new_tenant_hit.page_generation == 2
        and new_tenant_set.cas > old_shared_hit.cas
        and node_a.get(_key(new_tenant, old_namespace, "shared-key")) is None
        and node_a.get(_key(old_tenant, new_namespace, "shared-key")) is None,
        f"new_hit={new_tenant_hit.evidence()}",
        {"new_tenant_cas": new_tenant_set.cas, "old_tenant_cas": old_shared_hit.cas},
    )

    late_shared_request = CasRequest(
        request_id="late-old-shared-cas-after-page-recycle",
        key=shared_key,
        expected_cas=old_shared_hit.cas,
        value=b"LATE-OLD-CAS-MUST-NOT-WRITE",
        tick=clock.tick,
        source_node_id=node_a.node_id,
        source_epoch=node_a.epoch,
        target_node_epoch=node_a.epoch,
        source_page_id=source_page.page_id,
        source_page_generation=old_shared_hit.page_generation,
        lifecycle_id=old_shared_hit.lifecycle_id,
        expected_version=old_shared_hit.version,
    )
    late_shared_result = node_a.compare_and_swap(late_shared_request)
    shared_after_late = node_a.get(shared_key)
    assert shared_after_late is not None
    node_a.release_lease(shared_after_late.lease_id)
    add_check(
        checks,
        "primary-late-old-cas-rejected-cross-tenant-chain",
        "旧页面/旧 CAS 迟到更新被栅栏拒绝，不能覆盖旧租户新版本或影响新租户",
        not late_shared_result.ok
        and late_shared_result.error_code in {"CAS_MISMATCH", "STALE_PAGE_FENCE", "STALE_LIFECYCLE"}
        and shared_after_late.value == b"old-shared-v2"
        and shared_after_late.cas == shared_v2.cas
        and node_a.get(new_shared_key).value == b"new-tenant-beta-v1",
        f"late_result={late_shared_result.evidence()}",
        {"late_result": late_shared_result.evidence()},
    )

    evicted_cycle = node_a.evict_key(cycle_key, reason="reincarnation-drill")
    cycle_reborn = node_a.set_value(
        cycle_key,
        b"cycle-reborn-after-eviction",
        preferred_page_id=source_page.page_id,
    )
    cycle_reborn_hit = node_a.get(cycle_key)
    assert cycle_reborn_hit is not None
    node_a.release_lease(cycle_reborn_hit.lease_id)
    late_cycle_cas_only = node_a.compare_and_swap(
        CasRequest(
            request_id="late-cycle-cas-only",
            key=cycle_key,
            expected_cas=cycle_old_hit.cas,
            value=b"late-cycle-overwrite-cas-only",
            tick=clock.tick,
            source_node_id=node_a.node_id,
            source_epoch=node_a.epoch,
            target_node_epoch=node_a.epoch,
        )
    )
    late_cycle_page_fence = node_a.compare_and_swap(
        CasRequest(
            request_id="late-cycle-stale-page-fence",
            key=cycle_key,
            expected_cas=cycle_old_hit.cas,
            value=b"late-cycle-overwrite-page",
            tick=clock.tick,
            source_node_id=node_a.node_id,
            source_epoch=node_a.epoch,
            target_node_epoch=node_a.epoch,
            source_page_id=source_page.page_id,
            source_page_generation=cycle_old_hit.page_generation,
        )
    )
    cycle_final = node_a.get(cycle_key)
    assert cycle_final is not None
    node_a.release_lease(cycle_final.lease_id)
    add_check(
        checks,
        "primary-evicted-key-reincarnation-fenced",
        "驱逐后同 key 新生命周期获得更高版本，旧 CAS 和旧页世代均不能覆盖",
        evicted_cycle
        and cycle_reborn.lifecycle_id == cycle_old_hit.lifecycle_id + 1
        and cycle_reborn.version == cycle_old_hit.version + 2
        and not late_cycle_cas_only.ok
        and late_cycle_cas_only.error_code == "CAS_MISMATCH"
        and not late_cycle_page_fence.ok
        and late_cycle_page_fence.error_code == "STALE_PAGE_FENCE"
        and cycle_final.value == b"cycle-reborn-after-eviction"
        and cycle_final.cas == cycle_reborn.cas,
        (
            f"reborn={cycle_reborn}, cas_only={late_cycle_cas_only.status}, "
            f"page_fence={late_cycle_page_fence.status}, final={cycle_final.value_text()}"
        ),
        {
            "reborn": {
                "cas": cycle_reborn.cas,
                "version": cycle_reborn.version,
                "lifecycle_id": cycle_reborn.lifecycle_id,
            },
            "cas_only": late_cycle_cas_only.evidence(),
            "page_fence": late_cycle_page_fence.evidence(),
        },
    )

    late_rep_b = node_b.apply_replication(late_replica_message)
    late_rep_c = node_c.apply_replication(late_replica_message)
    replica_b = node_b.get(replica_key)
    replica_c = node_c.get(replica_key)
    assert replica_b is not None and replica_c is not None
    node_b.release_lease(replica_b.lease_id)
    node_c.release_lease(replica_c.lease_id)
    add_check(
        checks,
        "primary-late-replication-cas-ordered",
        "迟到的旧复制消息按单调 CAS 被拒绝，副本仍保留新版本",
        late_rep_b.get("applied") is False
        and late_rep_b.get("reason") == "stale_cas"
        and late_rep_c.get("applied") is False
        and replica_b.value == b"replica-v2"
        and replica_c.value == b"replica-v2"
        and replica_b.cas == replica_v2.cas
        and replica_c.cas == replica_v2.cas,
        f"b={late_rep_b}, c={late_rep_c}",
        {"late_message": late_replica_message.evidence(), "replica_b": replica_b.evidence()},
    )

    clock.advance(ticks=4, milliseconds=40)
    expiration_counts = {
        node_id: node.expire_due() for node_id, node in cluster.nodes.items()
    }
    stale_lru_a = node_a.apply_lru_report(stale_lru_report)
    stale_lru_b = node_b.apply_lru_report(stale_lru_report)
    expired_get_a = node_a.get(expired_key)
    expired_fence = node_a.fences.get(expired_key)
    add_check(
        checks,
        "primary-stale-lru-cannot-resurrect-expired",
        "跨节点迟到 LRU 状态只更新元数据；过期条目不会被报告中的载荷复活",
        not stale_lru_a
        and not stale_lru_b
        and expired_get_a is None
        and expired_fence is not None
        and expired_fence.status == EntryStatus.EXPIRED
        and expired_key not in node_a.index
        and node_a.counters.stale_lru_rejected >= 1
        and node_b.counters.stale_lru_rejected >= 1,
        f"apply_a={stale_lru_a}, apply_b={stale_lru_b}, expirations={expiration_counts}",
        {
            "stale_report": stale_lru_report.evidence(),
            "expiration_counts": expiration_counts,
            "fence_status": expired_fence.status.value if expired_fence else None,
        },
    )

    unaffected_results: dict[str, Any] = {}
    for unaffected_key in unaffected_keys:
        hits = []
        for node in cluster.nodes.values():
            hit = node.get(unaffected_key)
            assert hit is not None
            hits.append(hit.value)
            node.release_lease(hit.lease_id)
        unaffected_results[unaffected_key.wire()] = {
            "baseline": unaffected_baseline[unaffected_key.wire()].decode(),
            "values": [value.decode() for value in hits],
            "ok": all(value == unaffected_baseline[unaffected_key.wire()] for value in hits),
        }
    add_check(
        checks,
        "primary-unaffected-namespace-hits",
        "未受重平衡影响的 platform/analytics namespace 在三个节点保持命中且值不变",
        all(item["ok"] for item in unaffected_results.values())
        and len(unaffected_results) == len(unaffected_keys),
        f"keys={len(unaffected_results)}",
        unaffected_results,
    )

    restart_results: dict[str, Any] = {}
    for node_id in ("cache-b", "cache-c", "cache-a"):
        old_node, new_node, rebuild_info = cluster.restart_node(node_id)
        restart_wall_started = time.perf_counter()
        restart_results[node_id] = {
            "old_epoch": old_node.epoch,
            "new_epoch": new_node.epoch,
            "rebuild": rebuild_info,
            "wall_ms": round((time.perf_counter() - restart_wall_started) * 1000, 3),
        }
        for unaffected_key in unaffected_keys[:2]:
            hit = new_node.get(unaffected_key)
            assert hit is not None
            assert hit.value == unaffected_baseline[unaffected_key.wire()]
            new_node.release_lease(hit.lease_id)
        restarted_lru = new_node.apply_lru_report(stale_lru_report)
        restart_results[node_id]["stale_lru_after_restart_rejected"] = not restarted_lru

    final_cluster_issues = cluster.validate()
    final_memory = {node_id: node.memory_report() for node_id, node in cluster.nodes.items()}
    memory_within_limits = True
    memory_details: dict[str, Any] = {}
    for node_id, report in final_memory.items():
        memory_details[node_id] = {}
        for category, stats in report.items():
            category_ok = stats["entries"] <= stats["entry_limit"] and stats["bytes"] <= stats["byte_limit"]
            memory_within_limits = memory_within_limits and category_ok
            memory_details[node_id][category] = stats
    add_check(
        checks,
        "primary-rolling-restart-rebuilds-and-fences",
        "三节点滚动重启后按最高 CAS 重建，新 epoch 拒绝旧 LRU，集群一致性为空",
        all(
            item["new_epoch"] == item["old_epoch"] + 1
            and item["rebuild"]["installed_keys"] > 0
            and item["stale_lru_after_restart_rejected"]
            for item in restart_results.values()
        )
        and not final_cluster_issues,
        f"restarts={restart_results}, issues={final_cluster_issues}",
        {"restarts": restart_results, "cluster_issues": final_cluster_issues},
    )
    add_check(
        checks,
        "primary-memory-caps-enforced",
        "slab 页面、条目标记、CAS 状态、重平衡队列及相关队列均在真实上限内",
        memory_within_limits
        and orchestrator.queue_report()["pending_jobs"] == 0
        and orchestrator.queue_report()["history_jobs"] == 1,
        f"queue={orchestrator.queue_report()}",
        {"nodes": memory_details, "rebalance_queue": orchestrator.queue_report()},
    )
    add_check(
        checks,
        "primary-concurrent-traffic-clean",
        "重平衡期间 6 个真实线程的读/CAS 流量无异常且线程全部退出",
        traffic_drained
        and not traffic["errors"]
        and traffic["counters"]["gets"] > 0
        and traffic["counters"]["hits"] > 0,
        f"drained={traffic_drained}, counters={traffic['counters']}, errors={traffic['errors']}",
        {"counters": traffic["counters"], "errors": traffic["errors"]},
    )

    ok = all(check["passed"] for check in checks)
    return {
        "ok": ok,
        "checks": checks,
        "evidence": evidence,
        "summary": {
            "check_count": len(checks),
            "passed_checks": sum(1 for check in checks if check["passed"]),
            "rebalance_duration_ms": completed_job.duration_ms,
            "rebalance_wall_ms": rebalance_wall_ms,
            "traffic": traffic["counters"],
            "restarts": restart_results,
            "cluster_issues": final_cluster_issues,
            "memory_within_limits": memory_within_limits,
        },
        "cluster": cluster,
        "node_a": node_a,
        "source_page_id": source_page.page_id,
        "rebalance_job": completed_job.evidence(),
        "traffic_errors": traffic["errors"],
        "cluster_issues": final_cluster_issues,
        "memory": final_memory,
    }
