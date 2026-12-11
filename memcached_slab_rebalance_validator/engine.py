"""Safe reference cache engine and deterministic rebalance coordinator."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass
from typing import Any

from .bounded import BoundedQueue, BoundedRing, MemoryBudget, MemoryLimits
from .errors import CapacityExceeded, InvariantViolation, NodeRestartedError, RebalanceError, StaleFenceError
from .models import (
    CacheHit,
    CasFence,
    CasRequest,
    CasResult,
    EntryRecord,
    EntryStatus,
    LogicalClock,
    NodeCounters,
    NodeState,
    PageState,
    ReadLease,
    RebalanceJob,
    RebalanceState,
    ReplicationKind,
    ReplicationMessage,
    KeyId,
)
from .slab import SlabAllocator


class CasIssuer:
    """Cluster-wide monotonic CAS allocator; CAS values are never reused."""

    def __init__(self, start: int = 1):
        self._next = start
        self._lock = threading.RLock()

    def next(self) -> int:
        with self._lock:
            value = self._next
            self._next += 1
            return value


@dataclass
class KeyLocation:
    marker_id: str
    page_id: str
    class_id: str
    cas: int
    version: int
    lifecycle_id: int


class CacheNode:
    """A bounded cache node with generation-safe reads, CAS and replication."""

    def __init__(
        self,
        node_id: str,
        limits: MemoryLimits | None = None,
        *,
        clock: LogicalClock | None = None,
        cluster: "CacheCluster | None" = None,
        cas_issuer: CasIssuer | None = None,
        epoch: int = 1,
    ):
        self.node_id = node_id
        self.limits = limits or MemoryLimits()
        self.clock = clock or LogicalClock()
        self.cluster = cluster
        self.cas_issuer = cas_issuer or CasIssuer(start=1)
        self.epoch = epoch
        self.state = NodeState.ONLINE
        self.closed = False
        self.lock = threading.RLock()
        self.allocator = SlabAllocator(self.limits)
        self.fences: dict[KeyId, CasFence] = {}
        self.fence_budget = MemoryBudget(self.limits.cas_state_byte_limit)
        self.index: dict[KeyId, KeyLocation] = {}
        self.version_index: dict[tuple[KeyId, int], str] = {}
        self.leases: dict[str, ReadLease] = {}
        self.lease_budget = MemoryBudget(self.limits.read_lease_byte_limit)
        self.inbox: BoundedQueue[ReplicationMessage] = BoundedQueue(
            self.limits.max_replication_messages,
            self.limits.replication_message_bytes,
        )
        self.lru_ring: BoundedRing[ReplicationMessage] = BoundedRing(
            self.limits.max_lru_reports
        )
        self.audit: BoundedRing[dict[str, Any]] = BoundedRing(self.limits.max_audit_events)
        self.counters = NodeCounters()
        self._lease_seq = 0
        self._message_seq = 0

    def _require_active(self) -> None:
        if self.closed or self.state == NodeState.RESTARTING:
            raise NodeRestartedError(f"node {self.node_id} epoch {self.epoch} is not active")

    def _audit(self, event_type: str, **evidence: Any) -> None:
        self.audit.append(
            {
                "seq": self.audit.total_added + 1,
                "tick": self.clock.tick,
                "node_id": self.node_id,
                "epoch": self.epoch,
                "event": event_type,
                **evidence,
            }
        )

    def _message_id(self, prefix: str) -> str:
        self._message_seq += 1
        return f"{self.node_id}-{prefix}-{self._message_seq:06d}"

    def memory_report(self) -> dict[str, dict[str, int]]:
        report = self.allocator.memory_report()
        report["cas_states"] = self.fence_budget.report(
            len(self.fences), self.limits.max_cas_states
        )
        report["read_leases"] = self.lease_budget.report(
            len(self.leases), self.limits.max_read_leases
        )
        report["replication_inbox"] = {
            "entries": len(self.inbox),
            "entry_limit": self.limits.max_replication_messages,
            "bytes": self.inbox.bytes_used,
            "byte_limit": self.limits.replication_byte_limit,
            "peak_bytes": self.inbox.bytes_used,
            "rejections": self.inbox.rejected,
        }
        report["lru_report_ring"] = {
            "entries": len(self.lru_ring),
            "entry_limit": self.limits.max_lru_reports,
            "bytes": len(self.lru_ring) * self.limits.lru_report_bytes,
            "byte_limit": self.limits.lru_report_byte_limit,
            "peak_bytes": len(self.lru_ring) * self.limits.lru_report_bytes,
            "rejections": self.lru_ring.evicted,
        }
        report["audit_events"] = {
            "entries": len(self.audit),
            "entry_limit": self.limits.max_audit_events,
            "bytes": len(self.audit) * self.limits.audit_event_bytes,
            "byte_limit": self.limits.audit_byte_limit,
            "peak_bytes": len(self.audit) * self.limits.audit_event_bytes,
            "rejections": self.audit.evicted,
        }
        return report

    def total_memory_bytes(self) -> int:
        return sum(category["bytes"] for category in self.memory_report().values())

    def _create_fence(
        self,
        key: KeyId,
        *,
        cas: int,
        version: int,
        lifecycle_id: int,
        status: EntryStatus,
        expires_at: int | None,
        tick: int,
    ) -> CasFence:
        fence = self.fences.get(key)
        if fence is None:
            if len(self.fences) >= self.limits.max_cas_states:
                self.fence_budget.rejections += 1
                raise CapacityExceeded(
                    f"CAS state cap {self.limits.max_cas_states} reached for {key.wire()}"
                )
            self.fence_budget.reserve(self.limits.cas_state_bytes)
            fence = CasFence(
                key=key,
                cas=cas,
                version=version,
                lifecycle_id=lifecycle_id,
                status=status,
                expires_at=expires_at,
                updated_tick=tick,
            )
            self.fences[key] = fence
        else:
            fence.cas = cas
            fence.version = version
            fence.lifecycle_id = lifecycle_id
            fence.status = status
            fence.expires_at = expires_at
            fence.updated_tick = tick
        return fence

    def _allocate_location(
        self, entry: EntryRecord, preferred_page_id: str | None
    ):
        if preferred_page_id is not None:
            page = self.allocator.pages.get(preferred_page_id)
            if page is None:
                raise StaleFenceError(
                    f"preferred page {preferred_page_id} no longer exists",
                    code="STALE_PAGE",
                )
            slab_class = self.allocator.classes[page.class_id]
            if len(entry.value) > slab_class.item_size:
                raise CapacityExceeded(
                    f"value {len(entry.value)} does not fit {page.class_id}"
                )
            if page.state != PageState.ACTIVE:
                raise RebalanceError(
                    f"page {page.page_id} is {page.state.value}, not allocatable"
                )
            return self.allocator.allocate_marker(page, entry.key, entry)

        slab_class = self.allocator.class_for_value(len(entry.value))
        page = self.allocator.find_page_with_slot(slab_class.class_id)
        if page is None:
            try:
                page = self.allocator.allocate_page(
                    slab_class.class_id, created_tick=self.clock.tick
                )
            except CapacityExceeded:
                self._evict_for_class(slab_class.class_id)
                page = self.allocator.find_page_with_slot(slab_class.class_id)
                if page is None:
                    raise
        return self.allocator.allocate_marker(page, entry.key, entry)

    def _store_entry(
        self, entry: EntryRecord, *, preferred_page_id: str | None = None
    ):
        key = entry.key
        old_location = self.index.get(key)
        if old_location is not None:
            self.version_index.pop((key, old_location.version), None)
        marker = None
        if old_location is not None:
            old_marker = self.allocator.markers.get(old_location.marker_id)
            old_page = self.allocator.pages.get(old_location.page_id)
            reused = False
            if (
                old_marker is not None
                and old_page is not None
                and old_page.state == PageState.ACTIVE
                and len(entry.value) <= self.allocator.classes[old_page.class_id].item_size
                and (
                    preferred_page_id is None
                    or preferred_page_id == old_page.page_id
                )
            ):
                old_marker.entry = entry
                old_marker.key = key
                marker = old_marker
                reused = True
            if not reused:
                marker = self._allocate_location(entry, preferred_page_id)
                if old_marker is not None:
                    self.allocator.remove_marker(old_marker)
        else:
            marker = self._allocate_location(entry, preferred_page_id)

        page = self.allocator.pages[marker.page_id]
        self.index[key] = KeyLocation(
            marker_id=marker.marker_id,
            page_id=page.page_id,
            class_id=page.class_id,
            cas=entry.cas,
            version=entry.version,
            lifecycle_id=entry.lifecycle_id,
        )
        self.version_index[(key, entry.version)] = marker.marker_id
        return marker

    def _detach_entry(self, key: KeyId, status: EntryStatus):
        location = self.index.pop(key, None)
        marker = None
        if location is not None:
            marker = self.allocator.markers.get(location.marker_id)
            if marker is not None:
                self.allocator.remove_marker(marker)
            self.version_index.pop((key, location.version), None)
        fence = self.fences.get(key)
        if fence is not None:
            fence.status = status
            fence.updated_tick = self.clock.tick
        return marker

    def _evict_for_class(self, class_id: str) -> None:
        candidates: list[tuple[int, int, KeyId, str]] = []
        for key, location in list(self.index.items()):
            if location.class_id != class_id:
                continue
            marker = self.allocator.markers.get(location.marker_id)
            if marker is None:
                continue
            entry = marker.entry
            candidates.append(
                (entry.last_access_tick, entry.access_count, key, marker.marker_id)
            )
        if not candidates:
            raise CapacityExceeded(f"no evictable entries in {class_id}")
        candidates.sort(key=lambda item: (item[0], item[1], item[2].wire()))
        _, _, key, _ = candidates[0]
        self.evict_key(key, reason="memory_pressure")

    def set_value(
        self,
        key: KeyId,
        value: bytes | str,
        *,
        ttl_ticks: int | None = None,
        tick: int | None = None,
        source_node_id: str | None = None,
        replicate: bool = True,
        preferred_page_id: str | None = None,
    ) -> CasResult:
        with self.lock:
            self._require_active()
            now = self.clock.tick if tick is None else tick
            payload = value.encode("utf-8") if isinstance(value, str) else bytes(value)
            old_fence = self.fences.get(key)
            if old_fence is None:
                lifecycle_id = 1
                version = 1
            elif old_fence.status == EntryStatus.LIVE:
                lifecycle_id = old_fence.lifecycle_id
                version = old_fence.version + 1
            else:
                lifecycle_id = old_fence.lifecycle_id + 1
                version = old_fence.version + 1
            cas = self.cas_issuer.next()
            expires_at = now + ttl_ticks if ttl_ticks is not None else None
            old_entry = None
            if key in self.index:
                old_location = self.index[key]
                old_marker = self.allocator.markers.get(old_location.marker_id)
                if old_marker is not None:
                    old_entry = old_marker.entry
            entry = EntryRecord(
                key=key,
                lifecycle_id=lifecycle_id,
                version=version,
                cas=cas,
                value=payload,
                created_tick=now,
                updated_tick=now,
                expires_at=expires_at,
                last_access_tick=old_entry.last_access_tick if old_entry else now,
                access_count=old_entry.access_count if old_entry else 0,
                origin_node_id=source_node_id or self.node_id,
            )
            marker = self._store_entry(entry, preferred_page_id=preferred_page_id)
            if old_fence is not None and old_fence.version != version:
                self.version_index.pop((key, old_fence.version), None)
            self._create_fence(
                key,
                cas=cas,
                version=version,
                lifecycle_id=lifecycle_id,
                status=EntryStatus.LIVE,
                expires_at=expires_at,
                tick=now,
            )
            self.counters.sets += 1
            self._audit(
                "set",
                key=key.wire(),
                cas=cas,
                version=version,
                lifecycle_id=lifecycle_id,
                marker_id=marker.marker_id,
                page_id=marker.page_id,
            )
            if replicate and self.cluster is not None:
                self._broadcast_entry(entry)
            return CasResult(
                ok=True,
                status="SET",
                request_id=self._message_id("set-result"),
                cas=cas,
                version=version,
                lifecycle_id=lifecycle_id,
            )

    def compare_and_swap(self, request: CasRequest) -> CasResult:
        with self.lock:
            self.counters.gets += 0  # CAS is not a read hit counter.
            now = self.clock.tick if request.tick is None else request.tick
            key = request.key
            if request.target_node_epoch is not None and request.target_node_epoch != self.epoch:
                self.counters.stale_fences += 1
                return CasResult(
                    ok=False,
                    status="STALE_NODE_EPOCH",
                    request_id=request.request_id,
                    error_code="STALE_NODE_EPOCH",
                    detail=(
                        f"request targets epoch {request.target_node_epoch}, "
                        f"current epoch {self.epoch}"
                    ),
                )
            fence = self.fences.get(key)
            if fence is None or fence.status != EntryStatus.LIVE:
                self.counters.cas_conflicts += 1
                return CasResult(
                    ok=False,
                    status="NOT_FOUND",
                    request_id=request.request_id,
                    error_code="CAS_NOT_FOUND",
                    detail=f"no live CAS fence for {key.wire()}",
                )
            if request.lifecycle_id is not None and request.lifecycle_id != fence.lifecycle_id:
                self.counters.stale_fences += 1
                return CasResult(
                    ok=False,
                    status="STALE_LIFECYCLE",
                    request_id=request.request_id,
                    error_code="STALE_LIFECYCLE",
                    detail=(
                        f"request lifecycle {request.lifecycle_id}; "
                        f"current lifecycle {fence.lifecycle_id}"
                    ),
                )
            location = self.index.get(key)
            if location is None:
                raise InvariantViolation(f"live fence without index location: {key.wire()}")
            page = self.allocator.pages.get(location.page_id)
            if page is None:
                raise InvariantViolation(f"location references missing page: {location.page_id}")
            if (
                request.source_page_id is not None
                and request.source_page_generation is not None
                and (
                    request.source_page_id != page.page_id
                    or request.source_page_generation != page.generation
                )
            ):
                self.counters.stale_fences += 1
                return CasResult(
                    ok=False,
                    status="STALE_PAGE_FENCE",
                    request_id=request.request_id,
                    cas=fence.cas,
                    version=fence.version,
                    lifecycle_id=fence.lifecycle_id,
                    error_code="STALE_PAGE_FENCE",
                    detail=(
                        f"request page {request.source_page_id} gen "
                        f"{request.source_page_generation}; current page "
                        f"{page.page_id} gen {page.generation}"
                    ),
                )
            if request.expected_version is not None and request.expected_version != fence.version:
                self.counters.cas_conflicts += 1
                return CasResult(
                    ok=False,
                    status="VERSION_MISMATCH",
                    request_id=request.request_id,
                    error_code="VERSION_MISMATCH",
                    detail=(
                        f"expected version {request.expected_version}; "
                        f"current version {fence.version}"
                    ),
                )
            if request.expected_cas != fence.cas:
                self.counters.cas_conflicts += 1
                return CasResult(
                    ok=False,
                    status="CAS_MISMATCH",
                    request_id=request.request_id,
                    cas=fence.cas,
                    version=fence.version,
                    lifecycle_id=fence.lifecycle_id,
                    error_code="CAS_MISMATCH",
                    detail=(
                        f"expected cas {request.expected_cas}; current cas {fence.cas}"
                    ),
                )

            old_marker = self.allocator.markers[location.marker_id]
            old_entry = old_marker.entry
            new_cas = self.cas_issuer.next()
            new_version = fence.version + 1
            expires_at = (
                now + request.ttl_ticks if request.ttl_ticks is not None else fence.expires_at
            )
            entry = EntryRecord(
                key=key,
                lifecycle_id=fence.lifecycle_id,
                version=new_version,
                cas=new_cas,
                value=request.value,
                created_tick=old_entry.created_tick,
                updated_tick=now,
                expires_at=expires_at,
                last_access_tick=old_entry.last_access_tick,
                access_count=old_entry.access_count,
                origin_node_id=self.node_id,
            )
            marker = self._store_entry(entry)
            self.version_index.pop((key, fence.version), None)
            self._create_fence(
                key,
                cas=new_cas,
                version=new_version,
                lifecycle_id=fence.lifecycle_id,
                status=EntryStatus.LIVE,
                expires_at=expires_at,
                tick=now,
            )
            self.counters.cas_ok += 1
            self._audit(
                "cas-ok",
                request_id=request.request_id,
                key=key.wire(),
                old_cas=request.expected_cas,
                new_cas=new_cas,
                version=new_version,
                marker_id=marker.marker_id,
                page_id=marker.page_id,
            )
            if request.replicate and self.cluster is not None:
                self._broadcast_entry(entry)
            return CasResult(
                ok=True,
                status="CAS_OK",
                request_id=request.request_id,
                cas=new_cas,
                version=new_version,
                lifecycle_id=fence.lifecycle_id,
            )

    def get(self, key: KeyId, *, tick: int | None = None) -> CacheHit | None:
        with self.lock:
            self._require_active()
            now = self.clock.tick if tick is None else tick
            self.counters.gets += 1
            fence = self.fences.get(key)
            if fence is None or fence.status != EntryStatus.LIVE:
                self.counters.misses += 1
                return None
            location = self.index.get(key)
            if location is None:
                raise InvariantViolation(f"live fence has no index entry: {key.wire()}")
            marker = self.allocator.markers.get(location.marker_id)
            page = self.allocator.pages.get(location.page_id)
            if marker is None or page is None or marker.entry.key != key:
                raise InvariantViolation(f"broken marker location for {key.wire()}")
            entry = marker.entry
            if entry.is_expired(now):
                self._detach_entry(key, EntryStatus.EXPIRED)
                self.counters.expirations += 1
                self.counters.misses += 1
                return None
            entry.last_access_tick = now
            entry.access_count += 1
            snapshot = bytes(entry.value)
            self._lease_seq += 1
            lease_id = f"lease-{self._lease_seq:06d}"
            lease = ReadLease(
                lease_id=lease_id,
                key=key,
                cas=entry.cas,
                version=entry.version,
                lifecycle_id=entry.lifecycle_id,
                page_id=page.page_id,
                page_generation=page.generation,
                value_snapshot=snapshot,
                granted_ms=self.clock.logical_ms,
            )
            self.lease_budget.reserve(lease.byte_size())
            self.leases[lease_id] = lease
            self.counters.hits += 1
            self.counters.leases_created += 1
            return CacheHit(
                key=key,
                value=snapshot,
                cas=entry.cas,
                version=entry.version,
                lifecycle_id=entry.lifecycle_id,
                node_id=self.node_id,
                lease_id=lease_id,
                page_id=page.page_id,
                page_generation=page.generation,
            )

    def release_lease(self, lease_id: str) -> bool:
        with self.lock:
            lease = self.leases.pop(lease_id, None)
            if lease is None:
                return False
            self.lease_budget.release(lease.byte_size())
            self.counters.leases_released += 1
            return True

    def expire_due(self, *, tick: int | None = None) -> int:
        with self.lock:
            now = self.clock.tick if tick is None else tick
            expired_keys = [
                key
                for key, location in self.index.items()
                if (marker := self.allocator.markers.get(location.marker_id)) is not None
                and marker.entry.is_expired(now)
            ]
            for key in expired_keys:
                self._detach_entry(key, EntryStatus.EXPIRED)
                self.counters.expirations += 1
            return len(expired_keys)

    def evict_key(self, key: KeyId, *, reason: str = "manual") -> bool:
        with self.lock:
            if key not in self.index:
                return False
            self._detach_entry(key, EntryStatus.EVICTED)
            self.counters.evictions += 1
            self._audit("evict", key=key.wire(), reason=reason)
            return True

    def evict_lru(self, count: int = 1) -> list[str]:
        with self.lock:
            candidates: list[tuple[int, int, KeyId]] = []
            for key, location in self.index.items():
                marker = self.allocator.markers.get(location.marker_id)
                if marker is None:
                    continue
                entry = marker.entry
                candidates.append((entry.last_access_tick, entry.access_count, key))
            candidates.sort(key=lambda item: (item[0], item[1], item[2].wire()))
            evicted: list[str] = []
            for _, _, key in candidates[:count]:
                if self.evict_key(key, reason="lru"):
                    evicted.append(key.wire())
            return evicted

    def delete(
        self,
        key: KeyId,
        *,
        expected_cas: int | None = None,
        replicate: bool = True,
    ) -> bool:
        with self.lock:
            fence = self.fences.get(key)
            if expected_cas is not None and (
                fence is None
                or fence.status != EntryStatus.LIVE
                or fence.cas != expected_cas
            ):
                self.counters.cas_conflicts += 1
                return False
            self._detach_entry(key, EntryStatus.TOMBSTONE)
            deletion_cas = self.cas_issuer.next()
            if fence is not None:
                fence.cas = deletion_cas
                fence.status = EntryStatus.TOMBSTONE
                fence.updated_tick = self.clock.tick
            else:
                self._create_fence(
                    key,
                    cas=deletion_cas,
                    version=0,
                    lifecycle_id=0,
                    status=EntryStatus.TOMBSTONE,
                    expires_at=None,
                    tick=self.clock.tick,
                )
            self.counters.deletes += 1
            self._audit("delete", key=key.wire(), cas=deletion_cas)
            if replicate and self.cluster is not None:
                message = ReplicationMessage(
                    message_id=self._message_id("invalidate"),
                    kind=ReplicationKind.INVALIDATE,
                    source_node_id=self.node_id,
                    source_epoch=self.epoch,
                    tick=self.clock.tick,
                    key=key,
                    cas=deletion_cas,
                    version=fence.version if fence else 0,
                    lifecycle_id=fence.lifecycle_id if fence else 0,
                )
                self.cluster.deliver_message(message, exclude_node_id=self.node_id)
            return True

    def _broadcast_entry(self, entry: EntryRecord) -> None:
        if self.cluster is None:
            return
        message = ReplicationMessage(
            message_id=self._message_id("replication"),
            kind=ReplicationKind.ENTRY_UPSERT,
            source_node_id=self.node_id,
            source_epoch=self.epoch,
            tick=entry.updated_tick,
            key=entry.key,
            cas=entry.cas,
            version=entry.version,
            lifecycle_id=entry.lifecycle_id,
            expires_at=entry.expires_at,
            value=entry.value,
            last_access_tick=entry.last_access_tick,
            access_count=entry.access_count,
        )
        self.cluster.deliver_message(message, exclude_node_id=self.node_id)

    def build_lru_reports(self) -> list[ReplicationMessage]:
        reports: list[ReplicationMessage] = []
        with self.lock:
            for key, location in list(self.index.items()):
                marker = self.allocator.markers.get(location.marker_id)
                if marker is None:
                    continue
                entry = marker.entry
                report = ReplicationMessage(
                    message_id=self._message_id("lru"),
                    kind=ReplicationKind.LRU_REPORT,
                    source_node_id=self.node_id,
                    source_epoch=self.epoch,
                    tick=self.clock.tick,
                    key=key,
                    cas=entry.cas,
                    version=entry.version,
                    lifecycle_id=entry.lifecycle_id,
                    last_access_tick=entry.last_access_tick,
                    access_count=entry.access_count,
                    report_seq=self.counters.lru_reports_received + len(reports) + 1,
                )
                self.lru_ring.append(report)
                reports.append(report)
        return reports

    def apply_lru_report(self, message: ReplicationMessage) -> bool:
        with self.lock:
            self.counters.lru_reports_received += 1
            key = message.key
            if key is None:
                self.counters.stale_lru_rejected += 1
                return False
            fence = self.fences.get(key)
            location = self.index.get(key)
            marker = self.allocator.markers.get(location.marker_id) if location else None
            entry = marker.entry if marker is not None else None
            identity_ok = (
                fence is not None
                and fence.status == EntryStatus.LIVE
                and entry is not None
                and fence.cas == message.cas == entry.cas
                and fence.version == message.version == entry.version
                and fence.lifecycle_id == message.lifecycle_id == entry.lifecycle_id
            )
            if not identity_ok:
                self.counters.stale_lru_rejected += 1
                self._audit(
                    "stale-lru-rejected",
                    message_id=message.message_id,
                    key=key.wire(),
                    reason="identity_or_lifecycle_mismatch",
                )
                return False
            assert entry is not None
            entry.last_access_tick = max(entry.last_access_tick, message.last_access_tick)
            entry.access_count = max(entry.access_count, message.access_count)
            self.counters.lru_reports_applied += 1
            return True

    def apply_replication(self, message: ReplicationMessage) -> dict[str, Any]:
        with self.lock:
            self.counters.replication_received += 1
            if message.kind == ReplicationKind.LRU_REPORT:
                applied = self.apply_lru_report(message)
                return {"applied": applied, "reason": "lru" if applied else "stale_lru"}
            key = message.key
            if key is None:
                self.counters.replication_rejected += 1
                return {"applied": False, "reason": "missing_key"}
            fence = self.fences.get(key)
            if message.kind == ReplicationKind.INVALIDATE:
                if fence is not None and message.cas <= fence.cas:
                    self.counters.replication_rejected += 1
                    return {"applied": False, "reason": "stale_cas", "current_cas": fence.cas}
                self._detach_entry(key, EntryStatus.TOMBSTONE)
                self._create_fence(
                    key,
                    cas=message.cas,
                    version=message.version,
                    lifecycle_id=message.lifecycle_id,
                    status=EntryStatus.TOMBSTONE,
                    expires_at=None,
                    tick=self.clock.tick,
                )
                self.counters.replication_applied += 1
                return {"applied": True, "reason": "invalidated"}

            if fence is not None and message.cas <= fence.cas:
                self.counters.replication_rejected += 1
                return {"applied": False, "reason": "stale_cas", "current_cas": fence.cas}
            if message.value is None:
                self.counters.replication_rejected += 1
                return {"applied": False, "reason": "missing_value"}
            if message.expires_at is not None and message.expires_at <= self.clock.tick:
                self._create_fence(
                    key,
                    cas=message.cas,
                    version=message.version,
                    lifecycle_id=message.lifecycle_id,
                    status=EntryStatus.EXPIRED,
                    expires_at=message.expires_at,
                    tick=self.clock.tick,
                )
                self.counters.replication_rejected += 1
                return {"applied": False, "reason": "expired"}
            entry = EntryRecord(
                key=key,
                lifecycle_id=message.lifecycle_id or 1,
                version=message.version or 1,
                cas=message.cas,
                value=message.value,
                created_tick=message.tick,
                updated_tick=message.tick,
                expires_at=message.expires_at,
                last_access_tick=message.last_access_tick,
                access_count=message.access_count,
                origin_node_id=message.source_node_id,
            )
            self._store_entry(entry)
            self._create_fence(
                key,
                cas=entry.cas,
                version=entry.version,
                lifecycle_id=entry.lifecycle_id,
                status=EntryStatus.LIVE,
                expires_at=entry.expires_at,
                tick=self.clock.tick,
            )
            self.counters.replication_applied += 1
            return {"applied": True, "reason": "upserted"}

    def install_snapshot_entry(self, entry: EntryRecord) -> EntryMarker:
        with self.lock:
            marker = self._store_entry(entry)
            self._create_fence(
                entry.key,
                cas=entry.cas,
                version=entry.version,
                lifecycle_id=entry.lifecycle_id,
                status=EntryStatus.LIVE,
                expires_at=entry.expires_at,
                tick=self.clock.tick,
            )
            return marker

    def rebuild_from_peers(self, peers: list["CacheNode"]) -> dict[str, int]:
        candidates: dict[KeyId, EntryRecord] = {}
        for peer in peers:
            with peer.lock:
                for location in list(peer.index.values()):
                    marker = peer.allocator.markers.get(location.marker_id)
                    if marker is None:
                        continue
                    entry = marker.entry
                    if entry.is_expired(self.clock.tick):
                        continue
                    current = candidates.get(entry.key)
                    if current is None or entry.cas > current.cas:
                        candidates[entry.key] = EntryRecord(
                            key=entry.key,
                            lifecycle_id=entry.lifecycle_id,
                            version=entry.version,
                            cas=entry.cas,
                            value=entry.value,
                            created_tick=entry.created_tick,
                            updated_tick=entry.updated_tick,
                            expires_at=entry.expires_at,
                            last_access_tick=entry.last_access_tick,
                            access_count=entry.access_count,
                            origin_node_id=entry.origin_node_id,
                        )
        for entry in candidates.values():
            self.install_snapshot_entry(entry)
        return {"candidate_keys": len(candidates), "installed_keys": len(candidates)}

    def execute_rebalance(self, job: RebalanceJob) -> RebalanceJob:
        start_wall = time.perf_counter()
        with self.lock:
            page = self.allocator.pages.get(job.source_page_id)
            try:
                if job.state == RebalanceState.COMPLETED:
                    return job
                if page is None:
                    raise RebalanceError(f"source page {job.source_page_id} missing")
                if job.source_class_id != page.class_id:
                    raise StaleFenceError(
                        f"job class {job.source_class_id} != page class {page.class_id}"
                    )
                if job.source_generation != page.generation:
                    raise StaleFenceError(
                        f"job generation {job.source_generation} != page generation {page.generation}"
                    )
                if page.state != PageState.ACTIVE:
                    raise RebalanceError(f"page {page.page_id} state {page.state.value}")
                if job.target_class_id not in self.allocator.classes:
                    raise RebalanceError(f"unknown target class {job.target_class_id}")

                job.state = RebalanceState.FENCED
                page.state = PageState.REBALANCING
                page.rebalance_job_id = job.job_id
                job.add_event(
                    "fence",
                    "page removed from new allocation and fenced",
                    page_id=page.page_id,
                    generation=page.generation,
                    class_id=page.class_id,
                )

                job.state = RebalanceState.MIGRATING
                marker_ids = list(page.marker_ids)
                for marker_id in marker_ids:
                    marker = self.allocator.markers[marker_id]
                    entry = marker.entry
                    key = entry.key
                    if entry.is_expired(self.clock.tick):
                        self._detach_entry(key, EntryStatus.EXPIRED)
                        self.counters.expirations += 1
                        job.add_event("expired-skipped", key=key.wire())
                        continue
                    destination = self.allocator.find_page_with_slot(
                        job.source_class_id, exclude_page_id=page.page_id
                    )
                    if destination is None:
                        destination = self.allocator.allocate_page(
                            job.source_class_id, created_tick=self.clock.tick
                        )
                    old_page_id = marker.page_id
                    self.allocator.move_marker(marker, destination)
                    location = self.index[key]
                    location.marker_id = marker.marker_id
                    location.page_id = destination.page_id
                    location.class_id = job.source_class_id
                    job.migrated_keys.append(key.wire())
                    job.migration_count += 1
                    job.add_event(
                        "migrate",
                        key=key.wire(),
                        old_page=old_page_id,
                        new_page=destination.page_id,
                        cas=entry.cas,
                        version=entry.version,
                    )

                job.state = RebalanceState.DRAINED
                preserved_leases = [
                    lease for lease in self.leases.values() if lease.page_id == page.page_id
                ]
                job.add_event(
                    "read-snapshots-preserved",
                    active_or_returned_leases=len(preserved_leases),
                    snapshot_bytes=sum(len(lease.value_snapshot) for lease in preserved_leases),
                )

                self.allocator.zero_page(page, now_ms=self.clock.logical_ms)
                job.zeroed = True
                self.counters.pages_zeroed += 1
                job.state = RebalanceState.ZEROED
                job.add_event("zero", "source page contents zeroed", zero_count=page.zero_count)

                self.allocator.reclassify_page(
                    page, job.target_class_id, now_tick=self.clock.tick
                )
                job.reclassified = True
                job.state = RebalanceState.COMPLETED
                modeled_duration = (
                    2.0
                    + job.migration_count * 0.22
                    + len(marker_ids) * 0.03
                    + 1.1
                )
                job.duration_ms = round(modeled_duration, 3)
                job.wall_duration_ms = round(
                    (time.perf_counter() - start_wall) * 1000, 3
                )
                self.counters.rebalances_completed += 1
                issues = self.validate_invariants()
                if issues:
                    raise InvariantViolation("; ".join(issues[:8]))
                job.add_event(
                    "complete",
                    duration_ms=job.duration_ms,
                    wall_duration_ms=job.wall_duration_ms,
                    new_class_id=page.class_id,
                    new_generation=page.generation,
                )
                self._audit(
                    "rebalance-complete",
                    job_id=job.job_id,
                    source_page=job.source_page_id,
                    target_class=job.target_class_id,
                    migrations=job.migration_count,
                    duration_ms=job.duration_ms,
                )
                return job
            except Exception as exc:
                job.state = RebalanceState.FAILED
                job.error = f"{type(exc).__name__}: {exc}"
                job.wall_duration_ms = round((time.perf_counter() - start_wall) * 1000, 3)
                self.counters.rebalance_failures += 1
                if page is not None and page.state == PageState.REBALANCING and not job.zeroed:
                    page.state = PageState.ACTIVE
                    page.rebalance_job_id = None
                elif page is not None and page.state == PageState.ZEROED:
                    page.state = PageState.ACTIVE
                self._audit("rebalance-failed", job_id=job.job_id, error=job.error)
                raise

    def validate_invariants(self) -> list[str]:
        issues: list[str] = []
        issues.extend(self.allocator.validate_membership())
        if len(self.fences) > self.limits.max_cas_states:
            issues.append("CAS state count exceeds hard limit")
        if len(self.leases) > self.limits.max_read_leases:
            issues.append("read lease count exceeds hard limit")
        if len(self.inbox) > self.limits.max_replication_messages:
            issues.append("replication inbox exceeds hard limit")

        for key, location in self.index.items():
            marker = self.allocator.markers.get(location.marker_id)
            page = self.allocator.pages.get(location.page_id)
            if marker is None:
                issues.append(f"index {key.wire()} points to missing marker {location.marker_id}")
                continue
            if page is None:
                issues.append(f"index {key.wire()} points to missing page {location.page_id}")
            if marker.key != key or marker.entry.key != key:
                issues.append(f"marker identity mismatch for {key.wire()}")
            if location.cas != marker.entry.cas or location.version != marker.entry.version:
                issues.append(f"location version mismatch for {key.wire()}")
            fence = self.fences.get(key)
            if fence is None:
                issues.append(f"live index without CAS fence: {key.wire()}")
            elif (
                fence.status != EntryStatus.LIVE
                or fence.cas != marker.entry.cas
                or fence.version != marker.entry.version
                or fence.lifecycle_id != marker.entry.lifecycle_id
            ):
                issues.append(f"CAS fence disagrees with live entry for {key.wire()}")
            version_marker = self.version_index.get((key, marker.entry.version))
            if version_marker != marker.marker_id:
                issues.append(f"version index mismatch for {key.wire()} v{marker.entry.version}")

        seen_versions: dict[tuple[KeyId, int], str] = {}
        for marker in self.allocator.markers.values():
            identity = (marker.key, marker.entry.version)
            if identity in seen_versions:
                issues.append(
                    f"duplicate valid version {marker.key.wire()} v{marker.entry.version}: "
                    f"{seen_versions[identity]} and {marker.marker_id}"
                )
            seen_versions[identity] = marker.marker_id

        for version_key, marker_id in self.version_index.items():
            if marker_id not in self.allocator.markers:
                issues.append(f"version index references missing marker {marker_id}")

        report = self.memory_report()
        for category, stats in report.items():
            if stats["entries"] > stats["entry_limit"] or stats["bytes"] > stats["byte_limit"]:
                issues.append(f"memory category {category} exceeds explicit cap: {stats}")
        return issues


class RebalanceOrchestrator:
    """Bounded rebalance queue and deterministic planner/runner."""

    def __init__(self, node: CacheNode):
        self.node = node
        self.limits = node.limits
        self.queue: BoundedQueue[RebalanceJob] = BoundedQueue(
            self.limits.max_rebalance_jobs,
            self.limits.rebalance_job_bytes,
        )
        self.history: BoundedRing[RebalanceJob] = BoundedRing(self.limits.max_rebalance_jobs)
        self._seq = 0

    def plan(
        self,
        *,
        page_id: str | None = None,
        source_class_id: str | None = None,
        target_class_id: str | None = None,
    ) -> RebalanceJob:
        with self.node.lock:
            if page_id is not None:
                page = self.node.allocator.pages.get(page_id)
                if page is None:
                    raise KeyError(f"unknown page {page_id}")
            elif source_class_id is not None:
                candidates = [
                    page
                    for page in self.node.allocator.pages.values()
                    if page.class_id == source_class_id and page.state == PageState.ACTIVE
                ]
                if not candidates:
                    raise RebalanceError(f"no active page in {source_class_id}")
                page = max(candidates, key=lambda item: len(item.marker_ids))
            else:
                active_pages = [p for p in self.node.allocator.pages.values() if p.state == PageState.ACTIVE]
                if not active_pages:
                    raise RebalanceError("no active slab page")
                page = max(active_pages, key=lambda item: len(item.marker_ids))

            source_class_id = page.class_id
            if target_class_id is None:
                counts = {
                    class_id: len(members)
                    for class_id, members in self.node.allocator.membership.items()
                }
                target_class_id = sorted(
                    [
                        class_id
                        for class_id in self.node.allocator.classes
                        if class_id != source_class_id
                    ],
                    key=lambda class_id: (counts[class_id], class_id),
                )[0]
            if target_class_id == source_class_id:
                raise RebalanceError("rebalance target must differ from source class")
            self._seq += 1
            job = RebalanceJob(
                job_id=f"rebalance-{self._seq:04d}",
                source_page_id=page.page_id,
                source_class_id=page.class_id,
                target_class_id=target_class_id,
                source_generation=page.generation,
                created_ms=self.node.clock.logical_ms,
                deadline_ms=self.limits.rebalance_deadline_ms,
            )
            self.queue.append(job)
            return job

    def run_next(self) -> RebalanceJob | None:
        if len(self.queue) == 0:
            return None
        job = self.queue.popleft()
        try:
            self.node.execute_rebalance(job)
        except Exception:
            pass
        self.history.append(job)
        return job

    def run_all(self) -> list[RebalanceJob]:
        completed: list[RebalanceJob] = []
        while len(self.queue):
            job = self.run_next()
            if job is not None:
                completed.append(job)
        return completed

    def queue_report(self) -> dict[str, int]:
        return {
            "pending_jobs": len(self.queue),
            "capacity": self.limits.max_rebalance_jobs,
            "bytes_used": self.queue.bytes_used,
            "byte_limit": self.limits.rebalance_queue_byte_limit,
            "rejected": self.queue.rejected,
            "history_jobs": len(self.history),
        }


class CacheCluster:
    """Small deterministic cluster with shared CAS ordering and replication."""

    def __init__(
        self,
        cluster_id: str = "cache-cluster",
        limits: MemoryLimits | None = None,
        node_ids: tuple[str, ...] = ("node-1", "node-2", "node-3"),
        *,
        cas_start: int = 1000,
        clock: LogicalClock | None = None,
    ):
        self.cluster_id = cluster_id
        self.limits = limits or MemoryLimits()
        self.clock = clock or LogicalClock()
        self.cas_issuer = CasIssuer(cas_start)
        self.nodes: dict[str, CacheNode] = {}
        self._lock = threading.RLock()
        for node_id in node_ids:
            self.add_node(node_id)

    def add_node(self, node_id: str, *, epoch: int = 1) -> CacheNode:
        node = CacheNode(
            node_id,
            self.limits,
            clock=self.clock,
            cluster=self,
            cas_issuer=self.cas_issuer,
            epoch=epoch,
        )
        self.nodes[node_id] = node
        return node

    def deliver_message(
        self, message: ReplicationMessage, *, exclude_node_id: str | None = None
    ) -> list[tuple[str, dict[str, Any]]]:
        outcomes: list[tuple[str, dict[str, Any]]] = []
        for node_id, node in list(self.nodes.items()):
            if node_id == exclude_node_id or node.closed or node.state != NodeState.ONLINE:
                continue
            outcomes.append((node_id, node.apply_replication(message)))
        return outcomes

    def enqueue_message(self, node_id: str, message: ReplicationMessage) -> None:
        self.nodes[node_id].inbox.append(message)

    def drain_inbox(self, node_id: str) -> list[dict[str, Any]]:
        node = self.nodes[node_id]
        outcomes: list[dict[str, Any]] = []
        while len(node.inbox):
            message = node.inbox.popleft()
            outcomes.append(node.apply_replication(message))
        return outcomes

    def exchange_lru_reports(
        self, source_node_id: str, target_node_ids: tuple[str, ...] | list[str] | None = None
    ) -> dict[str, Any]:
        source = self.nodes[source_node_id]
        reports = source.build_lru_reports()
        targets = list(target_node_ids or [nid for nid in self.nodes if nid != source_node_id])
        outcomes: list[dict[str, Any]] = []
        for report in reports:
            for target_id in targets:
                if target_id == source_node_id:
                    continue
                applied = self.nodes[target_id].apply_lru_report(report)
                outcomes.append(
                    {
                        "message_id": report.message_id,
                        "target_node": target_id,
                        "applied": applied,
                        "key": report.key.wire() if report.key else None,
                    }
                )
        return {"report_count": len(reports), "outcomes": outcomes}

    def restart_node(self, node_id: str) -> tuple[CacheNode, CacheNode, dict[str, int]]:
        with self._lock:
            old_node = self.nodes[node_id]
            old_node.state = NodeState.RESTARTING
            old_node.closed = True
            new_node = CacheNode(
                node_id,
                self.limits,
                clock=self.clock,
                cluster=self,
                cas_issuer=self.cas_issuer,
                epoch=old_node.epoch + 1,
            )
            new_node.state = NodeState.ONLINE
            self.nodes[node_id] = new_node
            peers = [
                node
                for node in self.nodes.values()
                if node.node_id != node_id and node.state == NodeState.ONLINE and not node.closed
            ]
        rebuild = new_node.rebuild_from_peers(peers)
        return old_node, new_node, rebuild

    def validate(self) -> list[str]:
        issues: list[str] = []
        for node_id, node in self.nodes.items():
            issues.extend(f"{node_id}: {issue}" for issue in node.validate_invariants())
        key_cas: dict[KeyId, dict[str, int]] = {}
        for node in self.nodes.values():
            for key, fence in node.fences.items():
                key_cas.setdefault(key, {})[node.node_id] = fence.cas
        for key, by_node in key_cas.items():
            if len(by_node) > 1 and len(set(by_node.values())) > 1:
                issues.append(f"cluster CAS divergence for {key.wire()}: {by_node}")
        return issues
