"""Domain models for the slab rebalance validator.

The model is deliberately explicit about identities and generations.  A raw
cache key is never sufficient: every entry is scoped by tenant and namespace,
and every physical page has a generation that changes when it is reclaimed or
reclassified.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any


class EntryStatus(str, Enum):
    LIVE = "live"
    EXPIRED = "expired"
    EVICTED = "evicted"
    TOMBSTONE = "tombstone"


class PageState(str, Enum):
    ACTIVE = "active"
    REBALANCING = "rebalancing"
    ZEROED = "zeroed"


class NodeState(str, Enum):
    ONLINE = "online"
    DRAINING = "draining"
    RESTARTING = "restarting"


class RebalanceState(str, Enum):
    PENDING = "pending"
    FENCED = "fenced"
    MIGRATING = "migrating"
    DRAINED = "drained"
    ZEROED = "zeroed"
    COMPLETED = "completed"
    FAILED = "failed"


class ReplicationKind(str, Enum):
    ENTRY_UPSERT = "entry_upsert"
    LRU_REPORT = "lru_report"
    INVALIDATE = "invalidate"
    SNAPSHOT_ENTRY = "snapshot_entry"


@dataclass(frozen=True, order=True)
class KeyId:
    """Tenant-scoped cache identity."""

    tenant_id: str
    namespace: str
    key: str

    def wire(self) -> str:
        return f"{self.tenant_id}/{self.namespace}/{self.key}"

    @classmethod
    def parse(cls, wire: str) -> "KeyId":
        tenant_id, namespace, key = wire.split("/", 2)
        return cls(tenant_id=tenant_id, namespace=namespace, key=key)


@dataclass
class EntryRecord:
    """One immutable-value version attached to a mutable current location."""

    key: KeyId
    lifecycle_id: int
    version: int
    cas: int
    value: bytes
    created_tick: int
    updated_tick: int
    expires_at: int | None = None
    last_access_tick: int = 0
    access_count: int = 0
    origin_node_id: str = ""

    def __post_init__(self) -> None:
        self.value = bytes(self.value)

    def is_expired(self, now_tick: int) -> bool:
        return self.expires_at is not None and now_tick >= self.expires_at

    def byte_size(self) -> int:
        return len(self.value) + 160

    def to_evidence(self) -> dict[str, Any]:
        return {
            "key": self.key.wire(),
            "lifecycle_id": self.lifecycle_id,
            "version": self.version,
            "cas": self.cas,
            "value": self.value.decode("utf-8", errors="replace"),
            "expires_at": self.expires_at,
            "last_access_tick": self.last_access_tick,
            "access_count": self.access_count,
            "origin_node_id": self.origin_node_id,
        }


@dataclass
class CasFence:
    """Current CAS/lifecycle fence retained after an entry leaves a page."""

    key: KeyId
    cas: int
    version: int
    lifecycle_id: int
    status: EntryStatus = EntryStatus.LIVE
    expires_at: int | None = None
    updated_tick: int = 0

    def byte_size(self) -> int:
        return 128 + len(self.key.wire())


@dataclass
class SlabClass:
    class_id: str
    item_size: int
    page_bytes: int
    slots_per_page: int


@dataclass
class SlabPage:
    page_id: str
    class_id: str
    generation: int = 1
    state: PageState = PageState.ACTIVE
    marker_ids: list[str] = field(default_factory=list)
    used_slots: set[int] = field(default_factory=set)
    rebalance_job_id: str | None = None
    created_tick: int = 0
    zero_count: int = 0
    zeroed_at_ms: float | None = None
    bytes_zeroed: int = 0

    def byte_size(self, page_bytes: int) -> int:
        return page_bytes


@dataclass
class EntryMarker:
    marker_id: str
    page_id: str
    slot: int
    key: KeyId
    entry: EntryRecord
    state: str = "active"


@dataclass(frozen=True)
class ReadLease:
    """A returned hit owns an independent snapshot of the payload."""

    lease_id: str
    key: KeyId
    cas: int
    version: int
    lifecycle_id: int
    page_id: str
    page_generation: int
    value_snapshot: bytes
    granted_ms: float

    def byte_size(self) -> int:
        return 256 + len(self.value_snapshot)


@dataclass(frozen=True)
class CacheHit:
    key: KeyId
    value: bytes
    cas: int
    version: int
    lifecycle_id: int
    node_id: str
    lease_id: str
    page_id: str
    page_generation: int

    def value_text(self) -> str:
        return self.value.decode("utf-8", errors="replace")

    def evidence(self) -> dict[str, Any]:
        return {
            "key": self.key.wire(),
            "value": self.value_text(),
            "cas": self.cas,
            "version": self.version,
            "lifecycle_id": self.lifecycle_id,
            "node_id": self.node_id,
            "lease_id": self.lease_id,
            "page_id": self.page_id,
            "page_generation": self.page_generation,
        }


@dataclass
class CasRequest:
    request_id: str
    key: KeyId
    expected_cas: int | None
    value: bytes
    ttl_ticks: int | None = None
    tick: int = 0
    source_node_id: str = ""
    source_epoch: int = 1
    target_node_epoch: int | None = None
    source_page_id: str | None = None
    source_page_generation: int | None = None
    lifecycle_id: int | None = None
    expected_version: int | None = None
    replicate: bool = True

    def __post_init__(self) -> None:
        self.value = bytes(self.value)


@dataclass
class CasResult:
    ok: bool
    status: str
    request_id: str
    cas: int | None = None
    version: int | None = None
    lifecycle_id: int | None = None
    hit: CacheHit | None = None
    error_code: str | None = None
    detail: str = ""

    def evidence(self) -> dict[str, Any]:
        return {
            "ok": self.ok,
            "status": self.status,
            "request_id": self.request_id,
            "cas": self.cas,
            "version": self.version,
            "lifecycle_id": self.lifecycle_id,
            "error_code": self.error_code,
            "detail": self.detail,
        }


@dataclass
class ReplicationMessage:
    message_id: str
    kind: ReplicationKind
    source_node_id: str
    source_epoch: int
    tick: int
    key: KeyId | None = None
    cas: int = 0
    version: int = 0
    lifecycle_id: int = 0
    expires_at: int | None = None
    value: bytes | None = None
    last_access_tick: int = 0
    access_count: int = 0
    report_seq: int = 0
    target_node_id: str | None = None

    def __post_init__(self) -> None:
        if self.value is not None:
            self.value = bytes(self.value)
        if isinstance(self.kind, str):
            self.kind = ReplicationKind(self.kind)

    def evidence(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "kind": self.kind.value,
            "source_node_id": self.source_node_id,
            "source_epoch": self.source_epoch,
            "tick": self.tick,
            "key": self.key.wire() if self.key else None,
            "cas": self.cas,
            "version": self.version,
            "lifecycle_id": self.lifecycle_id,
            "expires_at": self.expires_at,
            "value": self.value.decode("utf-8", errors="replace") if self.value else None,
            "last_access_tick": self.last_access_tick,
            "access_count": self.access_count,
            "report_seq": self.report_seq,
            "target_node_id": self.target_node_id,
        }


@dataclass
class RebalanceJob:
    job_id: str
    source_page_id: str
    source_class_id: str
    target_class_id: str
    source_generation: int
    created_ms: float
    deadline_ms: float
    state: RebalanceState = RebalanceState.PENDING
    migrated_keys: list[str] = field(default_factory=list)
    events: list[dict[str, Any]] = field(default_factory=list)
    migration_count: int = 0
    duration_ms: float | None = None
    wall_duration_ms: float | None = None
    zeroed: bool = False
    reclassified: bool = False
    error: str | None = None

    def add_event(self, phase: str, detail: str = "", **evidence: Any) -> None:
        event = {"phase": phase, "detail": detail}
        event.update(evidence)
        self.events.append(event)

    def evidence(self) -> dict[str, Any]:
        return {
            "job_id": self.job_id,
            "source_page_id": self.source_page_id,
            "source_class_id": self.source_class_id,
            "target_class_id": self.target_class_id,
            "source_generation": self.source_generation,
            "state": self.state.value,
            "migrated_keys": list(self.migrated_keys),
            "migration_count": self.migration_count,
            "duration_ms": self.duration_ms,
            "wall_duration_ms": self.wall_duration_ms,
            "zeroed": self.zeroed,
            "reclassified": self.reclassified,
            "error": self.error,
            "events": list(self.events),
        }


@dataclass
class LogicalClock:
    tick: int = 0
    logical_ms: float = 0.0

    def advance(self, ticks: int = 1, milliseconds: float | None = None) -> None:
        self.tick += ticks
        self.logical_ms += float(ticks if milliseconds is None else milliseconds)


@dataclass
class NodeCounters:
    gets: int = 0
    hits: int = 0
    misses: int = 0
    sets: int = 0
    cas_ok: int = 0
    cas_conflicts: int = 0
    stale_fences: int = 0
    tenant_rejections: int = 0
    deletes: int = 0
    expirations: int = 0
    evictions: int = 0
    leases_created: int = 0
    leases_released: int = 0
    lru_reports_received: int = 0
    lru_reports_applied: int = 0
    stale_lru_rejected: int = 0
    replication_received: int = 0
    replication_applied: int = 0
    replication_rejected: int = 0
    rebalances_completed: int = 0
    rebalance_failures: int = 0
    pages_zeroed: int = 0
    capacity_rejections: int = 0

    def as_dict(self) -> dict[str, int]:
        return dict(self.__dict__)
