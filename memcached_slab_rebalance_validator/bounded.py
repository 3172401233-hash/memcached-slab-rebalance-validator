"""Small deterministic bounded containers and explicit memory budgets."""

from __future__ import annotations

from collections import OrderedDict, deque
from dataclasses import dataclass, field
from typing import Generic, Iterable, Iterator, TypeVar

from .errors import CapacityExceeded

T = TypeVar("T")
K = TypeVar("K")
V = TypeVar("V")


@dataclass
class MemoryLimits:
    """Hard logical budgets.

    Byte counts are protocol-model bytes, not measured RSS.  Every long-lived
    structure in the validator is charged against one of these limits.
    """

    max_slab_pages: int = 64
    slab_page_bytes: int = 4096
    max_entry_markers: int = 512
    entry_marker_bytes: int = 128
    max_cas_states: int = 1024
    cas_state_bytes: int = 128
    max_rebalance_jobs: int = 32
    rebalance_job_bytes: int = 512
    max_read_leases: int = 256
    read_lease_bytes: int = 256
    max_replication_messages: int = 2048
    replication_message_bytes: int = 256
    max_lru_reports: int = 1024
    lru_report_bytes: int = 128
    max_audit_events: int = 2048
    audit_event_bytes: int = 96

    rebalance_deadline_ms: float = 5000.0
    throughput_min_ratio: float = 0.75
    p99_max_ratio: float = 1.15

    @property
    def slab_page_byte_limit(self) -> int:
        return self.max_slab_pages * self.slab_page_bytes

    @property
    def entry_marker_byte_limit(self) -> int:
        return self.max_entry_markers * self.entry_marker_bytes

    @property
    def cas_state_byte_limit(self) -> int:
        return self.max_cas_states * self.cas_state_bytes

    @property
    def rebalance_queue_byte_limit(self) -> int:
        return self.max_rebalance_jobs * self.rebalance_job_bytes

    @property
    def read_lease_byte_limit(self) -> int:
        return self.max_read_leases * self.read_lease_bytes

    @property
    def replication_byte_limit(self) -> int:
        return self.max_replication_messages * self.replication_message_bytes

    @property
    def lru_report_byte_limit(self) -> int:
        return self.max_lru_reports * self.lru_report_bytes

    @property
    def audit_byte_limit(self) -> int:
        return self.max_audit_events * self.audit_event_bytes

    def total_byte_limit(self) -> int:
        return (
            self.slab_page_byte_limit
            + self.entry_marker_byte_limit
            + self.cas_state_byte_limit
            + self.rebalance_queue_byte_limit
            + self.read_lease_byte_limit
            + self.replication_byte_limit
            + self.lru_report_byte_limit
            + self.audit_byte_limit
        )


@dataclass
class MemoryBudget:
    """Count and byte budget with peak and rejection accounting."""

    limit_bytes: int
    used_bytes: int = 0
    peak_bytes: int = 0
    reservations: int = 0
    releases: int = 0
    rejections: int = 0

    def reserve(self, size: int) -> None:
        if size < 0:
            raise ValueError("memory reservation cannot be negative")
        if self.used_bytes + size > self.limit_bytes:
            self.rejections += 1
            raise CapacityExceeded(
                f"memory budget exceeded: {self.used_bytes}+{size} > {self.limit_bytes}"
            )
        self.used_bytes += size
        self.reservations += 1
        self.peak_bytes = max(self.peak_bytes, self.used_bytes)

    def release(self, size: int) -> None:
        self.used_bytes = max(0, self.used_bytes - size)
        self.releases += 1

    def report(self, entries: int, entry_limit: int) -> dict[str, int]:
        return {
            "entries": entries,
            "entry_limit": entry_limit,
            "bytes": self.used_bytes,
            "byte_limit": self.limit_bytes,
            "peak_bytes": self.peak_bytes,
            "rejections": self.rejections,
        }


class BoundedQueue(Generic[T]):
    """FIFO queue with hard item-count and byte budgets."""

    def __init__(self, capacity: int, item_bytes: int = 0, byte_limit: int | None = None):
        if capacity <= 0:
            raise ValueError("queue capacity must be positive")
        self.capacity = capacity
        self.item_bytes = item_bytes
        self.byte_limit = byte_limit if byte_limit is not None else capacity * item_bytes
        self._items: deque[T] = deque()
        self.bytes_used = 0
        self.total_added = 0
        self.rejected = 0

    def append(self, item: T, size: int | None = None) -> None:
        cost = self.item_bytes if size is None else size
        if len(self._items) >= self.capacity or self.bytes_used + cost > self.byte_limit:
            self.rejected += 1
            raise CapacityExceeded(
                f"bounded queue overflow: len={len(self._items)}/{self.capacity}, "
                f"bytes={self.bytes_used}+{cost}/{self.byte_limit}"
            )
        self._items.append(item)
        self.bytes_used += cost
        self.total_added += 1

    def popleft(self, size: int | None = None) -> T:
        item = self._items.popleft()
        cost = self.item_bytes if size is None else size
        self.bytes_used = max(0, self.bytes_used - cost)
        return item

    def extend(self, items: Iterable[T], size: int | None = None) -> None:
        for item in items:
            self.append(item, size=size)

    def snapshot(self) -> list[T]:
        return list(self._items)

    def clear(self) -> None:
        self._items.clear()
        self.bytes_used = 0

    def __len__(self) -> int:
        return len(self._items)

    def __iter__(self) -> Iterator[T]:
        return iter(self._items)


class HardBoundedMap(Generic[K, V]):
    """Dict-like map that fails closed when a new key exceeds capacity."""

    def __init__(self, capacity: int, byte_budget: MemoryBudget | None = None):
        if capacity <= 0:
            raise ValueError("map capacity must be positive")
        self.capacity = capacity
        self._items: OrderedDict[K, V] = OrderedDict()
        self.budget = byte_budget
        self.rejected = 0

    def __setitem__(self, key: K, value: V) -> None:
        if key not in self._items and len(self._items) >= self.capacity:
            self.rejected += 1
            raise CapacityExceeded(f"hard bounded map full: {len(self._items)}/{self.capacity}")
        self._items[key] = value

    def __getitem__(self, key: K) -> V:
        return self._items[key]

    def get(self, key: K, default: V | None = None) -> V | None:
        return self._items.get(key, default)

    def __contains__(self, key: object) -> bool:
        return key in self._items

    def __delitem__(self, key: K) -> None:
        del self._items[key]

    def __len__(self) -> int:
        return len(self._items)

    def keys(self) -> Iterable[K]:
        return self._items.keys()

    def values(self) -> Iterable[V]:
        return self._items.values()

    def items(self) -> Iterable[tuple[K, V]]:
        return self._items.items()

    def snapshot(self) -> dict[K, V]:
        return dict(self._items)


class BoundedRing(Generic[T]):
    """Fixed-capacity ring used for deterministic audit/history samples."""

    def __init__(self, capacity: int):
        if capacity <= 0:
            raise ValueError("ring capacity must be positive")
        self.capacity = capacity
        self._items: deque[T] = deque(maxlen=capacity)
        self.total_added = 0
        self.evicted = 0

    def append(self, item: T) -> None:
        if len(self._items) == self.capacity:
            self.evicted += 1
        self._items.append(item)
        self.total_added += 1

    def snapshot(self) -> list[T]:
        return list(self._items)

    def __len__(self) -> int:
        return len(self._items)
