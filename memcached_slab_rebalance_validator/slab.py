"""Bounded slab page and entry-marker allocation."""

from __future__ import annotations

import threading
from typing import Any

from .bounded import MemoryBudget, MemoryLimits
from .errors import CapacityExceeded, InvariantViolation
from .models import EntryMarker, EntryRecord, KeyId, PageState, SlabClass, SlabPage


DEFAULT_SLAB_CLASSES = (
    SlabClass("slab-64", 64, 4096, 56),
    SlabClass("slab-128", 128, 4096, 28),
    SlabClass("slab-256", 256, 4096, 12),
    SlabClass("slab-1024", 1024, 4096, 3),
    SlabClass("slab-4096", 4096, 4096, 1),
)


class SlabAllocator:
    """Owns physical-model pages and markers.

    A page has exactly one ``class_id`` and appears in exactly one membership
    set.  Reclassification changes that atomically after the old contents have
    been moved and zeroed.
    """

    def __init__(
        self,
        limits: MemoryLimits | None = None,
        classes: tuple[SlabClass, ...] = DEFAULT_SLAB_CLASSES,
    ):
        self.limits = limits or MemoryLimits()
        self.classes: dict[str, SlabClass] = {item.class_id: item for item in classes}
        self.pages: dict[str, SlabPage] = {}
        self.markers: dict[str, EntryMarker] = {}
        self.membership: dict[str, set[str]] = {class_id: set() for class_id in self.classes}
        self.page_budget = MemoryBudget(self.limits.slab_page_byte_limit)
        self.marker_budget = MemoryBudget(self.limits.entry_marker_byte_limit)
        self._page_seq = 0
        self._marker_seq = 0
        self._lock = threading.RLock()

    def class_for_value(self, value_length: int) -> SlabClass:
        for slab_class in sorted(self.classes.values(), key=lambda item: item.item_size):
            if value_length <= slab_class.item_size:
                return slab_class
        raise CapacityExceeded(f"value {value_length} bytes exceeds largest slab class")

    def allocate_page(self, class_id: str, *, created_tick: int = 0) -> SlabPage:
        with self._lock:
            slab_class = self.classes.get(class_id)
            if slab_class is None:
                raise KeyError(f"unknown slab class {class_id}")
            if len(self.pages) >= self.limits.max_slab_pages:
                self.page_budget.rejections += 1
                raise CapacityExceeded(
                    f"max slab pages {self.limits.max_slab_pages} reached"
                )
            self.page_budget.reserve(slab_class.page_bytes)
            self._page_seq += 1
            page_id = f"page-{self._page_seq:04d}"
            page = SlabPage(
                page_id=page_id,
                class_id=class_id,
                created_tick=created_tick,
            )
            self.pages[page_id] = page
            self.membership[class_id].add(page_id)
            return page

    def find_page_with_slot(
        self,
        class_id: str,
        *,
        exclude_page_id: str | None = None,
        active_only: bool = True,
    ) -> SlabPage | None:
        with self._lock:
            for page_id in sorted(self.membership.get(class_id, set())):
                if page_id == exclude_page_id:
                    continue
                page = self.pages[page_id]
                if active_only and page.state != PageState.ACTIVE:
                    continue
                slab_class = self.classes[class_id]
                if len(page.marker_ids) < slab_class.slots_per_page:
                    return page
            return None

    def allocate_marker(
        self,
        page: SlabPage,
        key: KeyId,
        entry: EntryRecord,
    ) -> EntryMarker:
        with self._lock:
            slab_class = self.classes[page.class_id]
            if len(page.marker_ids) >= slab_class.slots_per_page:
                raise CapacityExceeded(
                    f"page {page.page_id} has no free marker slot in {page.class_id}"
                )
            free_slots = set(range(slab_class.slots_per_page)) - page.used_slots
            if not free_slots:
                raise CapacityExceeded(f"page {page.page_id} slot accounting exhausted")
            self.marker_budget.reserve(self.limits.entry_marker_bytes)
            self._marker_seq += 1
            marker_id = f"marker-{self._marker_seq:06d}"
            slot = min(free_slots)
            marker = EntryMarker(
                marker_id=marker_id,
                page_id=page.page_id,
                slot=slot,
                key=key,
                entry=entry,
            )
            self.markers[marker_id] = marker
            page.marker_ids.append(marker_id)
            page.used_slots.add(slot)
            return marker

    def remove_marker(self, marker: EntryMarker) -> None:
        with self._lock:
            page = self.pages.get(marker.page_id)
            if page is not None:
                if marker.marker_id in page.marker_ids:
                    page.marker_ids.remove(marker.marker_id)
                page.used_slots.discard(marker.slot)
            self.markers.pop(marker.marker_id, None)
            self.marker_budget.release(self.limits.entry_marker_bytes)

    def move_marker(self, marker: EntryMarker, destination: SlabPage) -> EntryMarker:
        """Move a marker without changing its stable marker id/version."""
        with self._lock:
            source = self.pages[marker.page_id]
            destination_class = self.classes[destination.class_id]
            if len(destination.marker_ids) >= destination_class.slots_per_page:
                raise CapacityExceeded(
                    f"destination page {destination.page_id} has no free slot"
                )
            free_slots = set(range(destination_class.slots_per_page)) - destination.used_slots
            if not free_slots:
                raise CapacityExceeded(
                    f"destination page {destination.page_id} slot accounting exhausted"
                )
            if marker.marker_id in source.marker_ids:
                source.marker_ids.remove(marker.marker_id)
            source.used_slots.discard(marker.slot)
            slot = min(free_slots)
            marker.page_id = destination.page_id
            marker.slot = slot
            destination.marker_ids.append(marker.marker_id)
            destination.used_slots.add(slot)
            return marker

    def zero_page(self, page: SlabPage, *, now_ms: float) -> None:
        with self._lock:
            if page.marker_ids:
                raise InvariantViolation(
                    f"cannot zero page {page.page_id} with {len(page.marker_ids)} markers"
                )
            page.state = PageState.ZEROED
            page.zero_count += 1
            page.zeroed_at_ms = now_ms
            page.bytes_zeroed += self.limits.slab_page_bytes

    def reclassify_page(
        self,
        page: SlabPage,
        target_class_id: str,
        *,
        now_tick: int,
    ) -> SlabPage:
        with self._lock:
            if target_class_id not in self.classes:
                raise KeyError(f"unknown target slab class {target_class_id}")
            if page.marker_ids:
                raise InvariantViolation(
                    f"cannot reclassify {page.page_id} with live markers"
                )
            old_class_id = page.class_id
            if old_class_id == target_class_id:
                raise RebalanceClassError(
                    f"page {page.page_id} already belongs to {target_class_id}"
                )
            old_members = self.membership[old_class_id]
            old_members.discard(page.page_id)
            page.class_id = target_class_id
            page.generation += 1
            page.state = PageState.ACTIVE
            page.rebalance_job_id = None
            page.used_slots.clear()
            page.created_tick = now_tick
            self.membership[target_class_id].add(page.page_id)
            return page

    def validate_membership(self) -> list[str]:
        issues: list[str] = []
        seen: set[str] = set()
        for class_id, member_ids in self.membership.items():
            for page_id in member_ids:
                if page_id in seen:
                    issues.append(f"page {page_id} belongs to multiple slab classes")
                seen.add(page_id)
                page = self.pages.get(page_id)
                if page is None:
                    issues.append(f"membership references missing page {page_id}")
                elif page.class_id != class_id:
                    issues.append(
                        f"page {page_id}.class_id={page.class_id} but membership={class_id}"
                    )
        for page_id, page in self.pages.items():
            if page_id not in seen:
                issues.append(f"page {page_id} is not in any slab class membership")
            for marker_id in page.marker_ids:
                marker = self.markers.get(marker_id)
                if marker is None:
                    issues.append(f"page {page_id} references missing marker {marker_id}")
                elif marker.page_id != page_id:
                    issues.append(f"marker {marker_id} location disagrees with page list")
        return issues

    def memory_report(self) -> dict[str, Any]:
        return {
            "slab_pages": self.page_budget.report(len(self.pages), self.limits.max_slab_pages),
            "entry_markers": self.marker_budget.report(
                len(self.markers), self.limits.max_entry_markers
            ),
        }


class RebalanceClassError(CapacityExceeded):
    code = "REBALANCE_CLASS_ERROR"
