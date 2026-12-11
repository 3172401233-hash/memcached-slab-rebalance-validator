"""Deliberately unsafe legacy model used as a negative control.

This module is not the validator implementation.  It reproduces the failure
chain described in the task using raw keys, mutable page buffers, dual slab
membership, trusted stale page handles and LRU reports that carry values.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class LegacyPage:
    page_id: str
    source_class_id: str
    classes: set[str] = field(default_factory=set)
    generation: int = 1
    buffers: dict[str, bytearray] = field(default_factory=dict)
    zero_count: int = 0

    def zero_buffers(self) -> None:
        for buffer in self.buffers.values():
            for index in range(len(buffer)):
                buffer[index] = 0
        self.zero_count += 1


@dataclass
class LegacyItem:
    key: str
    value: bytearray
    cas: int
    tenant_id: str | None
    page_id: str | None
    generation: int = 1
    expired: bool = False

    def text(self) -> str:
        return bytes(self.value).decode("utf-8", errors="replace")


class BuggyLegacyCache:
    def __init__(self) -> None:
        self.pages: dict[str, LegacyPage] = {}
        self.membership: dict[str, set[str]] = {}
        self.items: dict[str, LegacyItem] = {}
        self.event_log: list[dict[str, Any]] = []
        self.records: list[dict[str, Any]] = []
        self.lru_reports: list[dict[str, Any]] = []
        self.replication_messages: list[dict[str, Any]] = []
        self.violations: list[dict[str, Any]] = []

    def allocate_page(self, page_id: str, class_id: str) -> LegacyPage:
        page = LegacyPage(page_id=page_id, source_class_id=class_id, classes={class_id})
        self.pages[page_id] = page
        self.membership.setdefault(class_id, set()).add(page_id)
        self._log("allocate-page", page_id=page_id, class_id=class_id)
        return page

    def _log(self, event: str, **evidence: Any) -> None:
        self.event_log.append({"event": event, **evidence})

    def _violation(self, code: str, title: str, **evidence: Any) -> None:
        self.violations.append({"code": code, "title": title, "evidence": evidence})

    def put_raw(
        self,
        key: str,
        value: bytes | str,
        cas: int,
        *,
        tenant_id: str | None = None,
        page_id: str | None = None,
        generation: int = 1,
    ) -> LegacyItem:
        payload = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        item = LegacyItem(
            key=key,
            value=bytearray(payload),
            cas=cas,
            tenant_id=tenant_id,
            page_id=page_id,
            generation=generation,
        )
        self.items[key] = item
        if page_id is not None and page_id in self.pages:
            self.pages[page_id].buffers[key] = item.value
        record = {"key": key, "cas": cas, "tenant_id": tenant_id, "page_id": page_id}
        self.records.append(record)
        return item

    def read_view(self, key: str) -> memoryview:
        return memoryview(self.items[key].value)

    def read_text(self, key: str) -> str:
        return self.items[key].text()

    def unsafe_rebalance(self, page_id: str, target_class_id: str) -> None:
        page = self.pages[page_id]
        # The bug: the page is published into the target class before the
        # source membership is removed and before contents are drained.
        self.membership.setdefault(target_class_id, set()).add(page_id)
        page.classes.add(target_class_id)
        self._log(
            "unsafe-rebalance",
            page_id=page_id,
            source_class=page.source_class_id,
            target_class=target_class_id,
            classes=sorted(page.classes),
        )
        if page.classes & {page.source_class_id, target_class_id} and len(page.classes) > 1:
            self._violation(
                "DUAL_SLAB_CLASS_OWNERSHIP",
                "页面同时出现在两个 slab class 的成员集合中",
                page_id=page_id,
                classes=sorted(page.classes),
                membership={name: sorted(ids) for name, ids in self.membership.items()},
            )

    def zero_page(self, page_id: str) -> None:
        page = self.pages[page_id]
        page.zero_buffers()
        self._log("zero-page", page_id=page_id, zero_count=page.zero_count)

    def stale_page_cas(self, request: dict[str, Any]) -> None:
        # The legacy path trusts the stale page handle and raw key.  It does
        # not compare tenant scope, page generation, lifecycle or current CAS.
        key = request["key"]
        self.put_raw(
            key,
            request["value"],
            request["expected_cas"],
            tenant_id=request.get("tenant_id"),
            page_id=request.get("page_id"),
            generation=request.get("page_generation", 1),
        )
        self._violation(
            "OLD_CAS_OVERWRITES_REINCARNATED_VERSION",
            "迟到 CAS 经旧页面句柄覆盖了同 key 的新版本",
            request_id=request.get("request_id"),
            key=key,
            expected_cas=request["expected_cas"],
            resulting_cas=self.items[key].cas,
            resulting_value=self.read_text(key),
            resulting_tenant=self.items[key].tenant_id,
        )

    def apply_lru_report(self, report: dict[str, Any]) -> str:
        self.lru_reports.append(report)
        entry = report["entry"]
        self.put_raw(
            report["key"],
            entry["value"],
            entry["cas"],
            tenant_id=entry.get("tenant_id"),
            page_id=entry.get("page_id"),
        )
        self._violation(
            "STALE_LRU_RESURRECTS_EXPIRED",
            "节点上报的 LRU 状态携带完整条目并在另一节点复活过期数据",
            report_seq=report.get("report_seq"),
            key=report["key"],
            resurrected_value=self.read_text(report["key"]),
            cas=entry["cas"],
        )
        return self.read_text(report["key"])

    def apply_replication(self, message: dict[str, Any]) -> None:
        self.replication_messages.append(message)
        if message["kind"] != "entry_upsert":
            return
        # No monotonic CAS/version fence: an older replicated write wins when
        # it is delivered late.
        self.put_raw(
            message["key"],
            message["value"],
            message["cas"],
            tenant_id=message.get("tenant_id"),
            page_id=message.get("page_id"),
        )
        if message.get("is_late_old_version"):
            self._violation(
                "STALE_REPLICATION_OVERWRITES_NEW",
                "迟到跨节点复制消息未按 CAS 排序并覆盖新版本",
                key=message["key"],
                late_cas=message["cas"],
                resulting_value=self.read_text(message["key"]),
            )

    def append_unbounded_audit(self, count: int = 512) -> None:
        for index in range(count):
            self.event_log.append({"unbounded_audit_index": index})
        self._violation(
            "UNBOUNDED_CACHE_STATE",
            "legacy 审计/记录结构只追加且没有容量上限",
            event_log_length=len(self.event_log),
            records_length=len(self.records),
            bounded=False,
        )


def run_legacy_incident(seed: int = 7) -> dict[str, Any]:
    cache = BuggyLegacyCache()
    page_id = "legacy-page-0001"
    cache.allocate_page(page_id, "slab-64")

    shared_key = "shared-key"
    cache.put_raw(
        shared_key,
        "old-tenant-secret-value",
        cas=101,
        tenant_id="tenant-alpha",
        page_id=page_id,
        generation=1,
    )
    returned_view = cache.read_view(shared_key)
    returned_before_zero = bytes(returned_view.tobytes())

    cache.unsafe_rebalance(page_id, "slab-256")
    cache.zero_page(page_id)
    returned_after_zero = bytes(returned_view.tobytes())
    if any(byte != 0 for byte in returned_after_zero):
        cache._violation(
            "RETURNED_HIT_CORRUPTED_BY_PAGE_CLEAR",
            "已返回的命中视图引用可清零页面缓冲",
            before=returned_before_zero.decode(),
            after=returned_after_zero.decode(errors="replace"),
        )
    else:
        cache._violation(
            "RETURNED_HIT_CORRUPTED_BY_PAGE_CLEAR",
            "已返回命中值的内存视图在页面清零后全部变成零字节",
            before=returned_before_zero.decode(),
            after_hex=returned_after_zero.hex(),
            nonzero_after=sum(returned_after_zero),
        )

    cache.put_raw(
        shared_key,
        "new-tenant-beta-value",
        cas=202,
        tenant_id="tenant-beta",
        page_id=page_id,
        generation=2,
    )
    leaked_value = cache.read_text(shared_key)
    cache._violation(
        "CROSS_TENANT_RAW_KEY_LEAK",
        "旧租户用裸 key 读取到了回收页面上新租户创建的条目",
        requested_tenant="tenant-alpha",
        actual_tenant=cache.items[shared_key].tenant_id,
        leaked_value=leaked_value,
        key=shared_key,
    )

    cache.stale_page_cas(
        {
            "request_id": "late-legacy-cas",
            "key": shared_key,
            "expected_cas": 101,
            "value": "late-cas-overwrites-new-tenant",
            "tenant_id": "tenant-alpha",
            "page_id": page_id,
            "page_generation": 1,
        }
    )

    expired_key = "expired-lru-key"
    cache.put_raw(
        expired_key,
        "expired-cache-payload",
        cas=303,
        tenant_id="tenant-alpha",
        page_id="legacy-page-0002",
    )
    del cache.items[expired_key]
    lru_report = {
        "report_seq": 99,
        "source_node": "legacy-node-2",
        "key": expired_key,
        "entry": {
            "value": "expired-cache-payload",
            "cas": 303,
            "tenant_id": "tenant-alpha",
            "page_id": "legacy-page-0002",
        },
    }
    resurrected = cache.apply_lru_report(lru_report)

    replica_key = "replica-key"
    cache.apply_replication(
        {
            "kind": "entry_upsert",
            "key": replica_key,
            "cas": 401,
            "value": "replica-old-v1",
            "tenant_id": "tenant-alpha",
        }
    )
    cache.apply_replication(
        {
            "kind": "entry_upsert",
            "key": replica_key,
            "cas": 402,
            "value": "replica-new-v2",
            "tenant_id": "tenant-alpha",
        }
    )
    cache.apply_replication(
        {
            "kind": "entry_upsert",
            "key": replica_key,
            "cas": 401,
            "value": "replica-late-old-v1",
            "tenant_id": "tenant-alpha",
            "is_late_old_version": True,
        }
    )

    cache.append_unbounded_audit(512)
    codes = {violation["code"] for violation in cache.violations}
    required = {
        "DUAL_SLAB_CLASS_OWNERSHIP",
        "RETURNED_HIT_CORRUPTED_BY_PAGE_CLEAR",
        "CROSS_TENANT_RAW_KEY_LEAK",
        "OLD_CAS_OVERWRITES_REINCARNATED_VERSION",
        "STALE_LRU_RESURRECTS_EXPIRED",
        "STALE_REPLICATION_OVERWRITES_NEW",
        "UNBOUNDED_CACHE_STATE",
    }
    return {
        "reproduced": required.issubset(codes),
        "seed": seed,
        "codes": sorted(codes),
        "required_codes": sorted(required),
        "violations": cache.violations,
        "counters": {
            "pages": len(cache.pages),
            "items": len(cache.items),
            "event_log_entries": len(cache.event_log),
            "records": len(cache.records),
            "lru_reports": len(cache.lru_reports),
            "replication_messages": len(cache.replication_messages),
            "violations": len(cache.violations),
            "resurrected_lru_value": resurrected,
            "cross_tenant_leaked_value": leaked_value,
            "late_cas_resulting_value": cache.items[shared_key].text(),
            "late_replication_resulting_value": cache.read_text(replica_key),
            "returned_before_zero": returned_before_zero.decode(),
            "returned_after_zero_hex": returned_after_zero.hex(),
        },
    }
