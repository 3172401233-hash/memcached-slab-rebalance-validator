# AGENTS.md

This repository is a standard-library-only Python 3.10+ deterministic validator
and reference state machine for memcached slab page reallocation, rolling
restart, CAS fencing, cross-node replication and LRU status propagation.

It is an offline protocol model. It does not drive a real memcached process,
network socket or production node; logical ticks and model bytes are
deterministic accounting.

## Commands

- Run the full pipeline: `./run_checks.sh`
- Run unit tests: `python3 -m unittest discover -s tests -p 'test_*.py' -v`
- Run strict acceptance:
  `python3 -m memcached_slab_rebalance_validator acceptance --strict`
- Run quick CI acceptance:
  `python3 -m memcached_slab_rebalance_validator acceptance --quick --strict`
- Run the safe scenario:
  `python3 -m memcached_slab_rebalance_validator demo`
- Run the deliberate unsafe negative control:
  `python3 -m memcached_slab_rebalance_validator legacy`
- Run seeded chaos:
  `python3 -m memcached_slab_rebalance_validator chaos --cases 32`
- Run SLO and wall probe:
  `python3 -m memcached_slab_rebalance_validator benchmark`

## Invariants

- Identity is `(tenant_id, namespace, key)` plus monotonic `version`,
  cluster-wide `cas` and per-key `lifecycle_id`; a raw key is never global.
- Each live `(KeyId, version)` has exactly one marker/location and one current
  CAS fence. Old CAS, old page generation and old lifecycle requests are
  rejected before mutation.
- A slab page has exactly one current `slab_class_id` and one membership set.
  Rebalance fences the source page, moves markers, preserves payload snapshots,
  zeroes the empty page, then atomically reclassifies and bumps its generation.
- A returned `CacheHit` owns an immutable `bytes` snapshot and a read lease;
  later page zeroing cannot alter returned content.
- LRU reports update only metadata for the exact live CAS/version/lifecycle.
  They never insert values or resurrect expired, evicted or tombstoned keys.
- Replication applies only with monotonic CAS ordering; stale upserts and
  invalidations are rejected. Rolling restart rebuilds from the highest-CAS
  peer snapshot and uses a new node epoch.
- Slab pages, entry markers, CAS states, read leases, rebalance jobs,
  replication inbox, LRU reports and audit rings have explicit count/byte
  limits. Long-lived stores fail closed on overflow.
- Unaffected tenant/namespace traffic must continue to hit during rebalance,
  chaos and rolling restart.
- SLO gates are fixed: rebalance deadline `5000 ms`, throughput ratio
  `>= 0.75`, P99 ratio `<= 1.15`.

## Code style

- Keep the package dependency-free and compatible with Python 3.10+.
- Use deterministic IDs, seeds and reports where reproducibility matters.
- Add or update `tests/` for every state-machine or SLO change.
- Keep `legacy.py` as the intentional negative control; do not make its unsafe
  behavior part of the safe engine.
- Write JSON reports under `artifacts/` when running validation commands.
