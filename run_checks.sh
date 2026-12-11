#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"

python3 --version
python3 -m compileall -q memcached_slab_rebalance_validator tests
python3 -m unittest discover -s tests -p 'test_*.py' -v

python3 -m memcached_slab_rebalance_validator acceptance \
  --strict \
  --output artifacts/memcached-slab-rebalance-report.json

python3 -m memcached_slab_rebalance_validator demo \
  --output artifacts/memcached-slab-demo.json

python3 -m memcached_slab_rebalance_validator legacy \
  --seed 80341 \
  --output artifacts/memcached-slab-legacy-incident.json

python3 -m memcached_slab_rebalance_validator chaos \
  --cases 32 \
  --steps 24 \
  --output artifacts/memcached-slab-chaos.json

echo "All checks passed. Report: artifacts/memcached-slab-rebalance-report.json"
