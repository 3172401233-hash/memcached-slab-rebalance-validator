#!/usr/bin/env python3
"""Root entry point for the memcached slab rebalance validator."""

from memcached_slab_rebalance_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main())
