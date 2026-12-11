#!/usr/bin/env python3
"""Convenience strict acceptance entry point."""

from memcached_slab_rebalance_validator.cli import main

if __name__ == "__main__":
    raise SystemExit(main(["acceptance", "--strict"]))
