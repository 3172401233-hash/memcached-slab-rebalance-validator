"""Command line interface for the slab rebalance validator."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Sequence

from .acceptance import DEFAULT_REPORT_PATH, run_acceptance
from .chaos import run_chaos_suite
from .legacy import run_legacy_incident
from .performance import measure_wallclock_probe, run_benchmark
from .scenarios import run_primary_scenario


def _print_json(payload: object) -> None:
    print(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False))


def _write_json(path: str | None, payload: object) -> None:
    if not path:
        _print_json(payload)
        return
    output_path = Path(path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=False) + "\n",
        encoding="utf-8",
    )
    print(f"Wrote {output_path}", file=sys.stderr)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m memcached_slab_rebalance_validator",
        description="Deterministic memcached slab rebalance race validator",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    acceptance = subparsers.add_parser("acceptance", help="run strict acceptance report")
    acceptance.add_argument("--quick", action="store_true", help="small CI profile")
    acceptance.add_argument("--strict", action="store_true", help="exit non-zero on any failed check")
    acceptance.add_argument("--output", default=DEFAULT_REPORT_PATH, help="JSON report path")
    acceptance.add_argument("--chaos-cases", type=int, default=None, help="chaos seed count")

    demo = subparsers.add_parser("demo", help="run the primary safe scenario")
    demo.add_argument("--output", default=None, help="optional JSON output path")

    legacy = subparsers.add_parser("legacy", help="run deliberate unsafe negative control")
    legacy.add_argument("--seed", type=int, default=7)
    legacy.add_argument("--output", default=None, help="optional JSON output path")

    chaos = subparsers.add_parser("chaos", help="run seeded chaos suite")
    chaos.add_argument("--cases", type=int, default=16)
    chaos.add_argument("--steps", type=int, default=24)
    chaos.add_argument("--output", default=None, help="optional JSON output path")

    benchmark = subparsers.add_parser("benchmark", help="run SLO model and wall probe")
    benchmark.add_argument("--operations", type=int, default=12_000)
    benchmark.add_argument("--output", default=None, help="optional JSON output path")

    probe = subparsers.add_parser("probe", help="run real safe-path wall-clock probe")
    probe.add_argument("--operations", type=int, default=1024)
    probe.add_argument("--repetitions", type=int, default=3)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "acceptance":
        report = run_acceptance(
            output=args.output,
            strict=args.strict,
            quick=args.quick,
            chaos_cases=args.chaos_cases,
        )
        print(
            f"Acceptance {'PASSED' if report['ok'] else 'FAILED'}: "
            f"{report['passed_checks']}/{report['total_checks']} checks"
        )
        if args.output:
            print(f"Report: {args.output}")
        return 0 if report["ok"] or not args.strict else 1

    if args.command == "demo":
        scenario = run_primary_scenario()
        public_report = {
            key: value
            for key, value in scenario.items()
            if key not in {"cluster", "node_a"}
        }
        _write_json(args.output, public_report)
        return 0 if scenario["ok"] else 1

    if args.command == "legacy":
        report = run_legacy_incident(seed=args.seed)
        _write_json(args.output, report)
        return 0 if report["reproduced"] else 1

    if args.command == "chaos":
        report = run_chaos_suite(case_count=args.cases, steps=args.steps)
        _write_json(args.output, report)
        return 0 if report["ok"] else 1

    if args.command == "benchmark":
        report = run_benchmark(operations=args.operations)
        _write_json(args.output, report)
        return 0 if report["modeled_slo"]["passed"] and report["wallclock_probe"]["smoke_passed"] else 1

    if args.command == "probe":
        report = measure_wallclock_probe(
            operations=args.operations, repetitions=args.repetitions
        )
        _print_json(report)
        return 0 if report["smoke_passed"] else 1

    parser.error(f"unknown command {args.command}")
    return 2


if __name__ == "__main__":
    sys.exit(main())
