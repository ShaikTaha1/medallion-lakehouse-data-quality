"""CLI entrypoint for the medallion lakehouse pipeline."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from .pipeline import run_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="lakehouse",
        description="Run the Bronze -> Silver -> Gold medallion lakehouse pipeline with data quality gates.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_cmd = sub.add_parser("run", help="Execute full medallion pipeline and generate DQ reports.")
    run_cmd.add_argument("--input-dir", type=Path, default=Path("data/batches"))
    run_cmd.add_argument("--db", type=Path, default=Path("artifacts/lakehouse.db"))
    run_cmd.add_argument("--report-dir", type=Path, default=Path("artifacts"))
    run_cmd.add_argument(
        "--fail-on-warn",
        action="store_true",
        help="Exit non-zero if any quality gate emits WARN.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.command == "run":
        report = run_pipeline(args.input_dir, args.db, args.report_dir)
        print(json.dumps({"run_id": report["run_id"], "overall_status": report["overall_status"], "counts": report["counts"], "artifacts": report["artifacts"]}, indent=2))
        if report["overall_status"] == "FAIL":
            return 1
        if args.fail_on_warn and report["overall_status"] == "WARN":
            return 2
        return 0
    return 1


if __name__ == "__main__":
    sys.exit(main())
