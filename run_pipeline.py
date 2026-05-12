"""Command-line entrypoint for metadata-driven pipeline execution."""

from __future__ import annotations

import argparse
import json
from dataclasses import asdict
from pathlib import Path

from engine.orchestration.pipeline_runner import PipelineRunner


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run a metadata-driven data pipeline.",
    )
    parser.add_argument(
        "--pipeline",
        required=True,
        help="Pipeline config name or path, for example customer or sales.",
    )
    parser.add_argument(
        "--environment",
        default="dev",
        help="Environment config name or path. Defaults to dev.",
    )
    parser.add_argument(
        "--project-root",
        default=str(Path(__file__).resolve().parent),
        help="Project root containing configs and engine packages.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    result = PipelineRunner(args.project_root).run(
        pipeline=args.pipeline,
        environment=args.environment,
    )
    print(json.dumps(asdict(result), default=str, indent=2))


if __name__ == "__main__":
    main()

