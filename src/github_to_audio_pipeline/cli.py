"""CLI entry point for GitHub-to-Audio Pipeline."""

import argparse
import json
import sys
from pathlib import Path

from .core import run_pipeline, PipelineRunResult


def main():
    parser = argparse.ArgumentParser(
        prog="content-pipeline",
        description="5-stage content pipeline with typed intermediates",
    )
    sub = parser.add_subparsers(dest="command")

    run = sub.add_parser("run", help="Run pipeline on a source")
    run.add_argument("source", help="Source URL or local path")
    run.add_argument("--output", default="output", help="Output directory")
    run.add_argument("--format", default="script", help="Output format")
    run.add_argument("--no-breaker", action="store_true", help="Disable circuit breaker")

    info = sub.add_parser("info", help="Show pipeline stage information")

    args = parser.parse_args()

    if args.command == "run":
        print(f"Running pipeline on: {args.source}")
        result = run_pipeline(
            source=args.source,
            output_dir=Path(args.output),
            output_format=args.format,
            use_circuit_breaker=not args.no_breaker,
        )
        print(f"\nPipeline {'completed' if result.stages_completed == result.stages_total else 'partially completed'}:")
        print(f"  Stages: {result.stages_completed}/{result.stages_total}")
        print(f"  Duration: {result.duration_seconds:.3f}s")
        if result.final_output:
            print(f"  Output: {result.final_output}")
        if result.errors:
            print(f"  Errors: {result.errors}")
        print(f"  Timings: {json.dumps(result.stage_timings, indent=4)}")

    elif args.command == "info":
        print("Pipeline stages:")
        print("  1. Extraction  — Pull raw material from source (repo, URL)")
        print("  2. Enrichment  — AI analysis (architecture, patterns, decisions)")
        print("  3. Generation  — Transform to target format (script, markdown, HTML)")
        print("  4. Rendering   — Convert to final medium (audio, PDF, email)")
        print("  5. Distribution — Deliver artifact (CDN, RSS, webhook)")
        print("\nEach stage reads/writes typed JSON intermediates for retry and caching.")
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
