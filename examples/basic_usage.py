#!/usr/bin/env python3
"""Basic usage of github-to-audio-pipeline.

Demonstrates the 5-stage content transformation pipeline:
1. Extraction — Clone repo and collect files
2. Enrichment — AI analysis of architecture and patterns
3. Generation — Produce target-format content (script, blog, etc.)
4. Rendering — Write to final medium (audio, PDF, etc.)
5. Distribution — Deliver to destination

Each stage produces typed, frozen intermediates that can be
cached, retried, and inspected independently.
"""

from pathlib import Path
from github_to_audio_pipeline.core import (
    CircuitBreaker,
    DistributionStage,
    EnrichmentStage,
    ExtractionResult,
    ExtractionStage,
    GenerationStage,
    PipelineStage,
    RenderingStage,
    run_pipeline,
)


def main() -> None:
    # --- 1. Run individual stages ---
    print("=== Stage-by-Stage Execution ===\n")

    # Extraction: use a local directory as source
    extractor = ExtractionStage()
    source = str(Path(__file__).parent.parent)  # this repo itself
    errors = extractor.validate_input(source)
    if errors:
        print(f"Validation errors: {errors}")
        return

    print("[1/5] Extracting...")
    extraction = extractor.execute(source)
    print(f"  Files: {len(extraction.files)}")
    print(f"  Languages: {extraction.languages}")
    print(f"  README: {'yes' if extraction.readme else 'no'}")
    print(f"  Content hash: {extraction.content_hash()}")

    # Enrichment: analyze the extraction
    print("\n[2/5] Enriching...")
    enricher = EnrichmentStage()
    cost = enricher.estimated_cost(extraction)
    print(f"  Estimated cost: ${cost:.4f}")
    enrichment = enricher.execute(extraction)
    print(f"  Architecture: {enrichment.architecture_summary[:80]}...")
    print(f"  Complexity: {enrichment.complexity_score:.2f}")
    print(f"  Narrative angle: {enrichment.suggested_narrative_angle}")

    # Generation: produce a script
    print("\n[3/5] Generating script...")
    generator = GenerationStage(output_format="script")
    generation = generator.execute(enrichment)
    print(f"  Word count: {generation.word_count}")
    print(f"  Est. duration: {generation.estimated_duration_seconds}s")
    print(f"  Sections: {len(generation.sections)}")
    print(f"  Content preview: {generation.content[:100]}...")

    # Rendering: write to output
    output_dir = Path("pipeline_output")
    print(f"\n[4/5] Rendering to {output_dir}/...")
    renderer = RenderingStage(output_dir=output_dir)
    rendering = renderer.execute(generation)
    print(f"  Output: {rendering.output_path}")
    print(f"  Size: {rendering.file_size_bytes} bytes")
    print(f"  Format: {rendering.format}")

    # Distribution: publish
    print("\n[5/5] Distributing...")
    distributor = DistributionStage()
    distribution = distributor.execute(rendering)
    print(f"  Destination: {distribution.destination}")
    print(f"  URL: {distribution.public_url}")

    # --- 2. Inspect intermediates as JSON ---
    print("\n=== JSON Intermediates ===\n")
    print("Extraction JSON (first 200 chars):")
    print(f"  {extraction.to_json()[:200]}...")
    print("\nEnrichment JSON (first 200 chars):")
    print(f"  {enrichment.to_json()[:200]}...")

    # --- 3. Circuit breaker demo ---
    print("\n=== Circuit Breaker ===\n")
    breaker = CircuitBreaker(failure_threshold=3, reset_timeout=10.0)
    print(f"State: {breaker.state}")
    print(f"Failure threshold: {breaker.failure_threshold}")

    # Use breaker with enrichment stage (includes degraded fallback)
    fallback = EnrichmentStage.degraded_fallback(extraction)
    result = breaker.call(enricher, extraction, fallback=fallback)
    print(f"Breaker result: {type(result).__name__}")
    print(f"State after success: {breaker.state}")

    # --- 4. Full pipeline run ---
    print("\n=== Full Pipeline Run ===\n")
    pipeline_result = run_pipeline(
        source=source,
        output_dir=output_dir,
        output_format="script",
    )
    print(f"Stages completed: {pipeline_result.stages_completed}/{pipeline_result.stages_total}")
    print(f"Duration: {pipeline_result.duration_seconds:.3f}s")
    print(f"Stage timings: {pipeline_result.stage_timings}")
    if pipeline_result.final_output:
        print(f"Final output: {pipeline_result.final_output}")
    if pipeline_result.errors:
        print(f"Errors: {pipeline_result.errors}")


if __name__ == "__main__":
    main()
