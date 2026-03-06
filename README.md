# GitHub to Audio Pipeline

> Stage isolation, intermediate formats, and circuit breakers turn fragile AI chains into production content systems.

A 5-stage content transformation pipeline that converts GitHub repositories into audio narratives. Each stage -- Extraction, Enrichment, Generation, Rendering, Distribution -- communicates through typed JSON intermediate formats, enabling independent retry, caching, and stage replacement. Circuit breakers prevent cascade failures. Intra-stage parallelism and inter-stage pipelining cut per-repo latency from 94s to 31s in batch processing.

## Architecture

```mermaid
graph LR
    E[Extraction<br/>Clone + Analyze] -->|extraction.json| EN[Enrichment<br/>Claude Analysis]
    EN -->|enrichment.json| G[Generation<br/>Script Writing]
    G -->|generation.json| R[Rendering<br/>TTS Synthesis]
    R -->|rendering.json| D[Distribution<br/>CDN Upload]

    CB1[Circuit Breaker] -.-> EN
    CB2[Circuit Breaker] -.-> R
```

## Quick Start

```bash
pip install -e .
content-pipeline run https://github.com/user/repo --output ./output
content-pipeline batch repos.txt --concurrency 5
```

## Usage

```python
from github_to_audio_pipeline.core import (
    Pipeline, ExtractionStage, EnrichmentStage,
    GenerationStage, RenderingStage, DistributionStage,
    CircuitBreaker,
)

# Build the pipeline with circuit breakers on external calls
pipeline = Pipeline(stages=[
    ExtractionStage(),
    CircuitBreaker(EnrichmentStage(), failure_threshold=3, reset_timeout=60),
    GenerationStage(),
    CircuitBreaker(RenderingStage(), failure_threshold=3, reset_timeout=60),
    DistributionStage(cdn_bucket="my-audio-bucket"),
])

# Process a single repo
result = pipeline.run("https://github.com/user/repo")
print(f"Audio: {result.audio_url}")
print(f"Duration: {result.duration_seconds}s")

# Batch process with caching (skip enrichment if extraction unchanged)
results = await pipeline.batch_run(
    urls=repo_list,
    max_concurrency=5,
    cache_dir="./cache",
)
```

Implement a custom stage:

```python
from github_to_audio_pipeline.core import PipelineStage

class CustomEnrichment(PipelineStage):
    def execute(self, input_data):
        # Your enrichment logic here
        ...

    def validate_input(self, input_data):
        errors = []
        if not input_data.files:
            errors.append("No files extracted")
        return errors

    def can_retry(self, error):
        return isinstance(error, (TimeoutError, ConnectionError))

    def estimated_cost(self, input_data):
        return len(input_data.files) * 0.001  # ~$0.001 per file
```

## Stage Timing (Production)

| Stage | Median Latency | P95 Latency | Failure Rate | Cost/Run |
|-------|---------------|-------------|--------------|----------|
| Extraction | 8.2s | 14.1s | 0.3% | ~$0.00 |
| Enrichment | 22.4s | 38.7s | 2.8% | ~$0.05 |
| Generation | 12.1s | 19.3s | 1.1% | ~$0.02 |
| Rendering | 31.6s | 52.4s | 1.9% | ~$0.04 |
| Distribution | 4.8s | 9.2s | 0.4% | ~$0.01 |
| **Total** | **79.1s** | **133.7s** | -- | **~$0.12** |

## From the Blog

This is the companion repo for [Agentic Development #19: The Five-Stage Pattern](https://agenticdevelopment.com/posts/post-19-content-pipeline-architecture).

## License

MIT
