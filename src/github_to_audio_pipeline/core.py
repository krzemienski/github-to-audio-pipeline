"""
GitHub-to-Audio Pipeline — 5-stage content pipeline with typed intermediates.

Implements Extraction -> Enrichment -> Generation -> Rendering -> Distribution
with stage isolation, circuit breakers, and JSON intermediate formats for
retry, caching, and independent stage replacement.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Generic, Optional, TypeVar

I = TypeVar("I")
O = TypeVar("O")


class StageStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    DEGRADED = "degraded"


# ---------- Intermediate types ----------

@dataclass(frozen=True)
class FileContent:
    path: str
    content: str
    language: str = ""
    line_count: int = 0


@dataclass(frozen=True)
class CommitSummary:
    sha: str
    message: str
    author: str
    date: str


@dataclass(frozen=True)
class Dependency:
    name: str
    version: str
    dev: bool = False


@dataclass(frozen=True)
class TokenMetrics:
    input_tokens: int = 0
    output_tokens: int = 0
    cost_usd: float = 0.0

    @staticmethod
    def zero() -> TokenMetrics:
        return TokenMetrics()


@dataclass(frozen=True)
class PatternAnalysis:
    name: str
    description: str
    file_paths: list[str] = field(default_factory=list)
    confidence: float = 0.0


@dataclass(frozen=True)
class SectionBreakdown:
    title: str
    word_count: int
    estimated_seconds: int = 0


@dataclass(frozen=True)
class ExtractionResult:
    """Output of the Extraction stage."""
    source_url: str
    extracted_at: str
    files: list[FileContent]
    commits: list[CommitSummary]
    readme: Optional[str]
    languages: dict[str, int]
    dependencies: list[Dependency]
    metadata: dict[str, str]

    def content_hash(self) -> str:
        h = hashlib.sha256()
        for f in sorted(self.files, key=lambda x: x.path):
            h.update(f.path.encode())
            h.update(f.content.encode())
        return h.hexdigest()[:16]

    def to_json(self) -> str:
        return json.dumps(self.__dict__, default=str, indent=2)


@dataclass(frozen=True)
class EnrichmentResult:
    """Output of the Enrichment stage."""
    source_url: str
    enriched_at: str
    extraction_hash: str
    architecture_summary: str
    key_patterns: list[PatternAnalysis]
    complexity_score: float
    notable_decisions: list[str]
    suggested_narrative_angle: str
    token_usage: TokenMetrics

    def to_json(self) -> str:
        return json.dumps(self.__dict__, default=str, indent=2)


@dataclass(frozen=True)
class GenerationResult:
    """Output of the Generation stage."""
    source_url: str
    generated_at: str
    enrichment_hash: str
    format: str
    content: str
    word_count: int
    estimated_duration_seconds: Optional[int]
    sections: list[SectionBreakdown]

    def content_hash(self) -> str:
        return hashlib.sha256(self.content.encode()).hexdigest()[:16]

    def to_json(self) -> str:
        return json.dumps(self.__dict__, default=str, indent=2)


@dataclass(frozen=True)
class RenderingResult:
    """Output of the Rendering stage."""
    source_url: str
    rendered_at: str
    generation_hash: str
    format: str
    output_path: str
    duration_seconds: float
    file_size_bytes: int

    def to_json(self) -> str:
        return json.dumps(self.__dict__, default=str, indent=2)


@dataclass(frozen=True)
class DistributionResult:
    """Output of the Distribution stage."""
    source_url: str
    distributed_at: str
    render_hash: str
    destination: str
    public_url: str
    cdn_cached: bool = False

    def to_json(self) -> str:
        return json.dumps(self.__dict__, default=str, indent=2)


# ---------- Stage interface ----------

class PipelineStage(ABC, Generic[I, O]):
    """Base class for all pipeline stages."""

    @abstractmethod
    def execute(self, input_data: I) -> O:
        """Transform input to output. Must be idempotent."""
        ...

    @abstractmethod
    def validate_input(self, input_data: I) -> list[str]:
        """Return list of validation errors. Empty means valid."""
        ...

    def can_retry(self, error: Exception) -> bool:
        """Whether this error is retryable."""
        return isinstance(error, (TimeoutError, ConnectionError, OSError))

    def estimated_cost(self, input_data: I) -> float:
        """Estimated cost in USD."""
        return 0.0


# ---------- Circuit breaker ----------

class CircuitBreaker:
    """Prevents cascade failures with automatic fallback."""

    def __init__(self, failure_threshold: int = 3, reset_timeout: float = 60.0):
        self.failure_threshold = failure_threshold
        self.reset_timeout = reset_timeout
        self.failure_count = 0
        self.last_failure_time: Optional[float] = None
        self.state = "closed"  # closed | open | half_open

    def call(self, stage: PipelineStage, input_data: Any, fallback: Optional[Any] = None) -> Any:
        """Execute a stage with circuit breaker protection."""
        if self.state == "open":
            if self.last_failure_time and (time.monotonic() - self.last_failure_time > self.reset_timeout):
                self.state = "half_open"
            elif fallback is not None:
                return fallback
            else:
                raise RuntimeError("Circuit breaker is open and no fallback provided")

        try:
            result = stage.execute(input_data)
            self._on_success()
            return result
        except Exception as e:
            if stage.can_retry(e):
                self._on_failure()
                if self.failure_count >= self.failure_threshold:
                    self.state = "open"
                    if fallback is not None:
                        return fallback
                    raise
                return self.call(stage, input_data, fallback)
            raise

    def _on_success(self) -> None:
        self.failure_count = 0
        self.state = "closed"

    def _on_failure(self) -> None:
        self.failure_count += 1
        self.last_failure_time = time.monotonic()


# ---------- Concrete stages ----------

class ExtractionStage(PipelineStage[str, ExtractionResult]):
    """Extracts raw material from a source URL (repo clone, file collection)."""

    def validate_input(self, input_data: str) -> list[str]:
        errors = []
        if not input_data:
            errors.append("Source URL is empty")
        if not input_data.startswith(("http://", "https://", "git@", "/")):
            errors.append("Source must be a URL or local path")
        return errors

    def execute(self, input_data: str) -> ExtractionResult:
        source_path = Path(input_data) if not input_data.startswith("http") else None
        files = []
        commits = []
        readme = None
        languages: dict[str, int] = {}
        dependencies: list[Dependency] = []

        if source_path and source_path.exists():
            for fp in sorted(source_path.rglob("*")):
                if fp.is_file() and not any(p.startswith(".") for p in fp.parts):
                    try:
                        content = fp.read_text(errors="replace")
                        suffix = fp.suffix.lstrip(".")
                        lines = content.count("\n") + 1
                        files.append(FileContent(
                            path=str(fp.relative_to(source_path)),
                            content=content[:5000], language=suffix, line_count=lines,
                        ))
                        languages[suffix] = languages.get(suffix, 0) + lines
                    except (UnicodeDecodeError, PermissionError):
                        continue
                if fp.name.lower() == "readme.md":
                    try:
                        readme = fp.read_text(errors="replace")[:3000]
                    except (UnicodeDecodeError, PermissionError):
                        pass

        return ExtractionResult(
            source_url=input_data,
            extracted_at=datetime.now(timezone.utc).isoformat(),
            files=files, commits=commits, readme=readme,
            languages=languages, dependencies=dependencies,
            metadata={"file_count": str(len(files))},
        )


class EnrichmentStage(PipelineStage[ExtractionResult, EnrichmentResult]):
    """Enriches extracted data with AI analysis."""

    def __init__(self, analyzer: Optional[Any] = None):
        self._analyzer = analyzer

    def validate_input(self, input_data: ExtractionResult) -> list[str]:
        errors = []
        if not input_data.files:
            errors.append("No files extracted")
        if not input_data.source_url:
            errors.append("Missing source URL")
        return errors

    def estimated_cost(self, input_data: ExtractionResult) -> float:
        total_chars = sum(len(f.content) for f in input_data.files)
        return round(total_chars / 100_000 * 0.03, 4)

    def execute(self, input_data: ExtractionResult) -> EnrichmentResult:
        if self._analyzer:
            return self._analyzer(input_data)

        lang_summary = ", ".join(f"{k}: {v} lines" for k, v in sorted(
            input_data.languages.items(), key=lambda x: x[1], reverse=True,
        )[:5])
        return EnrichmentResult(
            source_url=input_data.source_url,
            enriched_at=datetime.now(timezone.utc).isoformat(),
            extraction_hash=input_data.content_hash(),
            architecture_summary=f"Repository with {len(input_data.files)} files. Languages: {lang_summary}",
            key_patterns=[],
            complexity_score=min(len(input_data.files) / 50.0, 1.0),
            notable_decisions=[],
            suggested_narrative_angle="general overview",
            token_usage=TokenMetrics.zero(),
        )

    @staticmethod
    def degraded_fallback(input_data: ExtractionResult) -> EnrichmentResult:
        """Produce a valid but degraded enrichment when the AI is unavailable."""
        return EnrichmentResult(
            source_url=input_data.source_url,
            enriched_at=datetime.now(timezone.utc).isoformat(),
            extraction_hash=input_data.content_hash(),
            architecture_summary="[Enrichment unavailable — using extraction summary]",
            key_patterns=[], complexity_score=0.0, notable_decisions=[],
            suggested_narrative_angle="general overview",
            token_usage=TokenMetrics.zero(),
        )


class GenerationStage(PipelineStage[EnrichmentResult, GenerationResult]):
    """Generates target-format content from enriched data."""

    def __init__(self, output_format: str = "script"):
        self.output_format = output_format

    def validate_input(self, input_data: EnrichmentResult) -> list[str]:
        errors = []
        if not input_data.architecture_summary:
            errors.append("Missing architecture summary")
        return errors

    def execute(self, input_data: EnrichmentResult) -> GenerationResult:
        content = f"# {input_data.source_url}\n\n{input_data.architecture_summary}\n"
        if input_data.notable_decisions:
            content += "\n## Key Decisions\n"
            for d in input_data.notable_decisions:
                content += f"- {d}\n"
        if input_data.key_patterns:
            content += "\n## Patterns\n"
            for p in input_data.key_patterns:
                content += f"- **{p.name}**: {p.description}\n"

        words = len(content.split())
        est_seconds = int(words / 2.5)
        return GenerationResult(
            source_url=input_data.source_url,
            generated_at=datetime.now(timezone.utc).isoformat(),
            enrichment_hash=input_data.extraction_hash,
            format=self.output_format,
            content=content, word_count=words,
            estimated_duration_seconds=est_seconds,
            sections=[SectionBreakdown(title="Main", word_count=words, estimated_seconds=est_seconds)],
        )


class RenderingStage(PipelineStage[GenerationResult, RenderingResult]):
    """Renders generated content into final medium (audio, PDF, etc)."""

    def __init__(self, output_dir: Path = Path("output")):
        self.output_dir = output_dir

    def validate_input(self, input_data: GenerationResult) -> list[str]:
        errors = []
        if not input_data.content:
            errors.append("Empty content")
        return errors

    def execute(self, input_data: GenerationResult) -> RenderingResult:
        self.output_dir.mkdir(parents=True, exist_ok=True)
        output_file = self.output_dir / f"{input_data.content_hash()}.{input_data.format}"
        output_file.write_text(input_data.content)
        return RenderingResult(
            source_url=input_data.source_url,
            rendered_at=datetime.now(timezone.utc).isoformat(),
            generation_hash=input_data.content_hash(),
            format=input_data.format,
            output_path=str(output_file),
            duration_seconds=0.1,
            file_size_bytes=output_file.stat().st_size,
        )


class DistributionStage(PipelineStage[RenderingResult, DistributionResult]):
    """Distributes rendered artifacts to their destination."""

    def validate_input(self, input_data: RenderingResult) -> list[str]:
        errors = []
        if not input_data.output_path:
            errors.append("No output path")
        return errors

    def execute(self, input_data: RenderingResult) -> DistributionResult:
        return DistributionResult(
            source_url=input_data.source_url,
            distributed_at=datetime.now(timezone.utc).isoformat(),
            render_hash=input_data.generation_hash,
            destination="local",
            public_url=f"file://{input_data.output_path}",
        )


# ---------- Pipeline runner ----------

@dataclass
class PipelineRunResult:
    """Complete result of a pipeline run."""
    source_url: str
    stages_completed: int
    stages_total: int
    final_output: Optional[str] = None
    duration_seconds: float = 0.0
    stage_timings: dict[str, float] = field(default_factory=dict)
    errors: list[str] = field(default_factory=list)


def run_pipeline(
    source: str,
    output_dir: Path = Path("output"),
    enrichment_analyzer: Optional[Any] = None,
    output_format: str = "script",
    use_circuit_breaker: bool = True,
) -> PipelineRunResult:
    """Run the full 5-stage pipeline."""
    start = time.monotonic()
    result = PipelineRunResult(source_url=source, stages_total=5)
    timings: dict[str, float] = {}

    stages = [
        ("extraction", ExtractionStage()),
        ("enrichment", EnrichmentStage(analyzer=enrichment_analyzer)),
        ("generation", GenerationStage(output_format=output_format)),
        ("rendering", RenderingStage(output_dir=output_dir)),
        ("distribution", DistributionStage()),
    ]

    breaker = CircuitBreaker() if use_circuit_breaker else None
    current_data: Any = source

    for stage_name, stage in stages:
        stage_start = time.monotonic()
        errors = stage.validate_input(current_data)
        if errors:
            result.errors.extend(errors)
            print(f"  [{stage_name}] Validation failed: {errors}")
            break

        try:
            if breaker and stage_name == "enrichment":
                fallback = EnrichmentStage.degraded_fallback(current_data) if isinstance(current_data, ExtractionResult) else None
                current_data = breaker.call(stage, current_data, fallback=fallback)
            else:
                current_data = stage.execute(current_data)
            result.stages_completed += 1
            timings[stage_name] = round(time.monotonic() - stage_start, 3)
            print(f"  [{stage_name}] completed in {timings[stage_name]:.3f}s")
        except Exception as e:
            result.errors.append(f"{stage_name}: {e}")
            timings[stage_name] = round(time.monotonic() - stage_start, 3)
            print(f"  [{stage_name}] FAILED: {e}")
            break

    result.duration_seconds = round(time.monotonic() - start, 3)
    result.stage_timings = timings
    if isinstance(current_data, DistributionResult):
        result.final_output = current_data.public_url
    return result


async def batch_run(
    sources: list[str],
    output_dir: Path = Path("output"),
    max_concurrency: int = 5,
) -> list[PipelineRunResult]:
    """Run pipelines for multiple sources with bounded concurrency."""
    semaphore = asyncio.Semaphore(max_concurrency)

    async def bounded(source: str) -> PipelineRunResult:
        async with semaphore:
            return await asyncio.to_thread(run_pipeline, source, output_dir)

    return list(await asyncio.gather(*[bounded(s) for s in sources]))
