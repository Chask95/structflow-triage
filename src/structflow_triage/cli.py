"""Click CLI for batch triage, DLQ replay, telemetry inspection, benchmarking, and serving."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import click
import uvicorn

from structflow_triage.api import create_app
from structflow_triage.config import Settings
from structflow_triage.pipeline import TriagePipeline
from structflow_triage.providers import FaultInjectingProvider, HeuristicProvider, build_provider
from structflow_triage.schemas import BatchSummary, RawIncident
from structflow_triage.storage import TriageStore


def load_incidents(path: str | Path) -> list[RawIncident]:
    """Load RawIncident rows from a JSONL file."""
    items: list[RawIncident] = []
    for line in Path(path).read_text(encoding="utf-8").splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        items.append(RawIncident.model_validate(json.loads(stripped)))
    return items


def format_benchmark_markdown(summaries: list[BatchSummary]) -> str:
    """Format one or more BatchSummary rows as a Markdown table."""
    lines = [
        "| Run | Input | Succeeded | Dupes Skipped | Repaired | Needs Review | DLQ | Retries | p50 (ms) | p95 (ms) | Items/s |",
        "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    ]
    for s in summaries:
        lines.append(
            f"| `{s.run_label}` | {s.total_input} | {s.succeeded} | {s.skipped_duplicate} | "
            f"{s.repaired} | {s.needs_review} | {s.dead_lettered} | {s.retries_total} | "
            f"{s.p50_ms:.2f} | {s.p95_ms:.2f} | {s.items_per_sec:.1f} |"
        )
    return "\n".join(lines)


@click.group()
def main() -> None:
    """Resilient async structured-extraction and incident triage CLI."""


@main.command()
@click.argument("input_jsonl", type=click.Path(exists=True, dir_okay=False))
@click.option("--db", default=None, help="Path to SQLite WAL database.")
@click.option("--force", is_flag=True, help="Bypass SHA-256 idempotency checks.")
def run(input_jsonl: str, db: str | None, force: bool) -> None:
    """Process incidents from INPUT_JSONL and persist validated records and DLQ rows."""
    cfg = Settings(db_path=db) if db else Settings()
    incidents = load_incidents(input_jsonl)
    store = TriageStore(cfg.db_path)
    try:
        pipeline = TriagePipeline(store, build_provider(cfg), cfg)
        _, summary = asyncio.run(
            pipeline.process_batch(incidents, run_label="cli-run", force=force)
        )
        click.echo(summary.model_dump_json(indent=2))
    finally:
        store.close()


@main.command("replay-dlq")
@click.option("--db", default=None, help="Path to SQLite WAL database.")
@click.option("--limit", default=100, type=int, show_default=True)
def replay_dlq(db: str | None, limit: int) -> None:
    """Replay pending dead-letter queue entries."""
    cfg = Settings(db_path=db) if db else Settings()
    store = TriageStore(cfg.db_path)
    try:
        pipeline = TriagePipeline(store, build_provider(cfg), cfg)
        outcome = asyncio.run(pipeline.replay_dlq(limit=limit))
        click.echo(json.dumps(outcome, indent=2))
    finally:
        store.close()


@main.command()
@click.option("--db", default=None, help="Path to SQLite WAL database.")
def stats(db: str | None) -> None:
    """Show stored record counts, review backlog, DLQ depth, and recent runs."""
    cfg = Settings(db_path=db) if db else Settings()
    store = TriageStore(cfg.db_path)
    try:
        click.echo(store.telemetry().model_dump_json(indent=2))
    finally:
        store.close()


@main.command()
@click.argument("input_jsonl", type=click.Path(exists=True, dir_okay=False))
@click.option(
    "--chaos",
    is_flag=True,
    help="Also run fault-injected chaos pass (429s, bad JSON, schema errors).",
)
def benchmark(input_jsonl: str, chaos: bool) -> None:
    """Benchmark clean and optional fault-injected extraction resilience on INPUT_JSONL."""
    incidents = load_incidents(input_jsonl)
    summaries: list[BatchSummary] = []

    async def _run_passes() -> None:
        clean_cfg = Settings(max_concurrency=8, rate_limit_rps=500.0, base_backoff_s=0.01)
        clean_store = TriageStore(":memory:")
        try:
            clean_pipeline = TriagePipeline(clean_store, HeuristicProvider(), clean_cfg)
            _, clean_summary = await clean_pipeline.process_batch(incidents, run_label="clean")
            summaries.append(clean_summary)
        finally:
            clean_store.close()

        if chaos:
            chaos_cfg = Settings(
                max_concurrency=8,
                rate_limit_rps=500.0,
                max_retries=3,
                base_backoff_s=0.01,
                max_repair_attempts=2,
            )
            chaos_store = TriageStore(":memory:")
            try:
                chaos_provider = FaultInjectingProvider(
                    HeuristicProvider(),
                    seed=42,
                    rate_limit_rate=0.20,
                    malformed_json_rate=0.15,
                    schema_error_rate=0.15,
                    permanent_fail_rate=0.07,
                )
                chaos_pipeline = TriagePipeline(chaos_store, chaos_provider, chaos_cfg)
                _, chaos_summary = await chaos_pipeline.process_batch(
                    incidents, run_label="chaos_fault_injected"
                )
                summaries.append(chaos_summary)
            finally:
                chaos_store.close()

    asyncio.run(_run_passes())
    click.echo(format_benchmark_markdown(summaries))


@main.command()
@click.option("--host", default="127.0.0.1", show_default=True)
@click.option("--port", default=8000, type=int, show_default=True)
@click.option("--db", default=None, help="Path to SQLite WAL database.")
def serve(host: str, port: int, db: str | None) -> None:
    """Start the FastAPI triage service."""
    cfg = Settings(db_path=db) if db else Settings()
    uvicorn.run(create_app(cfg), host=host, port=port)
