"""FastAPI service exposing incident triage, batch processing, DLQ replay, and stats."""

from __future__ import annotations

from fastapi import FastAPI, Query
from pydantic import BaseModel, Field

from structflow_triage.config import Settings
from structflow_triage.pipeline import TriagePipeline
from structflow_triage.providers import ExtractionProvider, build_provider
from structflow_triage.schemas import (
    BatchSummary,
    DeadLetterItem,
    ProcessedRecord,
    RawIncident,
    TelemetrySummary,
)
from structflow_triage.storage import TriageStore


class BatchTriageRequest(BaseModel):
    """Request body for `POST /triage/batch`."""

    incidents: list[RawIncident] = Field(min_length=1, max_length=100)
    run_label: str = "api-batch"
    force: bool = False


class BatchTriageResponse(BaseModel):
    """Response body for `POST /triage/batch`."""

    summary: BatchSummary
    results: list[ProcessedRecord]


def create_app(
    settings: Settings | None = None,
    store: TriageStore | None = None,
    provider: ExtractionProvider | None = None,
) -> FastAPI:
    """Create a FastAPI app with injectable storage and extraction provider."""
    cfg = settings or Settings()
    active_store = store or TriageStore(cfg.db_path)
    active_provider = provider or build_provider(cfg)
    pipeline = TriagePipeline(active_store, active_provider, cfg)

    app = FastAPI(
        title="structflow-triage",
        version="0.1.0",
        description="Resilient async structured-extraction and incident triage API.",
    )

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "provider": active_provider.provider_name}

    @app.post("/triage", response_model=ProcessedRecord)
    async def triage_one(incident: RawIncident, force: bool = False) -> ProcessedRecord:
        return await pipeline.process_one(incident, force=force)

    @app.post("/triage/batch", response_model=BatchTriageResponse)
    async def triage_batch(payload: BatchTriageRequest) -> BatchTriageResponse:
        results, summary = await pipeline.process_batch(
            payload.incidents,
            run_label=payload.run_label,
            force=payload.force,
        )
        return BatchTriageResponse(summary=summary, results=results)

    @app.get("/records")
    def list_records(
        limit: int = Query(default=50, ge=1, le=500),
        needs_review: bool | None = None,
    ) -> list[dict[str, object]]:
        return active_store.list_records(limit=limit, needs_review=needs_review)

    @app.get("/dlq", response_model=list[DeadLetterItem])
    def list_dlq(
        pending_only: bool = True,
        limit: int = Query(default=100, ge=1, le=500),
    ) -> list[DeadLetterItem]:
        return active_store.list_dlq(pending_only=pending_only, limit=limit)

    @app.post("/dlq/replay")
    async def replay_dlq(limit: int = Query(default=100, ge=1, le=500)) -> dict[str, int]:
        return await pipeline.replay_dlq(limit=limit)

    @app.get("/stats", response_model=TelemetrySummary)
    def stats() -> TelemetrySummary:
        return active_store.telemetry()

    return app
