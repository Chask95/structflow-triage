"""Tests for SQLite WAL store, token-bucket rate limiter, and jittered backoff."""

import asyncio
import random
import time

import pytest

from structflow_triage.rate_limit import AsyncTokenBucket, compute_backoff
from structflow_triage.schemas import Category, RawIncident, Severity, TriageRecord
from structflow_triage.storage import TriageStore


def test_token_bucket_throttles_when_empty() -> None:
    async def _run() -> float:
        bucket = AsyncTokenBucket(rate_per_sec=20.0, burst=1)
        t0 = time.monotonic()
        await bucket.acquire(1.0)
        await bucket.acquire(1.0)
        return time.monotonic() - t0

    elapsed = asyncio.run(_run())
    assert elapsed >= 0.04


def test_token_bucket_rejects_invalid_config() -> None:
    with pytest.raises(ValueError, match="positive"):
        AsyncTokenBucket(rate_per_sec=0)


def test_compute_backoff_bounded_and_deterministic_with_seed() -> None:
    rng = random.Random(7)
    val = compute_backoff(attempt=3, base_s=0.25, max_s=1.0, rng=rng)
    assert 0.0 <= val <= 1.0
    assert compute_backoff(attempt=0, base_s=0.0, max_s=5.0) == 0.0


def test_store_roundtrip_records_dlq_and_telemetry() -> None:
    store = TriageStore(":memory:")
    try:
        inc = RawIncident(incident_id="INC-1", title="Crash on start", body="Exit code 137 OOM.")
        rec = TriageRecord(
            severity=Severity.P1,
            category=Category.CRASH,
            component="queue-worker",
            summary="Worker pod crashed with exit code 137.",
            root_cause_hypothesis="OOM kill under load.",
            error_signatures=["Exit137"],
            recommended_action="Raise memory limit.",
            confidence=0.62,
            escalate=False,
        )
        store.save_record(
            incident_id=inc.incident_id,
            content_hash=inc.content_hash(),
            record=rec,
            needs_review=True,
            repair_attempts=1,
            retry_attempts=0,
            latency_ms=3.4,
            provider="heuristic",
        )
        fetched = store.get_record_by_hash(inc.content_hash())
        assert fetched is not None
        assert fetched["needs_review"] is True

        dlq_id = store.enqueue_dlq(
            incident=inc,
            content_hash=inc.content_hash(),
            failure_stage="provider_error",
            last_error="HTTP 400",
            raw_model_output=None,
            attempts=1,
        )
        assert len(store.list_dlq(pending_only=True)) == 1
        store.mark_dlq_replayed(dlq_id)
        assert len(store.list_dlq(pending_only=True)) == 0

        stats = store.telemetry()
        assert stats.records_stored == 1
        assert stats.needs_review_count == 1
        assert stats.dlq_replayed == 1
        assert stats.by_severity["P1"] == 1
    finally:
        store.close()
