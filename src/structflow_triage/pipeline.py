"""Async resilient triage pipeline with idempotency, rate limiting, retries, schema repair, and DLQ."""

from __future__ import annotations

import asyncio
import random
import statistics
import time
from collections.abc import Sequence

from structflow_triage.config import Settings
from structflow_triage.providers import (
    ExtractionProvider,
    PermanentProviderError,
    TransientProviderError,
)
from structflow_triage.rate_limit import AsyncTokenBucket, compute_backoff
from structflow_triage.repair import validate_or_build_repair_prompt
from structflow_triage.schemas import (
    BatchSummary,
    FailureStage,
    ProcessedRecord,
    RawIncident,
    TriageRecord,
)
from structflow_triage.storage import TriageStore


def build_extraction_prompt(incident: RawIncident) -> str:
    """Format an incoming RawIncident into an extraction prompt."""
    return (
        f"Incident ID: {incident.incident_id}\n"
        f"Source: {incident.source}\n"
        f"Title: {incident.title}\n"
        f"Body: {incident.body}"
    )


def _percentile(values: Sequence[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    if len(ordered) == 1:
        return ordered[0]
    k = (len(ordered) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(ordered) - 1)
    frac = k - lo
    return ordered[lo] + (ordered[hi] - ordered[lo]) * frac


class TriagePipeline:
    """Executes concurrent structured extraction with bounded retries, repair loops, and DLQ."""

    def __init__(
        self,
        store: TriageStore,
        provider: ExtractionProvider,
        settings: Settings | None = None,
        *,
        rng_seed: int = 17,
    ) -> None:
        self.store = store
        self.provider = provider
        self.settings = settings or Settings()
        self._semaphore = asyncio.Semaphore(self.settings.max_concurrency)
        self._bucket = AsyncTokenBucket(rate_per_sec=self.settings.rate_limit_rps)
        self._rng = random.Random(rng_seed)
        self._schema = TriageRecord.model_json_schema()

    async def process_one(self, incident: RawIncident, *, force: bool = False) -> ProcessedRecord:
        """Process a single incident with idempotency, rate-limiting, retry, and schema repair."""
        content_hash = incident.content_hash()
        t0 = time.perf_counter()

        if not force:
            existing = self.store.get_record_by_hash(content_hash)
            if existing is not None:
                return ProcessedRecord(
                    incident_id=incident.incident_id,
                    content_hash=content_hash,
                    status="skipped_duplicate",
                    record=existing["record"],  # type: ignore[arg-type]
                    needs_review=bool(existing["needs_review"]),
                    latency_ms=round((time.perf_counter() - t0) * 1000.0, 2),
                    provider=str(existing["provider"]),
                )

        base_prompt = build_extraction_prompt(incident)
        current_prompt = base_prompt
        retry_attempts = 0
        repair_attempts = 0
        total_attempts = 0
        last_error = "unknown failure"
        last_stage: FailureStage = "provider_error"
        last_raw: str | None = None

        async with self._semaphore:
            while True:
                await self._bucket.acquire(1.0)
                attempt_index = total_attempts
                total_attempts += 1

                try:
                    response = await self.provider.extract(
                        current_prompt,
                        self._schema,
                        attempt=attempt_index,
                    )
                except TransientProviderError as exc:
                    last_stage = "provider_error"
                    last_error = str(exc)
                    if retry_attempts >= self.settings.max_retries:
                        break
                    delay = compute_backoff(
                        retry_attempts,
                        base_s=self.settings.base_backoff_s,
                        max_s=self.settings.max_backoff_s,
                        rng=self._rng,
                    )
                    retry_attempts += 1
                    if delay > 0.0:
                        await asyncio.sleep(delay)
                    continue
                except PermanentProviderError as exc:
                    last_stage = "provider_error"
                    last_error = str(exc)
                    break

                last_raw = response.raw_text
                validated, fail_stage, error_summary, repair_prompt = (
                    validate_or_build_repair_prompt(
                        response.raw_text,
                        TriageRecord,
                    )
                )
                if validated is not None:
                    latency_ms = (time.perf_counter() - t0) * 1000.0
                    needs_review = validated.confidence < self.settings.confidence_threshold
                    self.store.save_record(
                        incident_id=incident.incident_id,
                        content_hash=content_hash,
                        record=validated,
                        needs_review=needs_review,
                        repair_attempts=repair_attempts,
                        retry_attempts=retry_attempts,
                        latency_ms=latency_ms,
                        provider=self.provider.provider_name,
                    )
                    return ProcessedRecord(
                        incident_id=incident.incident_id,
                        content_hash=content_hash,
                        status="succeeded",
                        record=validated,
                        needs_review=needs_review,
                        repair_attempts=repair_attempts,
                        retry_attempts=retry_attempts,
                        latency_ms=round(latency_ms, 2),
                        provider=self.provider.provider_name,
                    )

                last_stage = fail_stage or "schema_validation"  # type: ignore[assignment]
                last_error = error_summary or "Validation failed"
                if repair_attempts >= self.settings.max_repair_attempts:
                    break
                repair_attempts += 1
                current_prompt = f"{base_prompt}\n\n{repair_prompt}"

        latency_ms = (time.perf_counter() - t0) * 1000.0
        self.store.enqueue_dlq(
            incident=incident,
            content_hash=content_hash,
            failure_stage=last_stage,
            last_error=last_error,
            raw_model_output=last_raw,
            attempts=total_attempts,
        )
        return ProcessedRecord(
            incident_id=incident.incident_id,
            content_hash=content_hash,
            status="dead_lettered",
            repair_attempts=repair_attempts,
            retry_attempts=retry_attempts,
            latency_ms=round(latency_ms, 2),
            provider=self.provider.provider_name,
            failure_stage=last_stage,
            error=last_error,
        )

    async def process_batch(
        self,
        incidents: Sequence[RawIncident],
        *,
        run_label: str = "batch",
        force: bool = False,
    ) -> tuple[list[ProcessedRecord], BatchSummary]:
        """Process a batch of incidents concurrently while deduplicating in-batch repeats safely."""
        t0 = time.perf_counter()
        # Deduplicate exact content hashes before fan-out so concurrent tasks do not race on first write.
        first_seen: dict[str, ProcessedRecord] = {}
        unique_incidents: list[RawIncident] = []
        seen_hashes: set[str] = set()
        duplicate_items: list[RawIncident] = []

        for inc in incidents:
            h = inc.content_hash()
            if not force and h in seen_hashes:
                duplicate_items.append(inc)
            else:
                seen_hashes.add(h)
                unique_incidents.append(inc)

        unique_results = await asyncio.gather(
            *(self.process_one(inc, force=force) for inc in unique_incidents)
        )
        for res in unique_results:
            first_seen[res.content_hash] = res

        results: list[ProcessedRecord] = []
        unique_iter = iter(unique_results)
        dup_hashes_remaining = {inc.incident_id: inc.content_hash() for inc in duplicate_items}
        emitted_hashes: set[str] = set()

        for inc in incidents:
            h = inc.content_hash()
            if not force and h in emitted_hashes and inc.incident_id in dup_hashes_remaining:
                orig = first_seen.get(h)
                results.append(
                    ProcessedRecord(
                        incident_id=inc.incident_id,
                        content_hash=h,
                        status="skipped_duplicate",
                        record=orig.record if orig else None,
                        needs_review=orig.needs_review if orig else False,
                        latency_ms=0.0,
                        provider=orig.provider if orig else self.provider.provider_name,
                    )
                )
            else:
                emitted_hashes.add(h)
                results.append(next(unique_iter))

        duration_ms = (time.perf_counter() - t0) * 1000.0
        latencies = [r.latency_ms for r in results if r.status != "skipped_duplicate"]
        succeeded = sum(1 for r in results if r.status == "succeeded")
        skipped = sum(1 for r in results if r.status == "skipped_duplicate")
        dead_lettered = sum(1 for r in results if r.status == "dead_lettered")
        repaired = sum(1 for r in results if r.status == "succeeded" and r.repair_attempts > 0)
        needs_review = sum(1 for r in results if r.status == "succeeded" and r.needs_review)
        retries_total = sum(r.retry_attempts for r in results)

        summary = BatchSummary(
            run_label=run_label,
            total_input=len(incidents),
            succeeded=succeeded,
            skipped_duplicate=skipped,
            repaired=repaired,
            needs_review=needs_review,
            dead_lettered=dead_lettered,
            retries_total=retries_total,
            duration_ms=round(duration_ms, 2),
            p50_ms=round(statistics.median(latencies) if latencies else 0.0, 2),
            p95_ms=round(_percentile(latencies, 95), 2),
            items_per_sec=round((len(incidents) / max(duration_ms / 1000.0, 1e-6)), 2),
        )
        self.store.record_run(summary)
        return results, summary

    async def replay_dlq(self, limit: int = 100) -> dict[str, int]:
        """Replay pending dead-letter queue entries through the pipeline."""
        items = self.store.list_dlq(pending_only=True, limit=limit)
        replayed_ok = 0
        still_failed = 0
        for item in items:
            incident = RawIncident.model_validate(item.raw_payload)
            result = await self.process_one(incident, force=True)
            if result.status == "succeeded":
                self.store.mark_dlq_replayed(item.id)
                replayed_ok += 1
            else:
                still_failed += 1
        return {
            "attempted": len(items),
            "replayed_succeeded": replayed_ok,
            "still_failed": still_failed,
        }
