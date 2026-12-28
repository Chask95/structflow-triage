# Architecture Overview

## Reliability Model

LLM-backed extraction fails in two distinct ways that require different recovery paths:

1. **Transient upstream failures** (HTTP `429`, `502`/`503`/`504`, timeouts): handled with bounded full-jitter exponential backoff (`compute_backoff`) gated by an `AsyncTokenBucket` and concurrency `asyncio.Semaphore`.
2. **Structural output failures** (markdown-wrapped JSON, truncated responses, invalid enum/range values, or cross-field business rule violations such as `P0` without `escalate=true`): handled by `validate_or_build_repair_prompt`, which feeds exact Pydantic v2 `ValidationError` field paths back into the model for up to `max_repair_attempts`.
3. **Terminal failures** (non-retryable `4xx` errors or exhausted retry/repair budgets): never silently dropped — persisted in `dead_letter_queue` with `failure_stage`, raw payload, last error, and truncated model output for inspection and `replay-dlq`.

## Idempotency & Concurrency

- `RawIncident.content_hash()` computes a deterministic SHA-256 hash over whitespace-normalized, lowercased `title + body`.
- In `process_batch()`, duplicate hashes are collapsed before concurrent fan-out so parallel workers never race to process or bill the same payload twice.
- Previously persisted hashes are returned directly from SQLite as `skipped_duplicate`.

## Storage Schema (SQLite WAL)

- `triage_records` keyed by `content_hash` storing validated `record_json`, `needs_review`, `repair_attempts`, `retry_attempts`, and `latency_ms`.
- `dead_letter_queue` storing terminal failures with `replayed` state for safe replay workflows.
- `run_metrics` storing immutable `BatchSummary` snapshots across runs.

## Confidence Routing

Records whose validated `confidence < confidence_threshold` (default `0.70`) are persisted with `needs_review = 1` and exposed via `GET /records?needs_review=true` so low-signal reports escalate to humans instead of auto-executing downstream workflows.
