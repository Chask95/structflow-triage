# structflow-triage

Resilient async structured-extraction and incident triage pipeline built with Python 3.12, Pydantic v2, FastAPI, and SQLite (WAL mode). Turns messy incident reports and log snippets into strictly validated JSON records with bounded retries, targeted schema-repair loops, SHA-256 idempotency, confidence-based human review routing, and dead-letter queue (DLQ) replay.

Runs **offline with zero API keys** via `HeuristicProvider`, and supports **Gemini** (`gemini-helium` via the Interactions API with structured `response_format`) or any **OpenAI-compatible** endpoint (OpenAI, Ollama, vLLM).

## Architecture

```mermaid
flowchart LR
    In["RawIncident<br/>(JSONL / HTTP)"] --> Hash["SHA-256 Idempotency<br/>Check"]
    Hash -->|Duplicate| Skip["skipped_duplicate"]
    Hash -->|New| Gate["Semaphore +<br/>AsyncTokenBucket"]
    Gate --> Prov["ExtractionProvider<br/>(heuristic / Gemini / OpenAI-compat)"]
    Prov -->|"429 / 5xx / timeout"| Backoff["Full-Jitter Backoff<br/>(max_retries)"]
    Backoff --> Gate
    Prov -->|"Raw JSON"| Val["Pydantic v2 Validation<br/>+ Business Rules"]
    Val -->|"Parse / Schema Error"| Repair["Targeted Repair Prompt<br/>(max_repair_attempts)"]
    Repair --> Gate
    Val -->|"Valid"| Route{"confidence < 0.70?"}
    Route -->|Yes| Rev["triage_records<br/>(needs_review=1)"]
    Route -->|No| Ok["triage_records<br/>(needs_review=0)"]
    Backoff -->|"Exhausted"| DLQ[("dead_letter_queue")]
    Repair -->|"Exhausted"| DLQ
    Prov -->|"4xx Permanent"| DLQ
    DLQ -->|"replay-dlq"| Gate
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for concurrency guarantees, schema rules, and WAL table layouts.

## Key Capabilities

- **Strict Pydantic v2 contract**: `TriageRecord` enforces typed enums (`Severity`, `Category`), string bounds, `confidence` in `[0.0, 1.0]`, non-blank `component`, and cross-field rules (e.g., `P0` incidents must set `escalate=true`).
- **Targeted schema-repair loop**: Strips Markdown code fences and surrounding prose, then feeds exact Pydantic `ValidationError` field paths back into the model for up to `max_repair_attempts`.
- **Two-layer flow control**: Bounded `asyncio.Semaphore` concurrency plus monotonic `AsyncTokenBucket` rate limiting and full-jitter exponential backoff on transient errors (`429`, `500`, `502`, `503`, `504`, timeouts). Permanent `4xx` errors go straight to the DLQ without wasting retries.
- **Idempotency & duplicate suppression**: Normalized SHA-256 content hashes collapse duplicates both within concurrent batches and across repeated runs.
- **Dead-letter queue & replay**: Terminal failures record `failure_stage`, raw payload, last error, and truncated model output for inspection and `structflow replay-dlq`.
- **Deterministic chaos harness**: `FaultInjectingProvider` injects seeded HTTP 429s, truncated JSON fences, out-of-bounds schema violations, and permanent 400s to test recovery paths without hitting live APIs.

## Quickstart

### Local (Zero API Keys)

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Process the bundled 30-incident sample batch
structflow run examples/sample_incidents.jsonl --db data/triage.db

# Inspect aggregate telemetry, review backlog, and DLQ depth
structflow stats --db data/triage.db

# Run clean vs. fault-injected chaos benchmark
structflow benchmark examples/sample_incidents.jsonl --chaos
```

### With Gemini or OpenAI-Compatible Backends

Copy `.env.example` to `.env`, configure `PROVIDER`, and supply your key:

```bash
pip install -e ".[gemini]"
export PROVIDER=gemini
export GEMINI_API_KEY=your-api-key-here
export GEMINI_MODEL=gemini-helium
```

For OpenAI, Ollama, or vLLM, set `PROVIDER=openai-compat`, `OPENAI_BASE_URL`, and `OPENAI_MODEL`.

### Docker

```bash
docker compose up --build
# Service listens on http://localhost:8000
```

Or run the chaos benchmark directly inside the container:

```bash
docker build -t structflow-triage .
docker run --rm structflow-triage \
  structflow benchmark examples/sample_incidents.jsonl --chaos
```

## HTTP API

| Method | Path | Description |
| --- | --- | --- |
| `GET` | `/health` | Liveness check and active provider name |
| `POST` | `/triage` | Extract and validate a single `RawIncident` |
| `POST` | `/triage/batch` | Process a batch concurrently with dedup and return `BatchSummary` |
| `GET` | `/records` | List stored records (supports `?needs_review=true&limit=50`) |
| `GET` | `/dlq` | Inspect pending or replayed dead-letter queue entries |
| `POST` | `/dlq/replay` | Replay pending DLQ items through the pipeline |
| `GET` | `/stats` | Counts by severity, category, review backlog, DLQ, and recent runs |

## Measured Chaos Benchmark

Executed on `examples/sample_incidents.jsonl` (30 incident reports containing 2 exact duplicates and 3 low-signal reports) with `HeuristicProvider` and `FaultInjectingProvider(seed=42, rate_limit_rate=0.20, malformed_json_rate=0.15, schema_error_rate=0.15, permanent_fail_rate=0.07)`:

```text
| Run | Input | Succeeded | Dupes Skipped | Repaired | Needs Review | DLQ | Retries | p50 (ms) | p95 (ms) | Items/s |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `clean` | 30 | 28 | 2 | 0 | 5 | 0 | 0 | 0.06 | 0.11 | 7737.2 |
| `chaos_fault_injected` | 30 | 24 | 2 | 6 | 4 | 4 | 8 | 0.11 | 8.90 | 2370.5 |
```

Sample persisted record (`INC-1001`):

```json
{
  "incident_id": "INC-1001",
  "content_hash": "97cc50cfb56cfda0e52d8d0304dcfdea6f016d3b255428bedc1c852380303855",
  "record": {
    "severity": "P1",
    "category": "latency",
    "component": "postgres-primary",
    "summary": "PostgreSQL connection pool exhausted on primary",
    "root_cause_hypothesis": "Likely latency issue affecting postgres-primary.",
    "error_signatures": [
      "HTTP_503",
      "PoolTimeoutError"
    ],
    "recommended_action": "Profile upstream calls, verify pool saturation, and inspect p99 trace spans.",
    "confidence": 0.95,
    "escalate": false
  },
  "needs_review": false,
  "repair_attempts": 0,
  "retry_attempts": 0,
  "latency_ms": 0.36,
  "provider": "heuristic",
  "created_at": "2026-12-26T22:16:35+00:00"
}
```

## Development

```bash
ruff check .
ruff format --check .
pytest -v
```

## Limitations & Tradeoffs

- **Offline throughput vs. live LLM latency**: Benchmark numbers measure pipeline overhead (hashing, rate limiting, validation, SQLite writes, backoff/repair control flow) using `HeuristicProvider`; live model calls will be dominated by network and token generation latency (typically 300–3000 ms/item).
- **Single-process rate limiting**: `AsyncTokenBucket` coordinates coroutines inside one process. Horizontal replicas sharing a single API quota should move rate limiting to Redis (e.g., an atomic Lua token bucket).
- **Exact-hash deduplication only**: SHA-256 catches identical normalized reports and retries, not semantically similar rewrites from different alerting channels.
- **SQLite WAL single-writer model**: Excellent for single-node services and CLI workloads; high-volume multi-writer clusters should swap `TriageStore` for PostgreSQL.

## License

MIT — see [LICENSE](LICENSE).
