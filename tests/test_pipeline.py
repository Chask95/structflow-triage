"""Async pipeline resilience tests: idempotency, retry, schema repair, chaos, DLQ replay, and providers."""

import json
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from structflow_triage.cli import load_incidents
from structflow_triage.config import Settings
from structflow_triage.pipeline import TriagePipeline
from structflow_triage.providers import (
    FaultInjectingProvider,
    GeminiProvider,
    HeuristicProvider,
    OpenAICompatProvider,
    PermanentProviderError,
    ProviderResponse,
    TransientProviderError,
)
from structflow_triage.schemas import RawIncident
from structflow_triage.storage import TriageStore


class _SequenceProvider:
    def __init__(self, steps: list[ProviderResponse | Exception]) -> None:
        self.provider_name = "sequence"
        self._steps = list(steps)
        self.calls = 0

    async def extract(
        self, prompt: str, schema: dict[str, object], attempt: int = 0
    ) -> ProviderResponse:
        del prompt, schema, attempt
        item = self._steps[self.calls]
        self.calls += 1
        if isinstance(item, Exception):
            raise item
        return item


async def test_pipeline_recovers_from_transient_and_schema_errors() -> None:
    good = json.dumps(
        {
            "severity": "P0",
            "category": "crash",
            "component": "checkout-api",
            "summary": "Checkout API crashed during payment processing.",
            "root_cause_hypothesis": "Database pool exhausted under surge.",
            "error_signatures": ["HTTP_503"],
            "recommended_action": "Scale pool and roll back canary.",
            "confidence": 0.91,
            "escalate": True,
        }
    )
    provider = _SequenceProvider(
        [
            TransientProviderError("HTTP 429"),
            ProviderResponse(raw_text="```json\n{bad json", model="seq"),
            ProviderResponse(
                raw_text=good.replace('"escalate": true', '"escalate": false'), model="seq"
            ),
            ProviderResponse(raw_text=good, model="seq"),
        ]
    )
    store = TriageStore(":memory:")
    cfg = Settings(max_retries=2, base_backoff_s=0.0, max_repair_attempts=2, rate_limit_rps=500.0)
    pipeline = TriagePipeline(store, provider, cfg)

    inc = RawIncident(
        incident_id="INC-42", title="Checkout crash", body="HTTP 503 outage for all users."
    )
    result = await pipeline.process_one(inc)
    store.close()

    assert result.status == "succeeded"
    assert result.retry_attempts == 1
    assert result.repair_attempts == 2
    assert provider.calls == 4


async def test_pipeline_deduplicates_and_routes_low_confidence_to_review() -> None:
    store = TriageStore(":memory:")
    cfg = Settings(rate_limit_rps=500.0, confidence_threshold=0.70)
    pipeline = TriagePipeline(store, HeuristicProvider(), cfg)

    incidents = load_incidents(Path("examples/sample_incidents.jsonl"))
    _, summary = await pipeline.process_batch(incidents, run_label="clean")
    _, second_summary = await pipeline.process_batch(incidents, run_label="repeat")
    store.close()

    assert summary.total_input == 30
    assert summary.skipped_duplicate == 2
    assert summary.succeeded == 28
    assert summary.needs_review >= 3
    assert second_summary.skipped_duplicate == 30


async def test_pipeline_chaos_dlq_capture_and_replay() -> None:
    store = TriageStore(":memory:")
    cfg = Settings(max_retries=2, base_backoff_s=0.0, max_repair_attempts=2, rate_limit_rps=500.0)
    chaos = FaultInjectingProvider(
        HeuristicProvider(),
        seed=42,
        rate_limit_rate=0.25,
        malformed_json_rate=0.20,
        schema_error_rate=0.20,
        permanent_fail_rate=0.10,
    )
    incidents = load_incidents(Path("examples/sample_incidents.jsonl"))
    pipeline = TriagePipeline(store, chaos, cfg)
    _, summary = await pipeline.process_batch(incidents, run_label="chaos")

    assert summary.repaired > 0
    assert summary.retries_total > 0
    assert summary.dead_lettered > 0

    # Replay DLQ using healthy provider and confirm pending items drain cleanly.
    healthy_pipeline = TriagePipeline(store, HeuristicProvider(), cfg)
    replay_out = await healthy_pipeline.replay_dlq(limit=50)
    assert replay_out["attempted"] == summary.dead_lettered
    assert replay_out["replayed_succeeded"] == summary.dead_lettered
    assert replay_out["still_failed"] == 0
    store.close()


async def test_pipeline_permanent_error_goes_straight_to_dlq() -> None:
    provider = _SequenceProvider([PermanentProviderError("HTTP 401 unauthorized")])
    store = TriageStore(":memory:")
    pipeline = TriagePipeline(
        store, provider, Settings(max_retries=3, base_backoff_s=0.0, rate_limit_rps=500.0)
    )
    inc = RawIncident(incident_id="INC-99", title="Auth failure test", body="Should not retry 401.")
    res = await pipeline.process_one(inc)
    store.close()

    assert res.status == "dead_lettered"
    assert res.retry_attempts == 0
    assert provider.calls == 1


async def test_gemini_provider_calls_interactions_api_with_schema() -> None:
    fake_genai = MagicMock()
    fake_client = MagicMock()
    fake_client.interactions.create.return_value = SimpleNamespace(
        output_text='{"ok": true}',
        usage=SimpleNamespace(input_tokens=40, output_tokens=15),
    )
    fake_genai.Client.return_value = fake_client

    provider = GeminiProvider(api_key="placeholder", model="gemini-helium")
    with patch.dict(
        "sys.modules", {"google": MagicMock(genai=fake_genai), "google.genai": fake_genai}
    ):
        resp = await provider.extract("prompt", {"type": "object"})

    assert resp.raw_text == '{"ok": true}'
    assert resp.prompt_tokens == 40
    kwargs = fake_client.interactions.create.call_args.kwargs
    assert kwargs["model"] == "gemini-helium"
    assert kwargs["store"] is False
    assert kwargs["response_format"]["mime_type"] == "application/json"


async def test_openai_compat_provider_maps_429_to_transient() -> None:
    fake_resp = MagicMock()
    fake_resp.status_code = 429
    fake_resp.text = "rate limit"

    mock_client = MagicMock()

    async def _post(*args, **kwargs):
        return fake_resp

    mock_client.post = _post
    mock_cm = MagicMock()

    async def _aenter(*args, **kwargs):
        return mock_client

    async def _aexit(*args, **kwargs):
        return None

    mock_cm.__aenter__ = _aenter
    mock_cm.__aexit__ = _aexit

    provider = OpenAICompatProvider(base_url="http://example.local/v1", model="local-llm")
    with patch("structflow_triage.providers.httpx.AsyncClient", return_value=mock_cm):
        try:
            await provider.extract("prompt", {"type": "object"})
            raise AssertionError("Expected TransientProviderError")
        except TransientProviderError:
            pass
