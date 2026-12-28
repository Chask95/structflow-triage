"""Edge-case unit tests for providers, schemas, storage, and pipeline exhaustion paths."""

from unittest.mock import MagicMock, patch

import httpx
import pytest

from structflow_triage.config import Settings
from structflow_triage.pipeline import TriagePipeline, _percentile
from structflow_triage.providers import (
    HeuristicProvider,
    OpenAICompatProvider,
    PermanentProviderError,
    ProviderResponse,
    TransientProviderError,
    build_provider,
)
from structflow_triage.repair import extract_json_object
from structflow_triage.schemas import RawIncident, TriageRecord
from structflow_triage.storage import TriageStore


class _AlwaysFailProvider:
    def __init__(self, exc: Exception | None = None, raw: str | None = None) -> None:
        self.provider_name = "always-fail"
        self._exc = exc
        self._raw = raw

    async def extract(
        self, prompt: str, schema: dict[str, object], attempt: int = 0
    ) -> ProviderResponse:
        del prompt, schema, attempt
        if self._exc is not None:
            raise self._exc
        return ProviderResponse(raw_text=self._raw or "", model="fail")


def test_extract_json_rejects_empty_and_non_object() -> None:
    assert extract_json_object("   ")[0] is None
    parsed, err = extract_json_object("[1, 2, 3]")
    assert parsed is None and err is not None


def test_percentile_handles_empty_and_single() -> None:
    assert _percentile([], 95) == 0.0
    assert _percentile([4.5], 95) == 4.5
    assert _percentile([1.0, 5.0], 50) == 3.0


def test_build_provider_selects_configured_backend() -> None:
    assert isinstance(build_provider(Settings(provider="heuristic")), HeuristicProvider)
    assert build_provider(Settings(provider="gemini")).provider_name.startswith("gemini:")
    assert build_provider(Settings(provider="openai-compat")).provider_name.startswith(
        "openai-compat:"
    )


async def test_pipeline_exhausts_retries_into_dlq() -> None:
    store = TriageStore(":memory:")
    pipeline = TriagePipeline(
        store,
        _AlwaysFailProvider(exc=TransientProviderError("503 unavailable")),
        Settings(max_retries=2, base_backoff_s=0.0, rate_limit_rps=500.0),
    )
    res = await pipeline.process_one(
        RawIncident(incident_id="E-1", title="Timeout spike", body="HTTP 503")
    )
    assert res.status == "dead_lettered"
    assert res.failure_stage == "provider_error"
    assert res.retry_attempts == 2
    assert store.list_dlq()[0].attempts == 3
    store.close()


async def test_pipeline_exhausts_repairs_into_dlq() -> None:
    store = TriageStore(":memory:")
    pipeline = TriagePipeline(
        store,
        _AlwaysFailProvider(raw="not valid json at all"),
        Settings(max_repair_attempts=1, rate_limit_rps=500.0),
    )
    res = await pipeline.process_one(
        RawIncident(incident_id="E-2", title="Broken output", body="Invalid body")
    )
    assert res.status == "dead_lettered"
    assert res.failure_stage == "json_parse"
    assert res.repair_attempts == 1
    assert store.list_dlq()[0].attempts == 2
    store.close()


async def test_pipeline_force_reprocesses_existing_hash() -> None:
    store = TriageStore(":memory:")
    pipeline = TriagePipeline(store, HeuristicProvider(), Settings(rate_limit_rps=500.0))
    inc = RawIncident(
        incident_id="E-3", title="Redis cache eviction", body="High eviction rate on Redis."
    )
    first = await pipeline.process_one(inc)
    dup = await pipeline.process_one(inc)
    forced = await pipeline.process_one(inc, force=True)
    store.close()
    assert first.status == "succeeded"
    assert dup.status == "skipped_duplicate"
    assert forced.status == "succeeded"


async def test_openai_compat_maps_400_to_permanent_and_timeout_to_transient() -> None:
    provider = OpenAICompatProvider(base_url="http://example.local/v1", model="local")

    fake_400 = MagicMock(status_code=400, text="bad schema")
    mock_client = MagicMock()

    async def _post_400(*args, **kwargs):
        return fake_400

    mock_client.post = _post_400
    cm = MagicMock()

    async def _enter(*args, **kwargs):
        return mock_client

    async def _exit(*args, **kwargs):
        return None

    cm.__aenter__ = _enter
    cm.__aexit__ = _exit

    with (
        patch("structflow_triage.providers.httpx.AsyncClient", return_value=cm),
        pytest.raises(PermanentProviderError),
    ):
        await provider.extract("p", {})

    async def _post_timeout(*args, **kwargs):
        raise httpx.ReadTimeout("timed out")

    mock_client.post = _post_timeout
    with (
        patch("structflow_triage.providers.httpx.AsyncClient", return_value=cm),
        pytest.raises(TransientProviderError),
    ):
        await provider.extract("p", {})


async def test_heuristic_provider_always_emits_valid_schema_record() -> None:
    provider = HeuristicProvider()
    resp = await provider.extract(
        "Title: Short\nBody: OAuth HTTP 401 failure on login gateway.",
        TriageRecord.model_json_schema(),
    )
    record = TriageRecord.model_validate_json(resp.raw_text)
    assert record.component == "auth-gateway"
    assert "HTTP_401" in record.error_signatures
