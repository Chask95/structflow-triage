"""Extraction providers: deterministic heuristic baseline, Gemini Interactions API, OpenAI-compat, and chaos wrapper."""

from __future__ import annotations

import asyncio
import json
import random
import re
from dataclasses import dataclass
from typing import Protocol

import httpx

from structflow_triage.config import Settings
from structflow_triage.schemas import Category, Severity, TriageRecord

_HTTP_CODE_RE = re.compile(r"\b(?:HTTP\s*|status\s*=?\s*)([45]\d{2})\b", re.IGNORECASE)
_EXC_RE = re.compile(r"\b([A-Z][A-Za-z0-9]+(?:Error|Exception|Timeout|Panic))\b")
_INCIDENT_TITLE_RE = re.compile(r"Title:\s*(.+)")
_INCIDENT_BODY_RE = re.compile(r"Body:\s*(.+)", re.DOTALL)

_SYSTEM_PROMPT = (
    "You are an incident triage extractor. Read the unstructured incident title and body "
    "and emit strictly valid JSON matching the provided schema. Set escalate=true for all P0 "
    "incidents. Reflect uncertainty with a lower confidence score (0.0-1.0)."
)


class TransientProviderError(RuntimeError):
    """Retryable upstream error (rate limit, timeout, 5xx)."""


class PermanentProviderError(RuntimeError):
    """Non-retryable upstream error (bad request, authentication failure)."""


@dataclass(slots=True)
class ProviderResponse:
    """Raw output and token usage metadata returned by an extraction provider."""

    raw_text: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0


class ExtractionProvider(Protocol):
    """Async protocol implemented by structured extraction backends."""

    provider_name: str

    async def extract(
        self,
        prompt: str,
        schema: dict[str, object],
        attempt: int = 0,
    ) -> ProviderResponse:
        """Generate a raw JSON string matching `schema`."""
        ...


class HeuristicProvider:
    """Zero-API-key deterministic extractor for offline runs, testing, and baseline benchmarks."""

    def __init__(self) -> None:
        self.provider_name = "heuristic"

    async def extract(
        self,
        prompt: str,
        schema: dict[str, object],
        attempt: int = 0,
    ) -> ProviderResponse:
        del schema, attempt
        title_match = _INCIDENT_TITLE_RE.search(prompt)
        body_match = _INCIDENT_BODY_RE.search(prompt)
        # On repair prompts, recover the original incident snippet if embedded.
        title = title_match.group(1).strip() if title_match else "Incident report"
        body = body_match.group(1).strip() if body_match else prompt.strip()
        if "Previous JSON:" in body:
            body = body.split("Previous JSON:")[0].strip()

        text = f"{title}\n{body}".lower()

        # Extract concrete error signatures.
        signatures: list[str] = []
        for code in _HTTP_CODE_RE.findall(f"{title} {body}"):
            sig = f"HTTP_{code}"
            if sig not in signatures:
                signatures.append(sig)
        for exc_name in _EXC_RE.findall(f"{title} {body}"):
            if exc_name not in signatures:
                signatures.append(exc_name)

        # Component inference.
        component_rules: list[tuple[str, tuple[str, ...]]] = [
            ("auth-gateway", ("oauth", "jwt", "jwks", "token", "401", "login", "sso")),
            (
                "postgres-primary",
                (
                    "postgres",
                    "postgresql",
                    "pg_pool",
                    "deadlock",
                    "sql",
                    "migration",
                    "connection pool",
                ),
            ),
            ("payments-api", ("checkout", "stripe", "payment", "billing", "invoice", "charge")),
            ("redis-cache", ("redis", "cache", "eviction", "ttl")),
            ("queue-worker", ("sqs", "kafka", "queue", "worker", "dlq", "backlog", "consumer")),
            (
                "ingress-gateway",
                ("ingress", "nginx", "tls", "certificate", "502", "503", "504", "gateway"),
            ),
            ("config-loader", ("yaml", "helm", "config", "env var", "terraform", "deploy")),
            ("search-service", ("search", "index", "embedding", "vector")),
        ]
        component = "unknown-service"
        component_hit = False
        for name, keywords in component_rules:
            if any(kw in text for kw in keywords):
                component = name
                component_hit = True
                break

        # Category inference.
        category = Category.DEPENDENCY
        category_hit = False
        if any(
            kw in text
            for kw in ("oauth", "jwt", "401", "403", "token", "auth", "permission", "sso")
        ):
            category = Category.AUTH
            category_hit = True
        elif any(
            kw in text
            for kw in (
                "oom",
                "crash",
                "panic",
                "segfault",
                "exit code 137",
                "restart loop",
                "exception",
            )
        ):
            category = Category.CRASH
            category_hit = True
        elif any(
            kw in text
            for kw in (
                "corrupt",
                "duplicate row",
                "data loss",
                "mismatch",
                "missing record",
                "truncated",
            )
        ):
            category = Category.DATA_INTEGRITY
            category_hit = True
        elif any(
            kw in text
            for kw in ("yaml", "config", "env var", "flag", "misconfig", "helm", "schema error")
        ):
            category = Category.CONFIG
            category_hit = True
        elif any(
            kw in text for kw in ("latency", "p99", "slow", "timeout", "504", "backlog", "high cpu")
        ):
            category = Category.LATENCY
            category_hit = True
        elif any(
            kw in text
            for kw in ("feature request", "would like", "enhancement", "add button", "export csv")
        ):
            category = Category.FEATURE_REQUEST
            category_hit = True
        elif any(
            kw in text
            for kw in ("redis", "stripe", "upstream", "dns", "webhook", "third-party", "502", "503")
        ):
            category = Category.DEPENDENCY
            category_hit = True

        # Severity inference.
        if any(
            kw in text
            for kw in (
                "outage",
                "all users",
                "data loss",
                "100%",
                "down completely",
                "sev1",
                "p0",
                "corrupt",
            )
        ):
            severity = Severity.P0
        elif any(
            kw in text
            for kw in (
                "5xx",
                "oom",
                "exhaust",
                "checkout",
                "login fail",
                "503",
                "502",
                "401",
                "sev2",
                "p1",
                "spike",
            )
        ):
            severity = Severity.P1
        elif any(
            kw in text
            for kw in ("feature request", "cosmetic", "typo", "enhancement", "minor", "p3")
        ):
            severity = Severity.P3
        else:
            severity = Severity.P2

        # Calibrated confidence penalizes vague / low-signal reports so review routing fires naturally.
        signal_points = (
            (0.35 if component_hit else 0.0)
            + (0.30 if category_hit else 0.0)
            + (0.18 if signatures else 0.0)
            + (0.12 if len(body) >= 40 else 0.0)
        )
        if any(
            kw in text
            for kw in ("weird", "maybe", "intermittent", "sometimes", "not sure", "feels slow")
        ):
            signal_points -= 0.22
        confidence = round(max(0.25, min(0.95, signal_points)), 2)

        action_map = {
            Category.AUTH: "Inspect signing key cache, clock skew, and recent identity gateway changes.",
            Category.CRASH: "Check pod memory limits, recent container deploys, and capture stack traces.",
            Category.LATENCY: "Profile upstream calls, verify pool saturation, and inspect p99 trace spans.",
            Category.DATA_INTEGRITY: "Pause affected writes, verify snapshot freshness, and audit recent migrations.",
            Category.CONFIG: "Diff latest config/Helm release and roll back malformed keys immediately.",
            Category.DEPENDENCY: "Check upstream status, verify circuit breakers, and apply fallback limits.",
            Category.FEATURE_REQUEST: "Route to product backlog triage and confirm scope with requester.",
        }
        summary = title if len(title) >= 10 else f"{title}: {body[:120]}"
        summary = summary[:275].strip()
        if len(summary) < 10:
            summary = f"Unstructured report: {summary}"

        record = TriageRecord(
            severity=severity,
            category=category,
            component=component,
            summary=summary,
            root_cause_hypothesis=f"Likely {category.value.replace('_', ' ')} issue affecting {component}.",
            error_signatures=signatures,
            recommended_action=action_map[category],
            confidence=confidence,
            escalate=(severity == Severity.P0),
        )
        return ProviderResponse(
            raw_text=record.model_dump_json(),
            model="heuristic-v1",
            prompt_tokens=max(1, len(prompt) // 4),
            completion_tokens=max(1, len(record.model_dump_json()) // 4),
        )


class GeminiProvider:
    """Structured-extraction provider calling the Gemini Interactions API (`gemini-helium`)."""

    def __init__(self, api_key: str | None = None, model: str = "gemini-helium") -> None:
        self._api_key = api_key
        self.model = model
        self.provider_name = f"gemini:{model}"
        self._client = None

    def _get_client(self):
        if self._client is None:
            try:
                from google import genai
            except ImportError as exc:
                raise ImportError(
                    "google-genai is required for GeminiProvider. "
                    "Install it with: pip install 'structflow-triage[gemini]'"
                ) from exc
            self._client = genai.Client(api_key=self._api_key) if self._api_key else genai.Client()
        return self._client

    def _call_sync(self, prompt: str, schema: dict[str, object]) -> ProviderResponse:
        client = self._get_client()
        try:
            interaction = client.interactions.create(
                model=self.model,
                system_instruction=_SYSTEM_PROMPT,
                input=prompt,
                store=False,
                response_format={
                    "type": "text",
                    "mime_type": "application/json",
                    "schema": schema,
                },
            )
        except Exception as exc:  # pragma: no cover - mapped defensively for SDK HTTP errors
            msg = str(exc)
            if any(
                code in msg for code in ("429", "500", "502", "503", "504", "timeout", "Timeout")
            ):
                raise TransientProviderError(msg) from exc
            raise PermanentProviderError(msg) from exc

        usage = getattr(interaction, "usage", None)
        return ProviderResponse(
            raw_text=interaction.output_text or "",
            model=self.model,
            prompt_tokens=int(getattr(usage, "input_tokens", 0) or 0),
            completion_tokens=int(getattr(usage, "output_tokens", 0) or 0),
        )

    async def extract(
        self,
        prompt: str,
        schema: dict[str, object],
        attempt: int = 0,
    ) -> ProviderResponse:
        del attempt
        return await asyncio.to_thread(self._call_sync, prompt, schema)


class OpenAICompatProvider:
    """Async httpx provider compatible with OpenAI, Ollama, and vLLM chat completions."""

    def __init__(
        self,
        base_url: str,
        model: str,
        api_key: str | None = None,
        timeout_s: float = 45.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.provider_name = f"openai-compat:{model}"
        self._timeout_s = timeout_s
        self._headers = {"Content-Type": "application/json"}
        if api_key:
            self._headers["Authorization"] = f"Bearer {api_key}"

    async def extract(
        self,
        prompt: str,
        schema: dict[str, object],
        attempt: int = 0,
    ) -> ProviderResponse:
        del attempt
        body = {
            "model": self.model,
            "temperature": 0.0,
            "response_format": {
                "type": "json_schema",
                "json_schema": {"name": "triage_record", "schema": schema},
            },
            "messages": [
                {"role": "system", "content": _SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
        }
        try:
            async with httpx.AsyncClient(timeout=self._timeout_s) as client:
                resp = await client.post(
                    f"{self.base_url}/chat/completions",
                    headers=self._headers,
                    json=body,
                )
        except httpx.TimeoutException as exc:
            raise TransientProviderError(f"Timeout contacting {self.base_url}: {exc}") from exc
        except httpx.TransportError as exc:
            raise TransientProviderError(
                f"Transport error contacting {self.base_url}: {exc}"
            ) from exc

        if resp.status_code in (429, 500, 502, 503, 504):
            raise TransientProviderError(f"HTTP {resp.status_code}: {resp.text[:200]}")
        if resp.status_code >= 400:
            raise PermanentProviderError(f"HTTP {resp.status_code}: {resp.text[:200]}")

        payload = resp.json()
        raw_text = payload["choices"][0]["message"]["content"]
        usage = payload.get("usage") or {}
        return ProviderResponse(
            raw_text=raw_text,
            model=self.model,
            prompt_tokens=int(usage.get("prompt_tokens", 0)),
            completion_tokens=int(usage.get("completion_tokens", 0)),
        )


class FaultInjectingProvider:
    """Deterministic chaos wrapper simulating LLM/API failures for repeatable resilience testing."""

    def __init__(
        self,
        inner: ExtractionProvider,
        *,
        seed: int = 42,
        rate_limit_rate: float = 0.20,
        malformed_json_rate: float = 0.15,
        schema_error_rate: float = 0.15,
        permanent_fail_rate: float = 0.05,
    ) -> None:
        self.inner = inner
        self.provider_name = f"chaos({inner.provider_name})"
        self._rng = random.Random(seed)
        self.rate_limit_rate = rate_limit_rate
        self.malformed_json_rate = malformed_json_rate
        self.schema_error_rate = schema_error_rate
        self.permanent_fail_rate = permanent_fail_rate

    async def extract(
        self,
        prompt: str,
        schema: dict[str, object],
        attempt: int = 0,
    ) -> ProviderResponse:
        # Only inject faults on the initial attempt so repair/retry recovery paths are measurable.
        if attempt == 0:
            roll = self._rng.random()
            if roll < self.permanent_fail_rate:
                raise PermanentProviderError("Injected HTTP 400 bad upstream payload")
            roll -= self.permanent_fail_rate
            if roll < self.rate_limit_rate:
                raise TransientProviderError("Injected HTTP 429 rate limit exceeded")
            roll -= self.rate_limit_rate
            if roll < self.malformed_json_rate:
                return ProviderResponse(
                    raw_text='Here is the triage result: ```json\n{"severity": "P1", "summary": truncated',
                    model="chaos-injected",
                )
            roll -= self.malformed_json_rate
            if roll < self.schema_error_rate:
                broken = {
                    "severity": "P0",
                    "category": "crash",
                    "component": "checkout-api",
                    "summary": "Severe checkout failure impacting payments.",
                    "root_cause_hypothesis": "Database pool exhausted.",
                    "error_signatures": ["HTTP_503"],
                    "recommended_action": "Scale pool and roll back.",
                    "confidence": 1.4,  # out of bounds [0, 1]
                    "escalate": False,  # violates P0 escalation rule
                }
                return ProviderResponse(raw_text=json.dumps(broken), model="chaos-injected")

        return await self.inner.extract(prompt, schema, attempt=attempt)


def build_provider(settings: Settings) -> ExtractionProvider:
    """Build the configured ExtractionProvider from Settings."""
    if settings.provider == "heuristic":
        return HeuristicProvider()
    if settings.provider == "gemini":
        return GeminiProvider(api_key=settings.gemini_api_key, model=settings.gemini_model)
    if settings.provider == "openai-compat":
        return OpenAICompatProvider(
            base_url=settings.openai_base_url,
            model=settings.openai_model,
            api_key=settings.openai_api_key,
        )
    raise ValueError(f"Unsupported provider: {settings.provider}")
