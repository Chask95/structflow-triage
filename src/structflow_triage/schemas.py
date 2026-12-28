"""Strict Pydantic v2 schemas for incidents, validated extraction records, and telemetry."""

from __future__ import annotations

import hashlib
import re
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field, model_validator

_WHITESPACE_RE = re.compile(r"\s+")


class Severity(StrEnum):
    """Incident severity levels ordered from most to least urgent."""

    P0 = "P0"
    P1 = "P1"
    P2 = "P2"
    P3 = "P3"


class Category(StrEnum):
    """Primary incident classification category."""

    CRASH = "crash"
    AUTH = "auth"
    LATENCY = "latency"
    DATA_INTEGRITY = "data_integrity"
    CONFIG = "config"
    DEPENDENCY = "dependency"
    FEATURE_REQUEST = "feature_request"


class RawIncident(BaseModel):
    """Unstructured incoming incident report or log snippet."""

    incident_id: str = Field(min_length=1, max_length=128)
    source: str = Field(default="manual", max_length=64)
    title: str = Field(min_length=1, max_length=500)
    body: str = Field(min_length=1, max_length=20_000)
    reported_at: str | None = None

    def content_hash(self) -> str:
        """Return a deterministic SHA-256 hash of normalized title and body."""
        norm_title = _WHITESPACE_RE.sub(" ", self.title.strip().lower())
        norm_body = _WHITESPACE_RE.sub(" ", self.body.strip().lower())
        payload = f"{norm_title}\n{norm_body}".encode()
        return hashlib.sha256(payload).hexdigest()


class TriageRecord(BaseModel):
    """Strictly validated structured extraction output for an incident."""

    severity: Severity
    category: Category
    component: str = Field(min_length=1, max_length=80)
    summary: str = Field(min_length=10, max_length=280)
    root_cause_hypothesis: str = Field(min_length=5, max_length=300)
    error_signatures: list[str] = Field(default_factory=list)
    recommended_action: str = Field(min_length=5, max_length=300)
    confidence: float = Field(ge=0.0, le=1.0)
    escalate: bool = False

    @model_validator(mode="after")
    def validate_business_rules(self) -> TriageRecord:
        self.component = self.component.strip()
        if not self.component:
            raise ValueError("component must not be blank")
        if self.severity == Severity.P0 and not self.escalate:
            raise ValueError("P0 incidents must set escalate=true")
        return self


RecordStatus = Literal["succeeded", "skipped_duplicate", "dead_lettered"]
FailureStage = Literal["provider_error", "json_parse", "schema_validation"]


class ProcessedRecord(BaseModel):
    """Outcome of running a single incident through TriagePipeline."""

    incident_id: str
    content_hash: str
    status: RecordStatus
    record: TriageRecord | None = None
    needs_review: bool = False
    repair_attempts: int = 0
    retry_attempts: int = 0
    latency_ms: float = 0.0
    provider: str = ""
    failure_stage: FailureStage | None = None
    error: str | None = None


class DeadLetterItem(BaseModel):
    """Persisted record representing an incident that exhausted retries or repair attempts."""

    id: int
    incident_id: str
    content_hash: str
    raw_payload: dict[str, object]
    failure_stage: FailureStage
    last_error: str
    raw_model_output: str | None = None
    attempts: int
    replayed: bool = False
    created_at: str


class BatchSummary(BaseModel):
    """Aggregated metrics returned after processing a batch of incidents."""

    run_label: str
    total_input: int
    succeeded: int
    skipped_duplicate: int
    repaired: int
    needs_review: int
    dead_lettered: int
    retries_total: int
    duration_ms: float
    p50_ms: float
    p95_ms: float
    items_per_sec: float


class TelemetrySummary(BaseModel):
    """Database-wide triage, DLQ, and run-history statistics."""

    records_stored: int
    needs_review_count: int
    dlq_pending: int
    dlq_replayed: int
    by_severity: dict[str, int]
    by_category: dict[str, int]
    recent_runs: list[dict[str, object]]
