"""Tests for strict Pydantic v2 schemas, JSON extraction, and repair prompt building."""

import pytest
from pydantic import ValidationError

from structflow_triage.repair import extract_json_object, validate_or_build_repair_prompt
from structflow_triage.schemas import Category, RawIncident, Severity, TriageRecord


def test_raw_incident_content_hash_normalizes_whitespace_and_case() -> None:
    a = RawIncident(incident_id="1", title="DB Pool  Full", body="Error 503\nnow.")
    b = RawIncident(incident_id="2", title="  db pool full ", body="error 503 now.")
    assert a.content_hash() == b.content_hash()


def test_p0_requires_escalate_true() -> None:
    with pytest.raises(ValidationError, match="P0 incidents must set escalate=true"):
        TriageRecord(
            severity=Severity.P0,
            category=Category.CRASH,
            component="payments-api",
            summary="Complete checkout outage affecting users.",
            root_cause_hypothesis="Primary database pool exhausted.",
            error_signatures=["HTTP_503"],
            recommended_action="Rollback deployment immediately.",
            confidence=0.92,
            escalate=False,
        )


def test_blank_component_rejected() -> None:
    with pytest.raises(ValidationError, match="component must not be blank"):
        TriageRecord(
            severity=Severity.P2,
            category=Category.CONFIG,
            component="   ",
            summary="Bad config flag in staging environment.",
            root_cause_hypothesis="Empty YAML key.",
            recommended_action="Revert config commit.",
            confidence=0.8,
        )


def test_extract_json_handles_markdown_fences_and_prose() -> None:
    raw = 'Sure! Here is the JSON:\n```json\n{"severity": "P1", "ok": true}\n```\nHope that helps.'
    parsed, err = extract_json_object(raw)
    assert err is None
    assert parsed == {"severity": "P1", "ok": True}


def test_validate_or_build_repair_prompt_reports_exact_errors() -> None:
    bad = '{"severity": "P0", "category": "crash", "component": "api", "summary": "Short", "root_cause_hypothesis": "Cause text", "recommended_action": "Fix it now", "confidence": 1.8, "escalate": false}'
    model, stage, summary, repair = validate_or_build_repair_prompt(bad, TriageRecord)
    assert model is None
    assert stage == "schema_validation"
    assert summary is not None and "confidence" in summary
    assert repair is not None and "escalate" in repair


def test_validate_or_build_repair_prompt_handles_broken_json() -> None:
    model, stage, summary, repair = validate_or_build_repair_prompt('{"broken":', TriageRecord)
    assert model is None
    assert stage == "json_parse"
    assert summary is not None
    assert repair is not None and "valid JSON object" in repair
