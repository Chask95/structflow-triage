"""JSON extraction and Pydantic v2 schema-repair prompt generation."""

from __future__ import annotations

import json
import re

from pydantic import BaseModel, ValidationError

_CODE_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL | re.IGNORECASE)


def extract_json_object(raw_text: str) -> tuple[dict[str, object] | None, str | None]:
    """Extract and decode the first JSON object from raw model output.

    Handles raw JSON, markdown code fences, and prose wrappers.
    Returns `(parsed_dict, error_message)`.
    """
    text = raw_text.strip()
    if not text:
        return None, "Model returned empty output"

    candidates = [text]
    fence_match = _CODE_FENCE_RE.search(text)
    if fence_match:
        candidates.insert(0, fence_match.group(1).strip())

    first_brace = text.find("{")
    last_brace = text.rfind("}")
    if first_brace != -1 and last_brace > first_brace:
        candidates.append(text[first_brace : last_brace + 1])

    last_err = "No JSON object found"
    for candidate in candidates:
        try:
            decoded = json.loads(candidate)
        except json.JSONDecodeError as exc:
            last_err = f"JSONDecodeError: {exc.msg} (line {exc.lineno}, col {exc.colno})"
            continue
        if isinstance(decoded, dict):
            return decoded, None
        last_err = f"Expected JSON object, got {type(decoded).__name__}"

    return None, last_err


def validate_or_build_repair_prompt[TModel: BaseModel](
    raw_text: str,
    model_cls: type[TModel],
) -> tuple[TModel | None, str | None, str | None, str | None]:
    """Validate raw output against `model_cls`.

    Returns `(validated_model, failure_stage, error_summary, repair_prompt)`.
    When validation succeeds, only `validated_model` is non-None.
    """
    parsed, parse_err = extract_json_object(raw_text)
    if parsed is None:
        repair = (
            "Your previous output could not be parsed as a valid JSON object.\n"
            f"Error: {parse_err}\n"
            "Return ONLY a valid JSON object matching the required schema with no markdown fences "
            "or commentary.\n"
            f"Previous output:\n{raw_text[:1000]}"
        )
        return None, "json_parse", parse_err, repair

    try:
        validated = model_cls.model_validate(parsed)
        return validated, None, None, None
    except ValidationError as exc:
        issues = []
        for err in exc.errors():
            loc = ".".join(str(part) for part in err.get("loc", ())) or "<root>"
            issues.append(f"- {loc}: {err.get('msg', 'invalid value')} (got {err.get('input')!r})")
        summary = "; ".join(issues[:6])
        repair = (
            "Your previous JSON object failed schema validation. Fix ONLY the listed errors and "
            "return the complete corrected JSON object.\n"
            "Validation errors:\n"
            + "\n".join(issues)
            + f"\nPrevious JSON:\n{json.dumps(parsed)[:1500]}"
        )
        return None, "schema_validation", summary, repair
