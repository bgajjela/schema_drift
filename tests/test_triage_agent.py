"""Tests for drift triage agent behavior."""

import json
from typing import Any, Dict

from triage_agent.handler import (
    _load_context_registry,
    _triage_s3_output_keys,
    lambda_handler,
    triage_diff,
)
from triage_agent.llm.base import LLMProvider
from triage_agent.llm.mock_provider import MockProvider
from triage_agent.output_schema import validate_triage_output


class _FixedLowProvider(LLMProvider):
    """Provider returning a LOW-risk payload to test risk-floor enforcement."""

    def generate_json(self, system_prompt: str, user_prompt: str) -> Dict[str, Any]:
        _ = system_prompt, user_prompt
        return {
            "risk_level": "LOW",
            "summary": "Low impact according to model output.",
            "recommended_actions": [
                "Share update in data channel.",
                "Share update in data channel.",
            ],
            "notifications": [
                {"team": "analytics", "reason": "FYI"},
                {"team": "analytics", "reason": "FYI"},
            ],
        }


def test_triage_with_mock_provider_is_schema_valid() -> None:
    """Mock provider should produce schema-valid triage output."""
    registry = _load_context_registry(None)
    diff_doc = {
        "overall_severity": "RISKY",
        "counts": {"SAFE": 0, "RISKY": 1, "BREAKING": 0},
        "changes": [
            {
                "column": "amount",
                "before": {"type": "int"},
                "after": {"type": "double"},
                "severity": "RISKY",
                "rationale": "Type widened.",
            }
        ],
    }

    triage = triage_diff(
        diff_envelope=diff_doc,
        table_name="transactions",
        provider=MockProvider(mode="valid"),
        registry=registry,
    )

    validate_triage_output(triage)
    assert triage["risk_level"] in {"MEDIUM", "HIGH"}


def test_triage_fallback_on_invalid_llm_output() -> None:
    """Invalid LLM output should trigger safe fallback with policy floor applied."""
    registry = _load_context_registry(None)
    diff_doc = {
        "overall_severity": "BREAKING",
        "counts": {"SAFE": 0, "RISKY": 0, "BREAKING": 1},
        "changes": [
            {
                "column": "transaction_id",
                "before": {"type": "string"},
                "after": None,
                "severity": "BREAKING",
                "rationale": "Column removed.",
            }
        ],
    }

    triage = triage_diff(
        diff_envelope=diff_doc,
        table_name="transactions",
        provider=MockProvider(mode="invalid"),
        registry=registry,
    )

    validate_triage_output(triage)
    assert triage["risk_level"] == "HIGH"
    assert any(
        ("model" in action.lower() or "ml" in action.lower())
        for action in triage["recommended_actions"]
    )


def test_triage_enforces_risk_floor_and_deduplicates_entries() -> None:
    """Risk floor should override LOW model output and remove duplicates."""
    registry = _load_context_registry(None)
    diff_doc = {
        "overall_severity": "BREAKING",
        "counts": {"SAFE": 0, "RISKY": 0, "BREAKING": 1},
        "changes": [{"column": "amount", "severity": "BREAKING"}],
    }

    triage = triage_diff(
        diff_envelope=diff_doc,
        table_name="transactions",
        provider=_FixedLowProvider(),
        registry=registry,
    )

    validate_triage_output(triage)
    assert triage["risk_level"] == "HIGH"
    assert len(triage["recommended_actions"]) == len(set(triage["recommended_actions"]))
    pairs = {(item["team"], item["reason"]) for item in triage["notifications"]}
    assert len(pairs) == len(triage["notifications"])


def test_lambda_handler_rejects_non_object_event() -> None:
    """Lambda should return 400 for invalid non-object payloads."""
    result = lambda_handler(event="not-json-object", _context=None)
    assert result["statusCode"] == 400


def test_triage_s3_output_keys() -> None:
    """S3 triage keys should be derived from .diff.json input key."""
    json_key, md_key = _triage_s3_output_keys("diffs/db.table/123.diff.json")
    assert json_key == "diffs/db.table/123.triage.json"
    assert md_key == "diffs/db.table/123.triage.md"


def test_lambda_handler_diff_s3_mode_writes_outputs(monkeypatch: Any) -> None:
    """diff_s3 mode should read diff and write triage artifacts to S3."""
    writes: Dict[str, Dict[str, str]] = {}

    diff_payload = {
        "table": {"database": "db", "name": "transactions"},
        "diff": {
            "overall_severity": "BREAKING",
            "counts": {"SAFE": 0, "RISKY": 0, "BREAKING": 1},
            "changes": [{"column": "amount", "severity": "BREAKING"}],
        },
    }

    def _fake_read_json_s3(bucket: str, key: str) -> Dict[str, Any]:
        assert bucket == "report-bucket"
        assert key == "diffs/db.transactions/123.diff.json"
        return diff_payload

    def _fake_write_text_s3(bucket: str, key: str, text: str, content_type: str) -> None:
        writes[key] = {"bucket": bucket, "text": text, "content_type": content_type}

    monkeypatch.setenv("LLM_PROVIDER", "mock")
    monkeypatch.setattr("triage_agent.handler._read_json_s3", _fake_read_json_s3)
    monkeypatch.setattr("triage_agent.handler._write_text_s3", _fake_write_text_s3)

    result = lambda_handler(
        event={"diff_s3": {"bucket": "report-bucket", "key": "diffs/db.transactions/123.diff.json"}},
        _context=None,
    )

    assert result["statusCode"] == 200
    assert result["outputs"]["triage_json"]["key"] == "diffs/db.transactions/123.triage.json"
    assert result["outputs"]["triage_md"]["key"] == "diffs/db.transactions/123.triage.md"
    assert "diffs/db.transactions/123.triage.json" in writes
    assert "diffs/db.transactions/123.triage.md" in writes

    triage_payload = json.loads(writes["diffs/db.transactions/123.triage.json"]["text"])
    validate_triage_output(triage_payload)
