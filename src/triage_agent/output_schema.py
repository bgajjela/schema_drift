"""Strict JSON schema for triage output and validation helpers."""

from typing import Any, Mapping

from jsonschema import Draft202012Validator

TRIAGE_OUTPUT_SCHEMA = {
    "$schema": "https://json-schema.org/draft/2020-12/schema",
    "type": "object",
    "additionalProperties": False,
    "required": [
        "risk_level",
        "summary",
        "recommended_actions",
        "notifications",
    ],
    "properties": {
        "risk_level": {"type": "string", "enum": ["LOW", "MEDIUM", "HIGH"]},
        "summary": {"type": "string", "minLength": 1},
        "recommended_actions": {
            "type": "array",
            "minItems": 1,
            "items": {"type": "string", "minLength": 1},
        },
        "notifications": {
            "type": "array",
            "minItems": 1,
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["team", "reason"],
                "properties": {
                    "team": {"type": "string", "minLength": 1},
                    "reason": {"type": "string", "minLength": 1},
                },
            },
        },
    },
}

_VALIDATOR = Draft202012Validator(TRIAGE_OUTPUT_SCHEMA)


def validate_triage_output(payload: Mapping[str, Any]) -> None:
    """Raise if triage payload does not match the strict output schema."""
    _VALIDATOR.validate(payload)


def is_valid_triage_output(payload: Mapping[str, Any]) -> bool:
    """Return True if payload matches triage output schema."""
    return _VALIDATOR.is_valid(payload)


__all__ = ["TRIAGE_OUTPUT_SCHEMA", "validate_triage_output", "is_valid_triage_output"]
