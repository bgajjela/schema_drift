"""Prompt builders for governance-aware triage output."""

import json
from typing import Any, Dict


def build_system_prompt() -> str:
    """Build strict system prompt for JSON-only triage output."""
    return (
        "You are a schema drift governance assistant. "
        "You explain impact and suggest next steps, but you do not enforce changes. "
        "Return JSON only, with no markdown. "
        "Output must include exactly these keys: "
        "risk_level (LOW|MEDIUM|HIGH), summary (string), "
        "recommended_actions (ordered array of strings), "
        "notifications (array of objects with team and reason). "
        "Do not add extra keys. "
        "Never set risk_level below the provided risk_floor."
    )


def build_user_prompt(
    diff_doc: Dict[str, Any],
    table_name: str,
    governance_context: Dict[str, Any],
    risk_floor: str,
    has_model_consumer: bool,
) -> str:
    """Build user prompt with deterministic constraints and context."""
    prompt_payload = {
        "table": table_name,
        "risk_floor": risk_floor,
        "model_consumer_detected": has_model_consumer,
        "governance_context": governance_context,
        "schema_diff": diff_doc,
        "instructions": [
            "Use risk_floor as a minimum.",
            "Summarize why the diff matters in plain English.",
            "Provide concrete, ordered actions.",
            "If model_consumer_detected is true, include ML impact guidance.",
            "Recommend who should be notified and why.",
        ],
    }
    return json.dumps(prompt_payload, indent=2)


__all__ = ["build_system_prompt", "build_user_prompt"]
