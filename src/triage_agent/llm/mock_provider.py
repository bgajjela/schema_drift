"""Mock provider used for local runs and tests without network/API keys."""

from typing import Any, Dict

from .base import LLMProvider


class MockProvider(LLMProvider):
    """Simple deterministic provider.

    Modes:
    - valid: returns schema-compliant payload
    - invalid: returns invalid JSON shape to exercise fallback behavior
    """

    def __init__(self, mode: str = "valid") -> None:
        self.mode = (mode or "valid").strip().lower()

    def generate_json(self, system_prompt: str, user_prompt: str) -> Dict[str, Any]:
        _ = system_prompt, user_prompt
        if self.mode == "invalid":
            return {"unexpected": True}

        return {
            "risk_level": "MEDIUM",
            "summary": "Schema drift detected. Review downstream impacts before rollout.",
            "recommended_actions": [
                "Review drift details with the table owner.",
                "Coordinate contract version update and downstream validation.",
            ],
            "notifications": [
                {
                    "team": "data-platform",
                    "reason": "Track schema governance and compatibility status.",
                }
            ],
        }


__all__ = ["MockProvider"]
