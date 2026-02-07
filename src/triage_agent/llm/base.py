"""Base interface for pluggable LLM providers."""

from abc import ABC, abstractmethod
from typing import Any, Dict


class LLMProvider(ABC):
    """Provider contract used by triage logic, independent of vendor SDKs."""

    @abstractmethod
    def generate_json(self, system_prompt: str, user_prompt: str) -> Dict[str, Any]:
        """Generate a JSON object response from prompts."""


__all__ = ["LLMProvider"]
