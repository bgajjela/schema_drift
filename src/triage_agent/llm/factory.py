"""Factory for selecting the LLM provider from environment variables."""

import math
import os

from .base import LLMProvider


def _float_env(name: str, default: float) -> float:
    """Read a float environment variable with fallback."""
    raw = os.getenv(name)
    if raw is None:
        return default
    try:
        value = float(raw)
        if not math.isfinite(value):
            return default
        return value
    except ValueError:
        return default


def get_provider_from_env() -> LLMProvider:
    """Create provider based on env vars.

    Supported providers:
    - LLM_PROVIDER=mock
    - LLM_PROVIDER=openai
    """
    provider_name = os.getenv("LLM_PROVIDER", "mock").strip().lower()
    model = os.getenv("LLM_MODEL", "gpt-4o-mini").strip() or "gpt-4o-mini"
    temperature = max(0.0, min(2.0, _float_env("LLM_TEMPERATURE", 0.1)))

    if provider_name == "mock":
        from .mock_provider import MockProvider

        mode = os.getenv("MOCK_PROVIDER_MODE", "valid")
        return MockProvider(mode=mode)

    if provider_name == "openai":
        from .openai_provider import OpenAIProvider

        api_key = os.getenv("LLM_API_KEY") or os.getenv("OPENAI_API_KEY")
        if not api_key:
            raise ValueError("Missing LLM_API_KEY or OPENAI_API_KEY for OpenAIProvider")
        base_url = os.getenv("OPENAI_BASE_URL", "https://api.openai.com/v1")
        return OpenAIProvider(
            api_key=api_key,
            model=model,
            temperature=temperature,
            base_url=base_url,
        )

    raise ValueError(f"Unsupported LLM_PROVIDER: {provider_name!r}")


__all__ = ["get_provider_from_env"]
