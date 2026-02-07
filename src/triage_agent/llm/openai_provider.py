"""OpenAI-compatible Chat Completions provider implementation."""

import json
import urllib.error
import urllib.request
from typing import Any, Dict

from .base import LLMProvider


class OpenAIProvider(LLMProvider):
    """LLM provider using OpenAI-compatible chat completions."""

    def __init__(
        self,
        api_key: str,
        model: str,
        temperature: float = 0.1,
        base_url: str = "https://api.openai.com/v1",
        timeout_seconds: int = 30,
    ) -> None:
        self.api_key = api_key
        self.model = model
        self.temperature = temperature
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def generate_json(self, system_prompt: str, user_prompt: str) -> Dict[str, Any]:
        payload = {
            "model": self.model,
            "temperature": self.temperature,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }
        body = json.dumps(payload).encode("utf-8")

        request = urllib.request.Request(
            url=f"{self.base_url}/chat/completions",
            data=body,
            method="POST",
            headers={
                "Authorization": f"Bearer {self.api_key}",
                "Content-Type": "application/json",
            },
        )

        try:
            with urllib.request.urlopen(request, timeout=self.timeout_seconds) as response:
                raw_response = response.read().decode("utf-8")
        except urllib.error.HTTPError as exc:
            details = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"OpenAI API HTTP error {exc.code}: {details}") from exc
        except urllib.error.URLError as exc:
            raise RuntimeError(f"OpenAI API connection error: {exc.reason}") from exc

        try:
            parsed = json.loads(raw_response)
        except json.JSONDecodeError as exc:
            raise RuntimeError("OpenAI API returned non-JSON response") from exc
        try:
            content = parsed["choices"][0]["message"]["content"]
        except (KeyError, IndexError, TypeError) as exc:
            raise RuntimeError("Unexpected OpenAI response format") from exc

        return _parse_json_payload(content)


def _parse_json_payload(content: Any) -> Dict[str, Any]:
    """Extract JSON object from response content."""
    if isinstance(content, dict):
        return content

    if isinstance(content, list):
        text_parts = []
        for item in content:
            if isinstance(item, dict) and "text" in item:
                text_parts.append(str(item.get("text", "")))
        content = "\n".join(text_parts)

    if not isinstance(content, str):
        raise RuntimeError("LLM content is not JSON text")

    content = content.strip()
    try:
        payload = json.loads(content)
        if isinstance(payload, dict):
            return payload
    except json.JSONDecodeError:
        pass

    start = content.find("{")
    end = content.rfind("}")
    if start == -1 or end == -1 or end <= start:
        raise RuntimeError("Unable to parse JSON object from LLM response")

    payload = json.loads(content[start : end + 1])
    if not isinstance(payload, dict):
        raise RuntimeError("LLM response JSON is not an object")
    return payload


__all__ = ["OpenAIProvider"]
