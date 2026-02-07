"""Entry point for schema drift triage agent.

This module is intentionally read-only and does not mutate Glue or contracts.
"""

import argparse
import json
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

import boto3
import yaml
from botocore.exceptions import BotoCoreError, ClientError

from .llm.base import LLMProvider
from .llm.factory import get_provider_from_env
from .output_schema import validate_triage_output
from .prompt import build_system_prompt, build_user_prompt

_RISK_ORDER = {"LOW": 1, "MEDIUM": 2, "HIGH": 3}
_S3_CLIENT = boto3.client("s3")


def _normalize_diff(diff_doc: Mapping[str, Any]) -> Dict[str, Any]:
    """Normalize incoming diff shape into expected deterministic form."""
    severity = str(diff_doc.get("overall_severity", "SAFE")).upper()
    if severity not in {"SAFE", "RISKY", "BREAKING"}:
        severity = "SAFE"

    raw_counts = diff_doc.get("counts")
    counts = {"SAFE": 0, "RISKY": 0, "BREAKING": 0}
    if isinstance(raw_counts, Mapping):
        for key in counts:
            value = raw_counts.get(key, 0)
            if isinstance(value, int) and value >= 0:
                counts[key] = value

    changes = diff_doc.get("changes")
    if not isinstance(changes, list):
        changes = []

    return {
        "overall_severity": severity,
        "counts": counts,
        "changes": changes,
    }


def _extract_diff(envelope: Any) -> Dict[str, Any]:
    """Accept either raw diff JSON or detector output envelope containing diff."""
    if not isinstance(envelope, Mapping):
        return _normalize_diff({})
    if isinstance(envelope.get("diff"), Mapping):
        return _normalize_diff(envelope["diff"])
    return _normalize_diff(envelope)


def _load_context_registry(path: Optional[str]) -> Dict[str, Any]:
    """Load static governance metadata table registry."""
    registry_path = Path(path) if path else Path(__file__).with_name("context_registry.yaml")
    with registry_path.open("r", encoding="utf-8") as handle:
        data = yaml.safe_load(handle) or {}
    if not isinstance(data, dict):
        return {"tables": {}}
    return data


def _table_context(registry: Mapping[str, Any], table_name: str) -> Dict[str, Any]:
    """Resolve context for one table with defaults."""
    tables = registry.get("tables", {})
    if not isinstance(tables, Mapping):
        tables = {}

    default_ctx = tables.get("default", {}) if isinstance(tables.get("default", {}), Mapping) else {}
    table_ctx = tables.get(table_name, {}) if isinstance(tables.get(table_name, {}), Mapping) else {}

    owner = str(table_ctx.get("owner") or default_ctx.get("owner") or "data-platform")
    tier = str(table_ctx.get("tier") or default_ctx.get("tier") or "silver").lower()
    sensitivity = str(
        table_ctx.get("sensitivity") or default_ctx.get("sensitivity") or "internal"
    ).lower()

    consumers_raw = table_ctx.get("consumers")
    if not isinstance(consumers_raw, list):
        consumers_raw = default_ctx.get("consumers", [])
    consumers = [str(item) for item in consumers_raw if str(item).strip()]

    return {
        "owner": owner,
        "tier": tier,
        "consumers": consumers,
        "sensitivity": sensitivity,
    }


def _risk_floor(overall_severity: str, tier: str) -> str:
    """Deterministic minimum risk from policy rules."""
    if overall_severity == "BREAKING" and tier == "gold":
        return "HIGH"
    if overall_severity in {"BREAKING", "RISKY"}:
        return "MEDIUM"
    return "LOW"


def _max_risk(risk_a: str, risk_b: str) -> str:
    """Return the higher risk based on fixed ordering."""
    a = risk_a if risk_a in _RISK_ORDER else "LOW"
    b = risk_b if risk_b in _RISK_ORDER else "LOW"
    return a if _RISK_ORDER[a] >= _RISK_ORDER[b] else b


def _has_model_consumer(consumers: List[str]) -> bool:
    """Detect model consumers using a simple deterministic name check."""
    return any("model" in consumer.lower() for consumer in consumers)


def _safe_fallback(
    diff_doc: Mapping[str, Any],
    context: Mapping[str, Any],
    risk_floor_value: str,
    has_model_impact: bool,
) -> Dict[str, Any]:
    """Safe fallback when LLM output is missing/invalid."""
    actions = [
        "Review schema drift details with the table owner and approve a triage decision.",
        "Open a contract update or compatibility ticket before releasing downstream changes.",
    ]
    if diff_doc.get("overall_severity") == "BREAKING":
        actions.insert(
            0,
            "Pause dependent production rollouts until compatibility impact is assessed.",
        )
    if has_model_impact:
        actions.append(
            "Run ML feature compatibility checks for impacted model consumers before retraining or scoring.",
        )

    notifications = [
        {
            "team": str(context.get("owner", "data-platform")),
            "reason": "Table owner must confirm business impact and remediation path.",
        },
        {
            "team": "data-platform",
            "reason": "Platform team should track contract governance and downstream risk.",
        },
    ]
    if has_model_impact:
        notifications.append(
            {
                "team": "ml-platform",
                "reason": "A downstream consumer name indicates model dependency.",
            }
        )

    summary = (
        "Fallback triage generated because LLM output was invalid. "
        f"Detected {diff_doc.get('overall_severity', 'SAFE')} drift for a "
        f"{context.get('tier', 'silver')} tier table."
    )

    result = {
        "risk_level": risk_floor_value,
        "summary": summary,
        "recommended_actions": actions,
        "notifications": notifications,
    }
    validate_triage_output(result)
    return result


def _dedupe_strings(values: List[str]) -> List[str]:
    """Return unique non-empty strings preserving original order."""
    seen = set()
    out: List[str] = []
    for value in values:
        item = value.strip()
        if not item or item in seen:
            continue
        seen.add(item)
        out.append(item)
    return out


def _dedupe_notifications(items: List[Dict[str, str]]) -> List[Dict[str, str]]:
    """Return unique notifications by (team, reason), preserving order."""
    seen = set()
    out: List[Dict[str, str]] = []
    for item in items:
        team = item.get("team", "").strip()
        reason = item.get("reason", "").strip()
        if not team or not reason:
            continue
        key = (team.lower(), reason)
        if key in seen:
            continue
        seen.add(key)
        out.append({"team": team, "reason": reason})
    return out


def _normalize_llm_output(
    llm_output: Mapping[str, Any],
    context: Mapping[str, Any],
    risk_floor_value: str,
    has_model_impact: bool,
) -> Dict[str, Any]:
    """Normalize and enforce deterministic post-processing on LLM output."""
    risk_level = str(llm_output.get("risk_level", "LOW")).upper()
    risk_level = _max_risk(risk_level, risk_floor_value)

    summary = str(llm_output.get("summary", "")).strip()
    if not summary:
        summary = "Schema drift detected. Review impact and coordinate remediation."

    actions_raw = llm_output.get("recommended_actions", [])
    if not isinstance(actions_raw, list):
        actions_raw = []
    actions = [str(action).strip() for action in actions_raw if str(action).strip()]
    actions = _dedupe_strings(actions)
    if not actions:
        actions = [
            "Review schema drift details with the table owner and approve next steps."
        ]

    if has_model_impact and not any(
        ("model" in action.lower() or "ml" in action.lower()) for action in actions
    ):
        actions.append(
            "Assess ML feature impact for model consumers and run validation before deployment."
        )
    actions = _dedupe_strings(actions)

    notifications_raw = llm_output.get("notifications", [])
    if not isinstance(notifications_raw, list):
        notifications_raw = []

    notifications: List[Dict[str, str]] = []
    for item in notifications_raw:
        if not isinstance(item, Mapping):
            continue
        team = str(item.get("team", "")).strip()
        reason = str(item.get("reason", "")).strip()
        if team and reason:
            notifications.append({"team": team, "reason": reason})

    owner = str(context.get("owner", "data-platform"))
    if not any(note["team"].lower() == owner.lower() for note in notifications):
        notifications.append(
            {
                "team": owner,
                "reason": "Primary table owner should review and approve the triage outcome.",
            }
        )
    notifications = _dedupe_notifications(notifications)

    normalized = {
        "risk_level": risk_level,
        "summary": summary,
        "recommended_actions": actions,
        "notifications": notifications,
    }
    validate_triage_output(normalized)
    return normalized


def triage_diff(
    diff_envelope: Mapping[str, Any],
    table_name: str,
    provider: LLMProvider,
    registry: Mapping[str, Any],
) -> Dict[str, Any]:
    """Generate governance-aware triage JSON from schema diff input."""
    diff_doc = _extract_diff(diff_envelope)
    context = _table_context(registry, table_name)
    risk_floor_value = _risk_floor(diff_doc["overall_severity"], context["tier"])
    has_model_impact = _has_model_consumer(context["consumers"])

    system_prompt = build_system_prompt()
    user_prompt = build_user_prompt(
        diff_doc=diff_doc,
        table_name=table_name,
        governance_context=context,
        risk_floor=risk_floor_value,
        has_model_consumer=has_model_impact,
    )

    try:
        llm_output = provider.generate_json(system_prompt=system_prompt, user_prompt=user_prompt)
        if not isinstance(llm_output, Mapping):
            raise ValueError("LLM output must be a JSON object")
        return _normalize_llm_output(
            llm_output=llm_output,
            context=context,
            risk_floor_value=risk_floor_value,
            has_model_impact=has_model_impact,
        )
    except Exception:
        return _safe_fallback(
            diff_doc=diff_doc,
            context=context,
            risk_floor_value=risk_floor_value,
            has_model_impact=has_model_impact,
        )


def _derive_table_name(diff_envelope: Any, explicit_table: Optional[str]) -> str:
    """Derive table name from CLI/event input or detector payload envelope."""
    if explicit_table:
        return explicit_table

    if not isinstance(diff_envelope, Mapping):
        return "unknown_table"

    table_info = diff_envelope.get("table")
    if isinstance(table_info, Mapping):
        table_name = table_info.get("name")
        if isinstance(table_name, str) and table_name.strip():
            return table_name.strip()

    return "unknown_table"


def _triage_output_paths(diff_path: Path) -> Tuple[Path, Path]:
    """Build output filenames as *.triage.json and *.triage.md."""
    stem_no_ext = diff_path.with_suffix("")
    json_path = stem_no_ext.with_name(f"{stem_no_ext.name}.triage.json")
    md_path = stem_no_ext.with_name(f"{stem_no_ext.name}.triage.md")
    return json_path, md_path


def _triage_s3_output_keys(diff_key: str) -> Tuple[str, str]:
    """Build S3 output keys as *.triage.json and *.triage.md from diff key."""
    clean_key = (diff_key or "").strip()
    if clean_key.endswith(".diff.json"):
        stem = clean_key[: -len(".diff.json")]
    elif clean_key.endswith(".json"):
        stem = clean_key[: -len(".json")]
    else:
        stem = clean_key
    return f"{stem}.triage.json", f"{stem}.triage.md"


def _read_json_s3(bucket: str, key: str) -> Dict[str, Any]:
    """Read and parse a JSON object from S3."""
    try:
        response = _S3_CLIENT.get_object(Bucket=bucket, Key=key)
    except (BotoCoreError, ClientError) as exc:
        raise RuntimeError(f"Failed to read diff from s3://{bucket}/{key}") from exc

    raw = response["Body"].read().decode("utf-8")
    parsed = json.loads(raw)
    if not isinstance(parsed, dict):
        raise ValueError("S3 diff JSON payload must be an object")
    return parsed


def _write_text_s3(bucket: str, key: str, text: str, content_type: str) -> None:
    """Write text content to S3."""
    try:
        _S3_CLIENT.put_object(
            Bucket=bucket,
            Key=key,
            Body=text.encode("utf-8"),
            ContentType=content_type,
        )
    except (BotoCoreError, ClientError) as exc:
        raise RuntimeError(f"Failed to write triage artifact to s3://{bucket}/{key}") from exc


def _to_markdown(
    table_name: str,
    diff_doc: Mapping[str, Any],
    triage: Mapping[str, Any],
    context: Mapping[str, Any],
) -> str:
    """Render a compact markdown artifact for human review."""
    lines = [
        f"# Drift Triage: {table_name}",
        "",
        f"- Risk level: **{triage['risk_level']}**",
        f"- Diff severity: `{diff_doc.get('overall_severity', 'SAFE')}`",
        f"- Owner: `{context.get('owner', 'data-platform')}`",
        f"- Tier: `{context.get('tier', 'silver')}`",
        f"- Sensitivity: `{context.get('sensitivity', 'internal')}`",
        "",
        "## Summary",
        str(triage["summary"]),
        "",
        "## Recommended Actions",
    ]

    for index, action in enumerate(triage["recommended_actions"], start=1):
        lines.append(f"{index}. {action}")

    lines.extend(["", "## Notifications"])
    for item in triage["notifications"]:
        lines.append(f"- `{item['team']}`: {item['reason']}")

    return "\n".join(lines) + "\n"


def run_local(
    diff_path: str,
    table_name: Optional[str],
    registry_path: Optional[str] = None,
    provider: Optional[LLMProvider] = None,
) -> Dict[str, Any]:
    """Run triage locally and write *.triage.json / *.triage.md outputs."""
    in_path = Path(diff_path)
    with in_path.open("r", encoding="utf-8") as handle:
        envelope = json.load(handle)

    registry = _load_context_registry(registry_path)
    resolved_table = _derive_table_name(envelope, table_name)
    llm_provider = provider or get_provider_from_env()

    triage = triage_diff(
        diff_envelope=envelope,
        table_name=resolved_table,
        provider=llm_provider,
        registry=registry,
    )

    context = _table_context(registry, resolved_table)
    diff_doc = _extract_diff(envelope)

    triage_json_path, triage_md_path = _triage_output_paths(in_path)
    triage_json_path.write_text(json.dumps(triage, indent=2) + "\n", encoding="utf-8")
    triage_md_path.write_text(
        _to_markdown(
            table_name=resolved_table,
            diff_doc=diff_doc,
            triage=triage,
            context=context,
        ),
        encoding="utf-8",
    )

    return {
        "table": resolved_table,
        "risk_level": triage["risk_level"],
        "outputs": {
            "triage_json": str(triage_json_path),
            "triage_md": str(triage_md_path),
        },
    }


def lambda_handler(event: Any, _context: Any) -> Dict[str, Any]:
    """Lambda entry point.

    Supported event formats:
    - {"diff": { ... }, "table": "transactions"}
    - {"diff_path": "/tmp/run.diff.json", "table": "transactions"}
    """
    try:
        if not isinstance(event, Mapping):
            return {"statusCode": 400, "error": "Event must be a JSON object."}

        registry = _load_context_registry(event.get("registry_path"))
        provider = get_provider_from_env()

        if isinstance(event.get("diff"), Mapping):
            envelope = event["diff"]
            table_name = _derive_table_name(envelope, event.get("table"))
            triage = triage_diff(
                diff_envelope=envelope,
                table_name=table_name,
                provider=provider,
                registry=registry,
            )
            return {"statusCode": 200, "table": table_name, "triage": triage}

        if isinstance(event.get("diff_s3"), Mapping):
            diff_s3 = event["diff_s3"]
            in_bucket = str(diff_s3.get("bucket", "")).strip()
            in_key = str(diff_s3.get("key", "")).strip()
            if not in_bucket or not in_key:
                return {
                    "statusCode": 400,
                    "error": "Event diff_s3 must include non-empty 'bucket' and 'key'.",
                }

            envelope = _read_json_s3(in_bucket, in_key)
            table_name = _derive_table_name(envelope, event.get("table"))
            triage = triage_diff(
                diff_envelope=envelope,
                table_name=table_name,
                provider=provider,
                registry=registry,
            )

            out_bucket = str(event.get("output_bucket") or in_bucket).strip()
            triage_json_key, triage_md_key = _triage_s3_output_keys(in_key)
            context = _table_context(registry, table_name)
            diff_doc = _extract_diff(envelope)

            _write_text_s3(
                out_bucket,
                triage_json_key,
                json.dumps(triage, indent=2) + "\n",
                "application/json; charset=utf-8",
            )
            _write_text_s3(
                out_bucket,
                triage_md_key,
                _to_markdown(
                    table_name=table_name,
                    diff_doc=diff_doc,
                    triage=triage,
                    context=context,
                ),
                "text/markdown; charset=utf-8",
            )

            return {
                "statusCode": 200,
                "table": table_name,
                "risk_level": triage["risk_level"],
                "outputs": {
                    "triage_json": {"bucket": out_bucket, "key": triage_json_key},
                    "triage_md": {"bucket": out_bucket, "key": triage_md_key},
                },
            }

        diff_path = event.get("diff_path")
        if isinstance(diff_path, str) and diff_path.strip():
            result = run_local(
                diff_path=diff_path,
                table_name=event.get("table"),
                registry_path=event.get("registry_path"),
                provider=provider,
            )
            return {"statusCode": 200, **result}

        return {
            "statusCode": 400,
            "error": "Event must include either 'diff' (object) or 'diff_path' (string).",
        }
    except Exception as exc:
        return {"statusCode": 500, "error": f"{type(exc).__name__}: {exc}"}


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run drift triage agent locally.")
    parser.add_argument("--diff", required=True, help="Path to detector diff JSON")
    parser.add_argument("--table", required=True, help="Table name to triage")
    parser.add_argument(
        "--registry",
        required=False,
        default=None,
        help="Optional path to context_registry.yaml",
    )
    return parser.parse_args()


def main() -> None:
    """CLI entry point.

    Example:
    python -m triage_agent.handler --diff path/to/diff.json --table transactions
    """
    args = _parse_args()
    result = run_local(diff_path=args.diff, table_name=args.table, registry_path=args.registry)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
