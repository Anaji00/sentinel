"""
services/alert-manager/formatters/telegram.py

Formats a CorrelationCluster, Scenario, or IntelBrief into a Telegram message.
Uses MarkdownV2 formatting.
"""

import re
from typing import Mapping, Optional

from shared.models import CorrelationCluster, Scenario
from shared.utils import alert_read, scenario_wording as sw
from shared.utils.alert_record import Line, as_lines as record_lines
from shared.utils.alert_wording import direction_note, shown


def _escape(text: str) -> str:
    """Escape special chars for Telegram MarkdownV2 plain text."""
    special = r"_*[]()~`>#+-=|{}.!\\"
    return re.sub(f"([{re.escape(special)}])", r"\\\1", str(text))

def _escape_code(text: str) -> str:
    """
    Escape ONLY backtick and backslash for text enclosed in code spans `...`
    per official Telegram Bot API MarkdownV2 specification.
    """
    return str(text).replace("\\", "\\\\").replace("`", "\\`")

def format_correlation(cluster: CorrelationCluster, record: Optional[Mapping[str, Line]] = None) -> str:
    """Format a CorrelationCluster as a Telegram alert message, with what this kind of alert has done before when `record` is given."""
    tier = cluster.alert_tier.name


    anomaly_str = ""
    for tag in cluster.tags:
        if tag.startswith("trigger_anomaly_"):
            anomaly_str = tag.replace("trigger_anomaly_", "")
            break

    anomaly_suffix = f" \\(Anomaly: {_escape(anomaly_str)}\\)" if anomaly_str else ""

    mine = (getattr(cluster, "metrics_summary", None) or {}).get("paper_book") or {}
    held = "; ".join(f"{side} {', '.join(mine[side][:8])}" for side in ("long", "short") if mine.get(side))

    reading = (getattr(cluster, "metrics_summary", None) or {}).get(alert_read.METRIC_KEY)

    lines = [
        f"*\\[{_escape(tier)}\\] {_escape(shown(cluster.rule_name))}*{anomaly_suffix}",
        "",
        *([_escape(f"In the paper book: {held}."), ""] if held else []),
        _escape(shown(cluster.description)),
        "",
        *([*(_escape(line) for line in alert_read.as_lines(reading)), ""] if reading else []),
        *([_escape(direction_note(cluster.rule_name)), ""] if direction_note(cluster.rule_name) else []),
        *([*(_escape(line) for line in record_lines(record)), ""] if record else []),
        f"Tags: `{_escape_code(', '.join(cluster.tags[:6]))}`",
        f"Time: {_escape(cluster.detected_at.strftime('%Y-%m-%d %H:%M UTC'))}",
        f"ID: `{_escape_code(cluster.correlation_id[:8])}`",
    ]

    if cluster.entity_ids:
        lines.append(f"Entities: `{_escape_code(', '.join(cluster.entity_ids[:3]))}`")

    return "\n".join(lines)

def format_scenario(scenario: Scenario) -> str:
    """Format a Scenario as a Telegram intelligence briefing."""
    lines = [
        "*Assessment*",
        "",
        f"*{_escape(scenario.headline)}*",
        "",
        _escape(scenario.significance),
        "",
        f"*{_escape(sw.estimate(scenario.confidence_overall))}*",
        _escape(scenario.confidence_rationale),
        "",
    ]

    for i, h in enumerate(scenario.hypotheses[:3], 1):
        if isinstance(h, dict):
            label       = h.get("label", f"Scenario {i}")
            probability = h.get("probability")
            mechanism   = h.get("mechanism", "")
        else:
            label       = getattr(h, "label", f"Scenario {i}")
            probability = getattr(h, "probability", None)
            mechanism   = getattr(h, "mechanism", "")
        # Truncate mechanism to 150 chars to avoid 4096-char Telegram limit overflow
        truncated_mechanism = mechanism[:150] + "..." if len(mechanism) > 150 else mechanism
        lines += [
            f"*{i}\\. {_escape(label)} \\({_escape(sw.weight(probability))}\\)*",
            _escape(truncated_mechanism),
            "",
        ]

    if scenario.recommended_monitoring:
        lines.append("*Monitor:*")
        for item in scenario.recommended_monitoring[:5]:
            lines.append(f"• {_escape(item)}")

    return "\n".join(lines)

def format_intel_brief(brief: dict) -> str:
    """Format an IntelBrief payload as a Telegram alert message."""
    brief = brief if isinstance(brief, dict) else {}
    b = brief.get("brief") if isinstance(brief.get("brief"), dict) else {}
    headline = b.get("headline_summary") or "Intel Brief"
    severity = brief.get("computed_severity")
    if severity is None:
        severity = b.get("severity", 3)
    if severity is None:
        severity = 3
    agent_name = brief.get("agent") or "news_intel"

    lines = [
        f"*Brief \\(Severity: {_escape(severity)}/5\\)*",
        f"Analyst: `{_escape_code(agent_name)}`",
        "",
        f"*{_escape(headline)}*",
        "",
        f"*Catalyst:* {_escape(b.get('catalyst_type') or 'unknown')}",
        f"*Region:* {_escape(b.get('geopolitical_theater') or 'unknown')}",
        "",
    ]

    hotspots = [str(x) for x in (b.get("geographic_hotspots") or []) if x is not None]
    if hotspots:
        lines.append(f"*Hotspots:* {_escape(', '.join(hotspots))}")
    instruments = [str(x) for x in (b.get("financial_instruments_affected") or []) if x is not None]
    if instruments:
        lines.append(f"*Affected Assets:* `{_escape_code(', '.join(instruments))}`")

    entities = [ent for ent in (b.get("entities") or [])[:4] if isinstance(ent, dict)]
    if entities:
        lines.append("")
        lines.append("*Key Entities:*")
        for ent in entities:
            threat_str = " \\(Threat Actor\\)" if ent.get("is_threat_actor") else ""
            lines.append(f"• {_escape(ent.get('name'))} \\({_escape(ent.get('type'))}\\){threat_str}")

    monitoring = [str(item) for item in (b.get("recommended_monitoring") or [])[:3] if item is not None]
    if monitoring:
        lines.append("")
        lines.append("*Recommended Monitoring:*")
        for item in monitoring:
            lines.append(f"• {_escape(item)}")

    return "\n".join(lines)
