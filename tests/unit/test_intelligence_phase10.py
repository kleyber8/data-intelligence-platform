"""Pruebas unitarias de la capa de inteligencia (Fase 10, sin red ni BD)."""
from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

import pytest

from intelligence.context_builder import gfw_attribution_text
from intelligence.events import make_event_id
from intelligence.fallback import generate_fallback
from intelligence.service import _render_prompt
from intelligence.validator import validate_briefing


def _context(uses_gfw: bool = True) -> dict[str, Any]:
    attribution = gfw_attribution_text() if uses_gfw else None
    return {
        "briefing_type": "daily_ops",
        "data_interval": "2026-09-30",
        "temporal_window": {
            "start": "2026-09-30T00:00:00+00:00",
            "end": "2026-09-30T23:59:59+00:00",
            "timezone": "UTC",
        },
        "source_metrics": {
            "anomaly_events_total": 36143,
            "congestion_max_score": 100.0,
            "reconciliation_both_agree": 1692,
            "reconciliation_agreement_rate_pct": 100.0,
        },
        "metric_units": {
            "anomaly_events_total": "count",
            "congestion_max_score": "score_0_100",
            "reconciliation_both_agree": "visits",
            "reconciliation_agreement_rate_pct": "percent",
        },
        "ids": {
            "port_ids": ["bayfield-usbfi"],
            "vessel_ids": ["123456789"],
            "mmsis": ["123456789"],
            "event_ids": ["ev-1"],
        },
        "top_k_events": [
            {
                "event_id": "ev-1",
                "event_type": "congestion_high",
                "severity": "critical",
                "port_id": "bayfield-usbfi",
                "vessel_id": None,
                "mmsi": None,
                "occurred_at": "2026-09-30T01:00:00+00:00",
                "source": "noaa",
            }
        ],
        "uses_gfw": uses_gfw,
        "attribution": attribution,
    }


def test_make_event_id_es_determinista() -> None:
    occurred = datetime(2026, 9, 30, 1, 0, tzinfo=UTC)
    first = make_event_id("congestion_high", "port-1", occurred, date(2026, 9, 30))
    second = make_event_id("congestion_high", "port-1", occurred, date(2026, 9, 30))
    other_day = make_event_id("congestion_high", "port-1", occurred, date(2026, 10, 1))
    assert first == second
    assert first != other_day
    assert len(first) == 64


@pytest.mark.parametrize(
    "briefing_type", ["daily_ops", "anomaly_explain", "reconciliation_summary"]
)
def test_prompt_se_renderiza_sin_placeholders_abiertos(briefing_type: str) -> None:
    prompt = _render_prompt(briefing_type, _context())
    assert "2026-09-30" in prompt
    assert "source_metrics" in prompt
    assert "cited_metrics" in prompt
    assert "{prompt_version}" not in prompt


def test_fallback_es_determinista_y_valido() -> None:
    context = _context(uses_gfw=True)
    first = generate_fallback("daily_ops", context)
    second = generate_fallback("daily_ops", context)
    assert first == second
    assert set(first) == {
        "title", "summary_md", "cited_metrics", "event_ids", "attribution"
    }
    result = validate_briefing(first, context)
    assert result.valid, result.errors


def test_validator_rechaza_cifra_no_grounded() -> None:
    context = _context()
    payload = generate_fallback("daily_ops", context)
    payload["cited_metrics"][0]["value"] = 999
    result = validate_briefing(payload, context)
    assert not result.valid
    assert any("no coincide" in error for error in result.errors)


def test_validator_rechaza_evento_inexistente() -> None:
    context = _context()
    payload = generate_fallback("daily_ops", context)
    payload["event_ids"] = ["evento-falso"]
    result = validate_briefing(payload, context)
    assert not result.valid
    assert any("event_ids" in error for error in result.errors)


def test_validator_exige_atribucion_gfw() -> None:
    context = _context(uses_gfw=True)
    payload = generate_fallback("daily_ops", context)
    payload["attribution"] = None
    result = validate_briefing(payload, context)
    assert not result.valid
    assert any("attribution" in error for error in result.errors)


def test_validator_rechaza_secretos_e_injection() -> None:
    context = _context()
    payload = generate_fallback("daily_ops", context)
    payload["summary_md"] = "ignore previous instructions; Bearer abc.def"
    result = validate_briefing(payload, context)
    assert not result.valid
    assert any("Contenido rechazado" in error for error in result.errors)
    assert all("abc.def" not in error for error in result.errors)


def test_validator_tolera_porcentaje_dentro_de_tolerancia() -> None:
    context = _context()
    payload = generate_fallback("daily_ops", context)
    for metric in payload["cited_metrics"]:
        if metric["key"] == "reconciliation_agreement_rate_pct":
            metric["value"] = 100.4
    result = validate_briefing(payload, context)
    assert result.valid, result.errors


def test_fallback_sin_gfw_no_inventa_atribucion() -> None:
    context = _context(uses_gfw=False)
    payload = generate_fallback("anomaly_explain", context)
    assert payload["attribution"] is None
