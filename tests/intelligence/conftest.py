"""Fixtures compartidas para los tests QA de la Fase 10.

El contexto es sintético (sin BD, sin red) y replica la forma producida por
``intelligence.context_builder.build_context``. No contiene secretos.
"""
from __future__ import annotations

from typing import Any

import pytest

from intelligence.context_builder import gfw_attribution_text


def make_context(
    uses_gfw: bool = True,
    *,
    port_id: str = "bayfield-usbfi",
    mmsi: str = "123456789",
    event_id: str = "ev-1",
) -> dict[str, Any]:
    """Contexto determinista y trazable para validar el contrato del briefing."""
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
            "port_ids": [port_id],
            "vessel_ids": [mmsi],
            "mmsis": [mmsi],
            "event_ids": [event_id],
        },
        "top_k_events": [
            {
                "event_id": event_id,
                "event_type": "congestion_high",
                "severity": "critical",
                "port_id": port_id,
                "vessel_id": None,
                "mmsi": None,
                "occurred_at": "2026-09-30T01:00:00+00:00",
                "source": "noaa",
            }
        ],
        "uses_gfw": uses_gfw,
        "attribution": gfw_attribution_text() if uses_gfw else None,
    }


@pytest.fixture
def context() -> dict[str, Any]:
    return make_context()


@pytest.fixture
def context_no_gfw() -> dict[str, Any]:
    return make_context(uses_gfw=False)
