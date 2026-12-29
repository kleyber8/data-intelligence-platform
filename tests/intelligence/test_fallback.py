"""T6: fallback determinista y estado validated_fallback."""
from __future__ import annotations

from typing import Any

from intelligence.fallback import generate_fallback
from intelligence.service import _fallback_outcome
from intelligence.validator import validate_briefing


def test_t6_fallback_determinista_y_estado(context: dict[str, Any]) -> None:
    """Mismo contexto -> mismo JSON; _fallback_outcome -> validated_fallback."""
    first = generate_fallback("daily_ops", context)
    second = generate_fallback("daily_ops", context)
    assert first == second
    assert set(first) == {"title", "summary_md", "cited_metrics", "event_ids", "attribution"}
    assert validate_briefing(first, context).valid, validate_briefing(first, context).errors

    structured, status, model, provider, errors = _fallback_outcome(
        "daily_ops", context, ["503 de Gemini", "401 GLM"]
    )
    assert structured == first
    assert status == "validated_fallback"
    assert model == "deterministic-fallback"
    assert provider == "fallback"
    assert errors == ["503 de Gemini", "401 GLM"]

    # Sin errores previos no se inventa un array de validation_errors.
    _, status_ok, _, _, errors_ok = _fallback_outcome("daily_ops", context, [])
    assert status_ok == "validated_fallback"
    assert errors_ok is None
