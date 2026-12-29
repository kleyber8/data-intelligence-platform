"""T7: structured output de Gemini, parse tolerante y reintento -> fallback."""
from __future__ import annotations

import json
from typing import Any
from unittest.mock import patch

from intelligence.llm_client import LLMResponse, _gemini_config
from intelligence.service import _generate_structured
from intelligence.validator import BRIEFING_SCHEMA, parse_json_object, validate_briefing


def test_t7_gemini_structured_output_config() -> None:
    """La configuración de Gemini fija response_json_schema del contrato canónico."""
    from google.genai import types as genai_types

    config = _gemini_config(genai_types)
    assert config.response_mime_type == "application/json"
    assert set(config.response_json_schema["properties"]) == set(BRIEFING_SCHEMA["properties"])
    assert config.response_json_schema["required"] == BRIEFING_SCHEMA["required"]
    assert config.response_json_schema["additionalProperties"] is False


def test_t7_parse_tolerante_fences_y_texto_previo() -> None:
    """El parse tolera fences ```json y texto previo antes del objeto."""
    payload = {
        "title": "Prueba",
        "summary_md": "Resumen",
        "cited_metrics": [],
        "event_ids": [],
        "attribution": None,
    }
    raw = "```json\n" + json.dumps(payload, ensure_ascii=False) + "\n```"
    assert parse_json_object(raw) == payload
    assert parse_json_object("Respuesta:\n" + raw) == payload


def test_t7_comillas_sin_escapar_rechazo_y_fallback(context: dict[str, Any]) -> None:
    """JSON mal formado con comillas sin escapar -> rechazo -> reintento -> fallback."""
    malformed = (
        '{"title": "Informe", "summary_md": "Puerto "Rotterdam" con tráfico", '
        '"cited_metrics": [], "event_ids": [], "attribution": null}'
    )
    result = validate_briefing(malformed, context)
    assert not result.valid
    assert any(error.startswith("json:") for error in result.errors)

    response = LLMResponse(
        text=malformed, provider="gemini", model="gemini-3.5-flash-lite", status="ok"
    )
    with patch("intelligence.service.LLMClient") as client_cls:
        client_cls.return_value.generate.return_value = response
        structured, status, model, provider, errors = _generate_structured(
            "daily_ops", context, "source_hash_test"
        )
    assert status == "validated_fallback"
    assert provider == "fallback"
    assert model == "deterministic-fallback"
    assert validate_briefing(structured, context).valid
    assert client_cls.return_value.generate.call_count == 2
    assert errors
