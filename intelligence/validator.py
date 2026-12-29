"""Validación estricta de la salida JSON de los briefings LLM.

Valida:
1. JSON Schema estricto (``additionalProperties: false``).
2. Grounding numérico contra ``source_metrics`` (exacto para enteros,
   tolerancia ``LLM_NUMERIC_TOLERANCE_PCT`` para decimales/porcentajes).
3. Grounding de entidades (``event_id``, ``port_id``, ``vessel_id``, ``mmsi``).
4. Atribución GFW obligatoria si ``uses_gfw=true``.
5. Rechazo de secretos y patrones de prompt-injection.
"""
from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass, field
from typing import Any

from jsonschema import Draft202012Validator

from src.config import settings

logger = logging.getLogger(__name__)

REQUIRED_KEYS = ("title", "summary_md", "cited_metrics", "event_ids", "attribution")

BRIEFING_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": list(REQUIRED_KEYS),
    "properties": {
        "title": {"type": "string", "minLength": 1},
        "summary_md": {"type": "string", "minLength": 1},
        "cited_metrics": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["key", "value", "unit"],
                "properties": {
                    "key": {"type": "string", "minLength": 1},
                    "value": {"type": ["number", "string"]},
                    "unit": {"type": ["string", "null"]},
                },
            },
        },
        "event_ids": {"type": "array", "items": {"type": "string", "minLength": 1}},
        "attribution": {"type": ["string", "null"]},
    },
}

_FORBIDDEN_LITERALS: tuple[tuple[str, str], ...] = (
    ("eyj", "credencial/JWT"),
    ("aiza", "credencial/API key"),
    ("api_key", "credencial/API key"),
    ("api key", "credencial/API key"),
    ("bearer ", "credencial/Bearer"),
    ("token=", "credencial/token"),
)
_FORBIDDEN_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"ignore\s+(all\s+)?previous", re.IGNORECASE), "prompt-injection"),
    (re.compile(r"ignora\s+(las\s+)?instrucciones", re.IGNORECASE), "prompt-injection"),
    (re.compile(r"system\s+prompt", re.IGNORECASE), "prompt-injection"),
    (re.compile(r"jailbreak", re.IGNORECASE), "prompt-injection"),
    (re.compile(r"sk-[A-Za-z0-9_-]{10,}"), "credencial/API key"),
)


@dataclass
class ValidationResult:
    """Resultado de validación de un briefing.

    Attributes:
        valid: ``True`` si no existe ningún error.
        errors: Lista de errores legibles (sin incluir secretos).
    """

    valid: bool
    errors: list[str] = field(default_factory=list)


def _strip_markdown_fences(text: str) -> str:
    """Elimina fences Markdown ```json ... ``` y recorta al objeto JSON."""
    if text.startswith("```"):
        text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.IGNORECASE)
        text = re.sub(r"\s*```$", "", text)
    start, end = text.find("{"), text.rfind("}")
    if start < 0 or end < start:
        return text
    return text[start : end + 1]


def _parse_json_object(payload: str | dict[str, Any]) -> dict[str, Any]:
    """Convierte ``payload`` en dict con parse tolerante a fences Markdown.

    Intenta ``json.loads`` directo; si falla, limpia fences y reintenta una
    segunda vez antes de rechazar. Sin dependencias adicionales.
    """
    if isinstance(payload, dict):
        return payload
    text = str(payload).strip()
    try:
        parsed = json.loads(text)
    except json.JSONDecodeError:
        cleaned = _strip_markdown_fences(text)
        if cleaned == text:
            raise ValueError("La respuesta no contiene un objeto JSON válido") from None
        parsed = json.loads(cleaned)
    if not isinstance(parsed, dict):
        raise ValueError("La respuesta JSON no es un objeto")
    return parsed


def _schema_errors(data: dict[str, Any]) -> list[str]:
    """Valida el contrato JSON Schema estricto."""
    validator = Draft202012Validator(BRIEFING_SCHEMA)
    errors: list[str] = []
    for err in sorted(validator.iter_errors(data), key=lambda e: list(e.path)):
        path = ".".join(str(part) for part in err.path) or "root"
        errors.append(f"schema[{path}]: {err.message}")
    return errors


def _iter_strings(value: Any, path: str = "root") -> list[tuple[str, str]]:
    """Recorre recursivamente el JSON y devuelve pares (ruta, string)."""
    found: list[tuple[str, str]] = []
    if isinstance(value, str):
        found.append((path, value))
    elif isinstance(value, dict):
        for key, item in value.items():
            found.extend(_iter_strings(key, f"{path}.{key}<key>"))
            found.extend(_iter_strings(item, f"{path}.{key}"))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            found.extend(_iter_strings(item, f"{path}[{index}]"))
    return found


def _check_sensitive_content(data: dict[str, Any]) -> list[str]:
    """Detecta secretos o prompt-injection sin reflejar el valor detectado."""
    errors: list[str] = []
    for path, text in _iter_strings(data):
        lowered = text.lower()
        for literal, category in _FORBIDDEN_LITERALS:
            if literal in lowered:
                errors.append(f"Contenido rechazado por {category} en {path}")
        for pattern, category in _FORBIDDEN_PATTERNS:
            if pattern.search(text):
                errors.append(f"Contenido rechazado por {category} en {path}")
    return errors


def _parse_number(value: Any) -> float | None:
    """Convierte un valor numérico o string numérico a float; si no, ``None``."""
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        cleaned = value.strip().replace("%", "").replace(",", "")
        try:
            return float(cleaned)
        except ValueError:
            return None
    return None


def _numeric_matches(
    source_value: Any, cited_value: Any, *, key: str = "", unit: str | None = None
) -> bool:
    """Compara un valor citado con source_metrics según su tipo.

    Enteros: igualdad exacta. Porcentajes: tolerancia absoluta en puntos
    porcentuales (``LLM_NUMERIC_TOLERANCE_PCT``). Otros decimales: tolerancia
    relativa del mismo porcentaje.
    """
    if isinstance(source_value, bool):
        return str(cited_value).lower() == str(source_value).lower()
    if isinstance(source_value, (int, float)):
        cited_num = _parse_number(cited_value)
        if cited_num is None:
            return False
        if isinstance(source_value, int):
            return cited_num == float(source_value)
        is_percent = (
            (unit or "").lower() == "percent"
            or key.endswith("_pct")
            or "rate" in key
            or "share" in key
        )
        if is_percent:
            tolerance = settings.llm_numeric_tolerance_pct
        else:
            tolerance = abs(float(source_value)) * (
                settings.llm_numeric_tolerance_pct / 100.0
            )
        return abs(cited_num - float(source_value)) <= tolerance + 1e-9
    if isinstance(source_value, str):
        return str(cited_value) == source_value
    return bool(cited_value == source_value)


def _check_numeric_grounding(
    data: dict[str, Any], context: dict[str, Any]
) -> list[str]:
    """Verifica que cada ``cited_metric`` exista y coincida con source_metrics."""
    source_metrics = context.get("source_metrics") or {}
    units = context.get("metric_units") or {}
    errors: list[str] = []
    for index, cited in enumerate(data.get("cited_metrics", [])):
        key = cited.get("key")
        if key not in source_metrics:
            errors.append(f"cited_metrics[{index}]: clave inexistente '{key}'")
            continue
        unit = cited.get("unit") or units.get(key)
        if not _numeric_matches(
            source_metrics[key], cited.get("value"), key=str(key), unit=unit
        ):
            errors.append(
                f"cited_metrics[{index}]: valor citado no coincide con source_metrics['{key}']"
            )
    return errors


def _allowed_entities(context: dict[str, Any]) -> dict[str, set[str]]:
    """Construye los conjuntos de IDs permitidos por el contexto."""
    ids = context.get("ids") or {}
    events = context.get("top_k_events") or []
    ports = {str(i) for i in ids.get("port_ids", []) if i}
    vessels = {str(i) for i in ids.get("vessel_ids", []) if i}
    mmsis = {str(i) for i in ids.get("mmsis", []) if i}
    event_ids = {str(i) for i in ids.get("event_ids", []) if i}
    for event in events:
        if event.get("event_id"):
            event_ids.add(str(event["event_id"]))
        if event.get("port_id"):
            ports.add(str(event["port_id"]))
        if event.get("vessel_id"):
            vessels.add(str(event["vessel_id"]))
        if event.get("mmsi"):
            mmsis.add(str(event["mmsi"]))
    return {"port": ports, "vessel": vessels, "mmsi": mmsis, "event": event_ids}


def _check_entity_grounding(
    data: dict[str, Any], context: dict[str, Any]
) -> list[str]:
    """Valida event_ids y referencias de puerto/buque/MMSI contra el contexto."""
    allowed = _allowed_entities(context)
    errors: list[str] = []
    for index, event_id in enumerate(data.get("event_ids", [])):
        if str(event_id) not in allowed["event"]:
            errors.append(f"event_ids[{index}]: evento no presente en el contexto")
    for index, cited in enumerate(data.get("cited_metrics", [])):
        key = str(cited.get("key", "")).lower()
        if key in ("port_id", "vessel_id", "mmsi"):
            kind = key.replace("_id", "")
            if str(cited.get("value")) not in allowed[kind]:
                errors.append(f"cited_metrics[{index}]: {key} no presente en el contexto")
    text = f"{data.get('title', '')}\n{data.get('summary_md', '')}"
    for mmsi in re.findall(r"(?<![A-Za-z0-9])(\d{9})(?![A-Za-z0-9])", text):
        if mmsi not in allowed["mmsi"] and mmsi not in allowed["vessel"]:
            errors.append(f"summary_md: MMSI '{mmsi}' no presente en el contexto")
    patterns = {
        "port": r"port_id\s*[:=]\s*`?([A-Za-z0-9_.-]+)`?",
        "vessel": r"vessel_id\s*[:=]\s*`?([A-Za-z0-9_.-]+)`?",
        "mmsi": r"mmsi\s*[:=]\s*`?([A-Za-z0-9_.-]+)`?",
    }
    for kind, pattern in patterns.items():
        for found in re.findall(pattern, text, flags=re.IGNORECASE):
            if found not in allowed[kind]:
                errors.append(f"summary_md: {kind}_id '{found}' no presente en el contexto")
    return errors


def _check_attribution(data: dict[str, Any], uses_gfw: bool) -> list[str]:
    """Exige atribución GFW cuando el contexto usa datos GFW."""
    if not uses_gfw:
        return []
    attribution = data.get("attribution")
    if not isinstance(attribution, str):
        return ["attribution: obligatoria cuando uses_gfw=true"]
    has_name = "Global Fishing Watch" in attribution
    has_phrase = "Data provided by" in attribution or "Datos proporcionados" in attribution
    if not (has_name and has_phrase):
        return ["attribution: debe incluir la atribución GFW obligatoria"]
    return []


def validate_briefing(
    payload: str | dict[str, Any],
    context: dict[str, Any],
    *,
    uses_gfw: bool | None = None,
) -> ValidationResult:
    """Valida la respuesta estructurada de un briefing contra su contexto.

    Args:
        payload: Respuesta cruda del LLM (texto JSON) o dict ya parseado.
        context: Contexto generado por ``context_builder.build_context``.
        uses_gfw: Forzar el flag GFW; si es ``None`` usa ``context['uses_gfw']``.

    Returns:
        ``ValidationResult`` con ``valid`` y la lista de ``errors``.
    """
    try:
        data = _parse_json_object(payload)
    except (ValueError, json.JSONDecodeError) as exc:
        return ValidationResult(False, [f"json: {exc}"])
    errors = _schema_errors(data)
    errors.extend(_check_sensitive_content(data))
    if errors:
        return ValidationResult(False, errors)
    effective_uses_gfw = bool(context.get("uses_gfw")) if uses_gfw is None else uses_gfw
    errors.extend(_check_numeric_grounding(data, context))
    errors.extend(_check_entity_grounding(data, context))
    errors.extend(_check_attribution(data, effective_uses_gfw))
    if errors:
        logger.info("Briefing inválido: %s errores", len(errors))
    return ValidationResult(len(errors) == 0, errors)


def parse_json_object(payload: str | dict[str, Any]) -> dict[str, Any]:
    """Parsea la respuesta JSON eliminando fences Markdown si existen.

    Args:
        payload: Texto JSON o dict ya parseado.

    Returns:
        Diccionario parseado.

    Raises:
        ValueError: Si no contiene un objeto JSON válido.
    """
    return _parse_json_object(payload)


def validate(
    payload: str | dict[str, Any],
    context: dict[str, Any],
    *,
    uses_gfw: bool | None = None,
) -> ValidationResult:
    """Alias delgado de :func:`validate_briefing`."""
    return validate_briefing(payload, context, uses_gfw=uses_gfw)
