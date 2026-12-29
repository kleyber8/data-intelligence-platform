"""Cliente LLM con proveedor primario Gemini y fallback GLM-4.7-Flash.

Características:
- Interfaz común ``generate(prompt, *, briefing_type) -> LLMResponse``.
- Timeout estricto, un reintento con backoff y respeto de ``Retry-After``.
- Circuit breaker por proveedor.
- Caché en ``metadata.llm_cache`` por sha256(prompt_version|briefing_type|source_hash).
- Auditoría de cada llamada en ``metadata.llm_runs``.
- Logging y excepciones sanitizadas: las API keys se enmascaran como
  ``***REDACTED***`` y nunca se registran.
"""
from __future__ import annotations

import hashlib
import logging
import re
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from intelligence.db import get_engine
from intelligence.validator import BRIEFING_SCHEMA
from src.config import settings

logger = logging.getLogger(__name__)

PROMPT_VERSION = "v2"
SUPPORTED_PROVIDERS = ("gemini", "glm")
REDACTED = "***REDACTED***"

_REDACT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"AIza[0-9A-Za-z_\-]{10,}"), REDACTED),
    (re.compile(r"eyJ[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]+\.[A-Za-z0-9_\-]*"), REDACTED),
    (re.compile(r"(?i)(Bearer\s+)[A-Za-z0-9._\-]+"), r"\1" + REDACTED),
    (re.compile(r"(?i)((?:api[_-]?key|token|password)\s*[=:]\s*)[^\s&\"']+"), r"\1" + REDACTED),
    (re.compile(r"(?i)(zai|gemini)[_-]?(?:api[_-]?)?key\s*[=:]\s*\S+"), REDACTED),
)


class LLMError(RuntimeError):
    """Error base de la capa LLM."""


class LLMUnavailableError(LLMError):
    """Ningún proveedor LLM pudo responder (para que el servicio use fallback)."""


class LLMProviderError(LLMError):
    """Fallo interno de un proveedor concreto, ya sanitizado."""

    def __init__(
        self,
        provider: str,
        message: str,
        *,
        retryable: bool = True,
        retry_after: float | None = None,
        status: str = "error",
    ) -> None:
        super().__init__(_redact(f"{provider}: {message}"))
        self.provider = provider
        self.retryable = retryable
        self.retry_after = retry_after
        self.status = status


@dataclass
class LLMResponse:
    """Respuesta normalizada de un proveedor LLM."""

    text: str
    provider: str
    model: str
    input_tokens: int = 0
    output_tokens: int = 0
    cost_estimate: float = 0.0
    latency_ms: int = 0
    status: str = "ok"
    cached_briefing_id: str | None = None


def _redact(value: str) -> str:
    """Enmascara secretos conocidos y patrones de credenciales en un texto."""
    result = str(value)
    for secret in (settings.gemini_api_key, settings.zai_api_key):
        if secret:
            result = result.replace(secret, REDACTED)
    for pattern, replacement in _REDACT_PATTERNS:
        result = pattern.sub(replacement, result)
    return result


def _estimate_cost(input_tokens: int, output_tokens: int) -> float:
    """Estima el coste en USD usando tarifas configurables (default 0)."""
    cost = (
        input_tokens / 1_000_000 * settings.llm_input_cost_per_1m_usd
        + output_tokens / 1_000_000 * settings.llm_output_cost_per_1m_usd
    )
    return round(cost, 8)


def compute_cache_key(prompt_version: str, briefing_type: str, source_hash: str) -> str:
    """Calcula ``sha256(prompt_version|briefing_type|source_hash)``."""
    raw = f"{prompt_version}|{briefing_type}|{source_hash}"
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def lookup_cache(cache_key: str) -> dict[str, Any] | None:
    """Lee una entrada vigente de ``metadata.llm_cache``.

    Args:
        cache_key: Clave determinista calculada por :func:`compute_cache_key`.

    Returns:
        Diccionario con la fila de caché o ``None`` si no existe/expiró.
    """
    query = text(
        """
        SELECT cache_key, prompt_version, briefing_type, source_hash,
               briefing_id, created_at, expires_at
        FROM metadata.llm_cache
        WHERE cache_key = :cache_key
          AND (expires_at IS NULL OR expires_at > now())
        """
    )
    try:
        with get_engine().begin() as conn:
            row = conn.execute(query, {"cache_key": cache_key}).mappings().first()
    except SQLAlchemyError as exc:
        logger.warning("Cache lookup falló: %s", _redact(str(exc)))
        return None
    return dict(row) if row else None


def store_cache(
    cache_key: str,
    *,
    prompt_version: str,
    briefing_type: str,
    source_hash: str,
    briefing_id: str | None,
    ttl_hours: int | None = None,
) -> None:
    """Inserta/actualiza una entrada de caché con TTL configurable.

    Args:
        cache_key: Clave determinista del briefing.
        prompt_version: Versión de la plantilla de prompt.
        briefing_type: Tipo de briefing.
        source_hash: Hash del contexto fuente.
        briefing_id: ID del briefing persistido (puede ser ``None``).
        ttl_hours: TTL en horas; si es ``None`` usa ``LLM_CACHE_TTL_HOURS``.
    """
    ttl = ttl_hours if ttl_hours is not None else settings.llm_cache_ttl_hours
    query = text(
        """
        INSERT INTO metadata.llm_cache (
            cache_key, prompt_version, briefing_type, source_hash,
            briefing_id, created_at, expires_at
        ) VALUES (
            :cache_key, :prompt_version, :briefing_type, :source_hash,
            :briefing_id, now(), now() + make_interval(hours => :ttl)
        )
        ON CONFLICT (cache_key) DO UPDATE SET
            briefing_id = EXCLUDED.briefing_id,
            created_at = now(),
            expires_at = EXCLUDED.expires_at
        """
    )
    params = {
        "cache_key": cache_key,
        "prompt_version": prompt_version,
        "briefing_type": briefing_type,
        "source_hash": source_hash,
        "briefing_id": briefing_id,
        "ttl": int(ttl),
    }
    try:
        with get_engine().begin() as conn:
            conn.execute(query, params)
    except SQLAlchemyError as exc:
        logger.warning("No se pudo escribir metadata.llm_cache: %s", _redact(str(exc)))


def _record_llm_run(
    *,
    briefing_type: str,
    provider: str,
    model: str,
    prompt_version: str,
    input_tokens: int,
    output_tokens: int,
    cost_estimate: float,
    latency_ms: int,
    status: str,
    error_message: str | None = None,
) -> None:
    """Registra una llamada LLM en ``metadata.llm_runs`` (sin secretos)."""
    query = text(
        """
        INSERT INTO metadata.llm_runs (
            llm_run_id, briefing_type, provider, model, prompt_version,
            input_tokens, output_tokens, cost_estimate, latency_ms,
            status, error_message
        ) VALUES (
            :llm_run_id, :briefing_type, :provider, :model, :prompt_version,
            :input_tokens, :output_tokens, :cost_estimate, :latency_ms,
            :status, :error_message
        )
        """
    )
    safe_error = _redact(error_message)[:500] if error_message else None
    params = {
        "llm_run_id": uuid.uuid4().hex,
        "briefing_type": briefing_type,
        "provider": provider,
        "model": model,
        "prompt_version": prompt_version,
        "input_tokens": int(input_tokens),
        "output_tokens": int(output_tokens),
        "cost_estimate": float(cost_estimate),
        "latency_ms": int(latency_ms),
        "status": status,
        "error_message": safe_error,
    }
    try:
        with get_engine().begin() as conn:
            conn.execute(query, params)
    except SQLAlchemyError as exc:
        logger.warning("No se pudo registrar metadata.llm_runs: %s", _redact(str(exc)))


def _daily_tokens_used() -> int:
    """Suma tokens (entrada+salida) consumidos hoy en UTC."""
    query = text(
        """
        SELECT COALESCE(SUM(input_tokens + output_tokens), 0)
        FROM metadata.llm_runs
        WHERE (created_at AT TIME ZONE 'UTC')::date = (now() AT TIME ZONE 'UTC')::date
        """
    )
    try:
        with get_engine().begin() as conn:
            return int(conn.execute(query).scalar() or 0)
    except SQLAlchemyError as exc:
        logger.warning("No se pudo consultar presupuesto LLM: %s", _redact(str(exc)))
        return 0


def _error_code(exc: Exception) -> int | None:
    """Extrae un código HTTP de una excepción de SDK o de su mensaje."""
    for attr in ("code", "status_code"):
        value = getattr(exc, attr, None)
        if isinstance(value, int):
            return value
    match = re.search(r"\b(4\d\d|5\d\d)\b", str(exc))
    return int(match.group(1)) if match else None


def _retry_after(exc: Exception) -> float | None:
    """Extrae ``Retry-After`` de la respuesta HTTP o del mensaje de error."""
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    raw = None
    if headers is not None:
        raw = headers.get("retry-after") or headers.get("Retry-After")
    if raw is None:
        match = re.search(r"(?i)retry-after\s*[:=]\s*(\d+(?:\.\d+)?)", str(exc))
        raw = match.group(1) if match else None
    if raw is None:
        return None
    try:
        return max(float(raw), 0.0)
    except (TypeError, ValueError):
        return None


def _classify_exception(exc: Exception) -> tuple[str, bool, float | None]:
    """Clasifica una excepción en (status, retryable, retry_after)."""
    text_lower = str(exc).lower()
    code = _error_code(exc)
    retry_after = _retry_after(exc)
    if code == 429:
        return "rate_limited", True, retry_after
    if code in (400, 401, 403, 404, 422):
        return "client_error", False, None
    if code is not None and code >= 500:
        return "server_error", True, retry_after
    if isinstance(exc, (TimeoutError, OSError)) or "timeout" in text_lower:
        return "timeout", True, None
    if "429" in text_lower or "rate limit" in text_lower or "resource_exhausted" in text_lower:
        return "rate_limited", True, retry_after
    return "error", True, retry_after


class CircuitBreaker:
    """Circuit breaker en memoria por proveedor (fallos consecutivos)."""

    def __init__(self, threshold: int | None = None, cooldown_seconds: int | None = None) -> None:
        self.threshold = threshold or settings.llm_circuit_breaker_threshold
        self.cooldown_seconds = cooldown_seconds or settings.llm_circuit_breaker_cooldown_seconds
        self._failures: dict[str, int] = {}
        self._open_until: dict[str, float] = {}
        self._lock = threading.Lock()

    def is_open(self, provider: str) -> bool:
        """Indica si el proveedor está bloqueado; tras el cooldown lo reabre."""
        now = time.monotonic()
        with self._lock:
            until = self._open_until.get(provider)
            if until is None:
                return False
            if now < until:
                return True
            self._open_until.pop(provider, None)
            self._failures[provider] = 0
            return False

    def record_failure(self, provider: str) -> None:
        """Suma un fallo y abre el circuito al alcanzar el umbral."""
        now = time.monotonic()
        with self._lock:
            failures = self._failures.get(provider, 0) + 1
            self._failures[provider] = failures
            if failures >= self.threshold:
                self._open_until[provider] = now + self.cooldown_seconds

    def record_success(self, provider: str) -> None:
        """Resetea los fallos consecutivos tras una respuesta correcta."""
        with self._lock:
            self._failures[provider] = 0
            self._open_until.pop(provider, None)


def _gemini_json_schema() -> dict[str, Any]:
    """Adapta el contrato canónico a las palabras clave soportadas por Gemini."""
    def _clean(node: Any) -> Any:
        if isinstance(node, dict):
            return {k: _clean(v) for k, v in node.items() if k != "minLength"}
        if isinstance(node, list):
            return [_clean(item) for item in node]
        return node

    return _clean(BRIEFING_SCHEMA)


def _gemini_config(genai_types: Any) -> Any:
    """Construye GenerateContentConfig con structured output nativo.

    Usa ``response_json_schema`` (JSON Schema canónico, soportado por
    ``google-genai`` 2.28) junto con ``response_mime_type='application/json'``.
    Si la versión del SDK no acepta el campo, degrada a solo MIME type.
    """
    kwargs: dict[str, Any] = {
        "temperature": settings.llm_temperature,
        "max_output_tokens": settings.llm_max_tokens,
        "top_k": settings.llm_top_k,
        "response_mime_type": "application/json",
    }
    try:
        return genai_types.GenerateContentConfig(
            response_json_schema=_gemini_json_schema(), **kwargs
        )
    except (TypeError, ValueError):
        logger.warning(
            "SDK google-genai sin soporte de response_json_schema; "
            "se mantiene response_mime_type=application/json"
        )
        return genai_types.GenerateContentConfig(**kwargs)


class LLMClient:
    """Cliente LLM con prioridad de proveedores, caché y auditoría."""

    def __init__(self) -> None:
        self.breaker = CircuitBreaker()

    def _call_gemini(self, prompt: str) -> tuple[str, int, int, str]:
        """Ejecuta una llamada a Gemini vía ``google-genai``."""
        api_key = (settings.gemini_api_key or "").strip()
        if not api_key:
            raise LLMProviderError(
                "gemini", "GEMINI_API_KEY no configurada", retryable=False,
                status="missing_credentials",
            )
        try:
            from google import genai
            from google.genai import types as genai_types
        except ImportError as exc:
            raise LLMProviderError(
                "gemini", f"SDK google-genai no disponible: {exc}",
                retryable=False, status="sdk_missing",
            ) from exc
        try:
            client = genai.Client(
                api_key=api_key,
                http_options=genai_types.HttpOptions(
                    timeout=settings.llm_timeout_seconds * 1000
                ),
            )
            config = _gemini_config(genai_types)
            response = client.models.generate_content(
                model=settings.gemini_model, contents=prompt, config=config
            )
            try:
                output = response.text
            except (ValueError, AttributeError):
                output = None
            if not output:
                raise LLMProviderError(
                    "gemini", "Respuesta vacía o bloqueada", retryable=False,
                    status="empty_response",
                )
            usage = getattr(response, "usage_metadata", None)
            in_tokens = int(getattr(usage, "prompt_token_count", 0) or 0)
            out_tokens = int(getattr(usage, "candidates_token_count", 0) or 0)
            return str(output), in_tokens, out_tokens, settings.gemini_model
        except LLMProviderError:
            raise
        except Exception as exc:
            status, retryable, retry_after = _classify_exception(exc)
            raise LLMProviderError(
                "gemini", str(exc), retryable=retryable,
                retry_after=retry_after, status=status,
            ) from exc

    def _call_glm(self, prompt: str) -> tuple[str, int, int, str]:
        """Ejecuta una llamada a GLM vía SDK ``openai`` con base_url de Z.AI."""
        api_key = (settings.zai_api_key or "").strip()
        if not api_key:
            raise LLMProviderError(
                "glm", "ZAI_API_KEY no configurada", retryable=False,
                status="missing_credentials",
            )
        try:
            from openai import OpenAI
        except ImportError as exc:
            raise LLMProviderError(
                "glm", f"SDK openai no disponible: {exc}",
                retryable=False, status="sdk_missing",
            ) from exc
        try:
            client = OpenAI(
                api_key=api_key,
                base_url=settings.zai_api_base_url,
                timeout=float(settings.llm_timeout_seconds),
                max_retries=0,
            )
            response = client.chat.completions.create(
                model=settings.zai_model,
                messages=[
                    {
                        "role": "system",
                        "content": (
                            "Eres un analista marítimo. Responde únicamente con "
                            "un objeto JSON válido según el prompt."
                        ),
                    },
                    {"role": "user", "content": prompt},
                ],
                temperature=settings.llm_temperature,
                max_tokens=settings.llm_max_tokens,
            )
            choices = getattr(response, "choices", None) or []
            content = choices[0].message.content if choices else None
            if not content:
                raise LLMProviderError(
                    "glm", "Respuesta vacía", retryable=False, status="empty_response"
                )
            usage = getattr(response, "usage", None)
            in_tokens = int(getattr(usage, "prompt_tokens", 0) or 0)
            out_tokens = int(getattr(usage, "completion_tokens", 0) or 0)
            model = str(getattr(response, "model", None) or settings.zai_model)
            return str(content), in_tokens, out_tokens, model
        except LLMProviderError:
            raise
        except Exception as exc:
            status, retryable, retry_after = _classify_exception(exc)
            raise LLMProviderError(
                "glm", str(exc), retryable=retryable,
                retry_after=retry_after, status=status,
            ) from exc

    def _provider_call(self, provider: str, prompt: str) -> tuple[str, int, int, str]:
        """Despacha la llamada al proveedor solicitado."""
        calls: dict[str, Callable[[str], tuple[str, int, int, str]]] = {
            "gemini": self._call_gemini,
            "glm": self._call_glm,
        }
        return calls[provider](prompt)

    def _call_with_retries(
        self, provider: str, prompt: str, briefing_type: str, prompt_version: str
    ) -> LLMResponse:
        """Ejecuta un proveedor con timeout estricto y reintento con backoff."""
        attempts = settings.llm_max_retries + 1
        last_error: LLMProviderError | None = None
        for attempt in range(attempts):
            started = time.monotonic()
            try:
                output, in_tokens, out_tokens, model = self._provider_call(provider, prompt)
                latency_ms = int((time.monotonic() - started) * 1000)
                cost = _estimate_cost(in_tokens, out_tokens)
                _record_llm_run(
                    briefing_type=briefing_type, provider=provider, model=model,
                    prompt_version=prompt_version, input_tokens=in_tokens,
                    output_tokens=out_tokens, cost_estimate=cost,
                    latency_ms=latency_ms, status="ok",
                )
                logger.info(
                    "LLM ok provider=%s model=%s latency_ms=%s in_tokens=%s out_tokens=%s",
                    provider, model, latency_ms, in_tokens, out_tokens,
                )
                return LLMResponse(
                    text=output, provider=provider, model=model,
                    input_tokens=in_tokens, output_tokens=out_tokens,
                    cost_estimate=cost, latency_ms=latency_ms, status="ok",
                )
            except LLMProviderError as exc:
                last_error = exc
                latency_ms = int((time.monotonic() - started) * 1000)
                _record_llm_run(
                    briefing_type=briefing_type, provider=provider,
                    model=settings.gemini_model if provider == "gemini" else settings.zai_model,
                    prompt_version=prompt_version, input_tokens=0, output_tokens=0,
                    cost_estimate=0.0, latency_ms=latency_ms, status=exc.status,
                    error_message=str(exc),
                )
                logger.warning(
                    "LLM fallo provider=%s intento=%s/%s status=%s error=%s",
                    provider, attempt + 1, attempts, exc.status, str(exc),
                )
                if attempt + 1 < attempts and exc.retryable:
                    delay = exc.retry_after if exc.retry_after is not None else 2.0 ** attempt
                    time.sleep(min(max(delay, 0.0), 60.0))
                    continue
                raise
        if last_error is not None:
            raise last_error
        raise LLMProviderError(provider, "Sin intentos disponibles", retryable=False)

    def generate(
        self,
        prompt: str,
        *,
        briefing_type: str,
        source_hash: str | None = None,
        prompt_version: str = PROMPT_VERSION,
    ) -> LLMResponse:
        """Genera texto con el primer proveedor disponible.

        Args:
            prompt: Prompt completo renderizado (sin secretos).
            briefing_type: Tipo de briefing para trazabilidad y caché.
            source_hash: Hash del contexto fuente; si se aporta se consulta caché.
            prompt_version: Versión de plantilla usada en la clave de caché.

        Returns:
            ``LLMResponse`` con texto, proveedor, modelo, tokens, coste y latencia.

        Raises:
            LLMUnavailableError: Si todos los proveedores fallan o están abiertos.
        """
        if source_hash is not None:
            cache_key = compute_cache_key(prompt_version, briefing_type, source_hash)
            entry = lookup_cache(cache_key)
            if entry and entry.get("briefing_id"):
                return LLMResponse(
                    text="", provider="cache", model="cache", status="cache_hit",
                    cached_briefing_id=str(entry["briefing_id"]),
                )
        used = _daily_tokens_used()
        if used >= settings.llm_daily_token_budget:
            raise LLMUnavailableError(
                f"Presupuesto diario de tokens LLM agotado ({used}/"
                f"{settings.llm_daily_token_budget})"
            )
        errors: list[str] = []
        for raw_provider in settings.provider_priority:
            provider = str(raw_provider).strip().lower()
            if provider not in SUPPORTED_PROVIDERS:
                logger.warning("Proveedor LLM no soportado ignorado: %s", provider)
                continue
            if self.breaker.is_open(provider):
                errors.append(f"{provider}: circuit breaker abierto")
                logger.warning("Circuit breaker abierto para %s", provider)
                continue
            try:
                response = self._call_with_retries(
                    provider, prompt, briefing_type, prompt_version
                )
                self.breaker.record_success(provider)
                return response
            except LLMProviderError as exc:
                self.breaker.record_failure(provider)
                errors.append(str(exc))
        safe_detail = _redact("; ".join(errors))[:500]
        raise LLMUnavailableError(f"Ningún proveedor LLM disponible: {safe_detail}")


def generate(prompt: str, *, briefing_type: str) -> LLMResponse:
    """Función de conveniencia con la interfaz común solicitada."""
    return LLMClient().generate(prompt, briefing_type=briefing_type)
