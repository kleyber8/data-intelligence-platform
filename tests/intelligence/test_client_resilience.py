"""T8: circuit breaker y respeto de 429/Retry-After (todo con mocks)."""
from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest

from intelligence import llm_client as lc
from intelligence.llm_client import (
    CircuitBreaker,
    LLMProviderError,
    LLMUnavailableError,
    _classify_exception,
)


class _FakeTime:
    """Reloj determinista para no dormir en los tests."""

    def __init__(self, start: float = 100.0) -> None:
        self.now = start
        self.slept: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.slept.append(seconds)
        self.now += seconds


def test_t8_clasificacion_429_y_401() -> None:
    """429 -> rate_limited retryable con Retry-After; 401 -> client_error."""
    rate_limited = Exception("429 resource_exhausted Retry-After: 4")
    assert _classify_exception(rate_limited) == ("rate_limited", True, 4.0)

    unauthorized = SimpleNamespace(code=401, response=None)
    assert _classify_exception(unauthorized) == ("client_error", False, None)


def test_t8_circuit_breaker_se_abre_y_se_cierra(monkeypatch: pytest.MonkeyPatch) -> None:
    """Al umbral se abre; tras cooldown se cierra; success reinicia fallos."""
    clock = _FakeTime()
    monkeypatch.setattr(lc, "time", clock)
    breaker = CircuitBreaker(threshold=2, cooldown_seconds=10)

    assert not breaker.is_open("gemini")
    breaker.record_failure("gemini")
    assert not breaker.is_open("gemini")
    breaker.record_failure("gemini")
    assert breaker.is_open("gemini")

    clock.now += 11
    assert not breaker.is_open("gemini")
    breaker.record_failure("gemini")
    breaker.record_success("gemini")
    assert not breaker.is_open("gemini")


def test_t8_reinteto_respeta_retry_after(monkeypatch: pytest.MonkeyPatch) -> None:
    """Un 429 con retry_after duerme exactamente ese valor antes de reintentar."""
    clock = _FakeTime()
    monkeypatch.setattr(lc, "time", clock)
    monkeypatch.setattr(lc.settings, "llm_max_retries", 1)

    exc = LLMProviderError(
        "gemini", "429 resource_exhausted", retry_after=7.0, status="rate_limited"
    )
    client = lc.LLMClient()
    with (
        pytest.raises(LLMProviderError),
        patch.object(client, "_provider_call", side_effect=exc) as call,
        patch.object(lc, "_record_llm_run"),
    ):
        client._call_with_retries("gemini", "prompt", "daily_ops", "v2")

    assert call.call_count == 2
    assert clock.slept == [7.0]


def test_t8_error_no_retryable_no_duerme(monkeypatch: pytest.MonkeyPatch) -> None:
    """Un 401 no se reintenta ni duerme."""
    clock = _FakeTime()
    monkeypatch.setattr(lc, "time", clock)
    monkeypatch.setattr(lc.settings, "llm_max_retries", 1)

    exc = LLMProviderError("glm", "401 invalid token", retryable=False, status="client_error")
    client = lc.LLMClient()
    with (
        pytest.raises(LLMProviderError),
        patch.object(client, "_provider_call", side_effect=exc) as call,
        patch.object(lc, "_record_llm_run"),
    ):
        client._call_with_retries("glm", "prompt", "daily_ops", "v2")

    assert call.call_count == 1
    assert clock.slept == []


def test_t8_breaker_abierto_impide_llamada(monkeypatch: pytest.MonkeyPatch) -> None:
    """Con el proveedor en circuit breaker abierto, generate no lo invoca."""
    monkeypatch.setattr(lc.settings, "provider_priority", ["gemini"])
    client = lc.LLMClient()
    client.breaker = CircuitBreaker(threshold=1, cooldown_seconds=60)
    client.breaker.record_failure("gemini")

    with (
        pytest.raises(LLMUnavailableError),
        patch.object(lc, "_daily_tokens_used", return_value=0),
        patch.object(client, "_call_with_retries") as call,
    ):
        client.generate("prompt", briefing_type="daily_ops")

    call.assert_not_called()
