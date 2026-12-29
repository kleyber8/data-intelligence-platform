"""T7: caché con mocks (sin BD de escritura ni llamadas LLM reales)."""
from __future__ import annotations

from datetime import date
from unittest.mock import patch

from intelligence import llm_client as lc
from intelligence import service
from intelligence.fallback import generate_fallback
from intelligence.llm_client import LLMClient, LLMResponse
from tests.intelligence.conftest import make_context

_CONTEXT = make_context()
_STRUCTURED = generate_fallback("daily_ops", _CONTEXT)
_INTERVAL = date(2026, 9, 30)


def test_t7_cache_hit_no_llama_al_cliente() -> None:
    """Un hit de caché devuelve el briefing sin invocar al cliente LLM."""
    cached = {
        "briefing_id": "brf_cacheado",
        "status": "validated",
        "briefing_type": "daily_ops",
        "data_interval": "2026-09-30",
    }
    with (
        patch.object(service, "detect_events", return_value=[]),
        patch.object(service, "build_context", return_value=_CONTEXT),
        patch.object(
            service, "lookup_cache", return_value={"briefing_id": "brf_cacheado"}
        ) as lookup,
        patch.object(service, "_load_briefing", return_value=cached) as load,
        patch.object(service, "_generate_structured") as generate,
        patch.object(service, "_persist_briefing") as persist,
        patch.object(service, "store_cache") as store,
    ):
        row = service.generate_briefing("daily_ops", _INTERVAL)

    assert row is cached
    lookup.assert_called_once()
    load.assert_called_once_with("brf_cacheado")
    generate.assert_not_called()
    persist.assert_not_called()
    store.assert_not_called()


def test_t7_force_refresh_si_llama_al_cliente_y_guarda_cache() -> None:
    """force_refresh=True ignora el hit, llama al LLM (mock) y refresca caché."""
    persisted = {"briefing_id": "brf_refrescado", "status": "validated"}
    with (
        patch.object(service, "detect_events", return_value=[]),
        patch.object(service, "build_context", return_value=_CONTEXT),
        patch.object(
            service, "lookup_cache", return_value={"briefing_id": "brf_cacheado"}
        ) as lookup,
        patch.object(service, "_load_briefing") as load,
        patch.object(
            service,
            "_generate_structured",
            return_value=(_STRUCTURED, "validated", "modelo-mock", "gemini", None),
        ) as generate,
        patch.object(service, "_persist_briefing", return_value=persisted) as persist,
        patch.object(service, "store_cache") as store,
    ):
        row = service.generate_briefing("daily_ops", _INTERVAL, force_refresh=True)

    assert row is persisted
    lookup.assert_not_called()
    load.assert_not_called()
    generate.assert_called_once()
    assert generate.call_args.kwargs["force_refresh"] is True
    persist.assert_called_once()
    store.assert_called_once()
    assert store.call_args.kwargs["briefing_id"] == "brf_refrescado"


def test_t7_cliente_devuelve_cache_hit_sin_proveedor() -> None:
    """LLMClient.generate con source_hash y hit de caché no contacta proveedores."""
    client = LLMClient()
    with (
        patch.object(
            lc, "lookup_cache", return_value={"briefing_id": "brf_cacheado"}
        ) as lookup,
        patch.object(client, "_call_with_retries") as call,
    ):
        response = client.generate("prompt", briefing_type="daily_ops", source_hash="hash")

    lookup.assert_called_once()
    call.assert_not_called()
    assert response.status == "cache_hit"
    assert response.cached_briefing_id == "brf_cacheado"


def test_t7_cliente_sin_hash_llama_proveedor_mock() -> None:
    """Sin source_hash (equivalente a force_refresh) se invoca el proveedor mock."""
    client = LLMClient()
    expected = LLMResponse("{}", provider="gemini", model="modelo-mock", status="ok")
    with (
        patch.object(lc, "lookup_cache") as lookup,
        patch.object(lc, "_daily_tokens_used", return_value=0),
        patch.object(client, "_call_with_retries", return_value=expected) as call,
    ):
        response = client.generate("prompt", briefing_type="daily_ops")

    lookup.assert_not_called()
    call.assert_called_once()
    assert response is expected
