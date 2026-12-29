"""T9: endpoints FastAPI con TestClient sobre la BD real de solo lectura.

Ningún test escribe en gold.briefings: el POST se comprueba solo sin token
(401, antes de cualquier servicio o escritura).
"""
from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from api.app.main import app

PUBLISHED = ("validated", "validated_fallback")


@pytest.fixture(scope="module")
def client() -> TestClient:
    with TestClient(app) as test_client:
        yield test_client


def test_t9_get_briefings_solo_estados_publicados(client: TestClient) -> None:
    """GET /briefings por defecto solo devuelve validated/validated_fallback."""
    response = client.get("/briefings", params={"limit": 100})
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["limit"] == 100
    assert data["offset"] == 0
    assert isinstance(data["items"], list)
    assert all(item["status"] in PUBLISHED for item in data["items"])
    assert response.headers.get("X-Data-Source") == "GFW / NOAA"
    assert "Global Fishing Watch" in response.headers.get("X-GFW-Attribution", "")

    # Filtro explícito por tipo y por estado sigue devolviendo solo publicados.
    filtered = client.get("/briefings", params={"briefing_type": "daily_ops", "limit": 100})
    assert filtered.status_code == 200, filtered.text
    assert all(i["briefing_type"] == "daily_ops" for i in filtered.json()["items"])


def test_t9_get_briefing_404(client: TestClient) -> None:
    """GET /briefings/{id} con id inexistente devuelve 404 sin stack trace."""
    response = client.get("/briefings/brf_id_inexistente_qa_phase10")
    assert response.status_code == 404
    assert response.json()["detail"] == "Briefing not found"
    assert "Traceback" not in response.text


def test_t9_get_intelligence_events(client: TestClient) -> None:
    """GET /intelligence/events devuelve la lista paginada de eventos."""
    response = client.get("/intelligence/events", params={"limit": 50})
    assert response.status_code == 200, response.text
    data = response.json()
    assert data["limit"] == 50
    assert isinstance(data["items"], list)
    for item in data["items"]:
        assert set(item) >= {
            "event_id", "event_type", "severity", "metrics_json", "source", "occurred_at"
        }


def test_t9_post_generate_sin_token_401(client: TestClient) -> None:
    """POST /intelligence/briefings/generate sin token devuelve 401."""
    response = client.post(
        "/intelligence/briefings/generate",
        json={"briefing_type": "daily_ops", "data_interval": "2026-09-30"},
    )
    assert response.status_code == 401
    assert response.headers.get("WWW-Authenticate") == "Bearer"


@pytest.mark.parametrize("path", ["/briefings", "/intelligence/events"])
def test_t9_limit_cero_422(client: TestClient, path: str) -> None:
    """limit=0 viola ge=1 y FastAPI responde 422 en ambos listados."""
    response = client.get(path, params={"limit": 0})
    assert response.status_code == 422, response.text
