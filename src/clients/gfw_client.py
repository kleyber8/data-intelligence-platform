"""Cliente HTTP para Global Fishing Watch (fuente complementaria).

- Auth: Bearer desde GFW_API_TOKEN, fallback GFW_API_ACCESS_TOKEN.
- Throttle conservador: 5 req/s (documentación GFW: 50.000 req/día y
  1.500.000 req/mes; presupuesto local monitorizado).
- Retry exponencial máximo 3 para 429/5xx/timeouts, respetando Retry-After.
- Timeout por request: 60 s.
- NINGÚN log imprime el token.
"""
from __future__ import annotations

import logging
import random
import threading
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterator

import httpx

from src.config import settings

logger = logging.getLogger("gfw.client")

EVENT_DATASETS = {
    "port_visits": "public-global-port-visits-events:latest",
    "fishing_events": "public-global-fishing-events:latest",
    "encounters": "public-global-encounters-events:latest",
    "loitering": "public-global-loitering-events:latest",
    "gaps": "public-global-gaps-events:latest",
}

MAX_DAILY_REQUESTS = 50_000
THROTTLE_PER_SEC = 5


class DailyBudget:
    """Contador thread-safe de peticiones del día (reset USDA/UTC)."""

    def __init__(self, limit: int = MAX_DAILY_REQUESTS) -> None:
        self.limit = limit
        self.day = datetime.now(timezone.utc).date()
        self.count = 0
        self._lock = threading.Lock()

    def consume(self) -> None:
        with self._lock:
            today = datetime.now(timezone.utc).date()
            if today != self.day:
                self.day, self.count = today, 0
            if self.count >= self.limit:
                raise RuntimeError(
                    f"Presupuesto diario GFW agotado ({self.limit} requests). "
                    "Reintentar tras el reset UTC."
                )
            self.count += 1
            if self.count % 5000 == 0:
                logger.info("GFW budget: %s/%s requests hoy", self.count, self.limit)


class RateLimiter:
    """Ventana deslizante thread-safe de N peticiones por segundo."""

    def __init__(self, max_calls: int = THROTTLE_PER_SEC, period: float = 1.0) -> None:
        self.max_calls = max_calls
        self.period = period
        self._calls: deque[float] = deque()
        self._lock = threading.Lock()

    def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                while self._calls and now - self._calls[0] > self.period:
                    self._calls.popleft()
                if len(self._calls) < self.max_calls:
                    self._calls.append(now)
                    return
                wait = self.period - (now - self._calls[0]) + 0.01
            time.sleep(max(wait, 0.01))


class GFWClient:
    def __init__(self, token: str | None = None) -> None:
        self._token = token or settings.require_gfw_token()  # nunca se loguea
        self.base_url = settings.gfw_api_base_url.rstrip("/")
        self.attribution = settings.gfw_attribution
        self.limiter = RateLimiter()
        self.budget = DailyBudget()
        self._client = httpx.Client(
            timeout=httpx.Timeout(60.0),
            headers={
                "Authorization": f"Bearer {self._token}",
                "User-Agent": "data-intelligence-platform/1.0",
            },
        )

    def close(self) -> None:
        self._client.close()

    def __enter__(self) -> "GFWClient":
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    def _request(self, path: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}/{path.lstrip('/')}"
        last_exc: Exception | None = None

        for attempt in range(1, 4):
            self.limiter.acquire()
            self.budget.consume()
            try:
                response = self._client.get(url, params=params)
                if response.status_code == 200:
                    return response.json()
                if response.status_code == 429:
                    retry_after = response.headers.get("retry-after") or response.headers.get("x-ratelimit-daily-reset-hours")
                    delay = float(retry_after) if retry_after and retry_after.isdigit() else 2 ** attempt
                    logger.warning("GFW 429 en %s; backoff %.1fs (intento %s/3)", url, delay, attempt)
                    time.sleep(delay + random.uniform(0, 0.3))
                    last_exc = httpx.HTTPStatusError("429", request=response.request, response=response)
                    continue
                if response.status_code in (401, 403):
                    raise RuntimeError(
                        f"GFW {response.status_code}: token inválido o sin permisos. "
                        "No se reintenta; revisar credenciales."
                    )
                if 500 <= response.status_code < 600:
                    delay = 2 ** attempt + random.uniform(0, 0.3)
                    logger.warning("GFW %s en %s; reintentando en %.1fs", response.status_code, url, delay)
                    time.sleep(delay)
                    last_exc = httpx.HTTPStatusError(str(response.status_code), request=response.request, response=response)
                    continue
                response.raise_for_status()
            except (httpx.HTTPError, ValueError) as exc:
                last_exc = exc
                if attempt == 3:
                    break
                delay = 2 ** attempt + random.uniform(0, 0.3)
                logger.warning("GFW error %s en %s; reintentando en %.1fs", type(exc).__name__, url, delay)
                time.sleep(delay)

        raise RuntimeError(f"GFW falló tras 3 intentos en {url}: {last_exc}")

    def get_events(
        self,
        endpoint: str,
        start_date: str,
        end_date: str,
        limit: int = 1000,
        offset: int = 0,
        **extra: Any,
    ) -> dict[str, Any]:
        dataset = EVENT_DATASETS[endpoint]
        params: dict[str, Any] = {
            "datasets[0]": dataset,
            "start-date": start_date,
            "end-date": end_date,
            "limit": limit,
            "offset": offset,
            "time-filter-mode": "START-DATE",
            "include-regions": "true",
        }
        params.update(extra)
        return self._request("events", params)

    def iter_events(
        self, endpoint: str, start_date: str, end_date: str, limit: int = 1000
    ) -> Iterator[dict[str, Any]]:
        """Paginación offset/nextOffset documentada por GFW."""
        offset = 0
        seen: set[int] = set()
        while True:
            page = self.get_events(endpoint, start_date, end_date, limit=limit, offset=offset)
            entries = page.get("entries", [])
            for entry in entries:
                yield entry
            total = int(page.get("total", 0))
            next_offset = page.get("nextOffset")
            if not entries or next_offset is None or int(next_offset) in seen:
                return
            offset = int(next_offset)
            seen.add(offset)
            if offset >= total:
                return

    def get_datasets(self, limit: int = 100, offset: int = 0) -> dict[str, Any]:
        return self._request("datasets", {"limit": limit, "offset": offset})

    def search_vessels(self, query: str, limit: int = 100) -> dict[str, Any]:
        return self._request("vessels/search", {
            "query": query,
            "datasets[0]": "public-global-vessel-identity:latest",
            "limit": limit,
        })


def recent_window(days: int = 7) -> tuple[str, str]:
    """Ventana [hoy-días, hoy) en formato GFW YYYY-MM-DD."""
    today = datetime.now(timezone.utc).date()
    return (today - timedelta(days=days)).isoformat(), today.isoformat()
