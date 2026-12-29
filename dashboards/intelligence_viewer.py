"""Visor visual de inteligencia marítima (Fase 10).

Consume exclusivamente la API REST por HTTP; nunca conecta a PostgreSQL.
Todas las peticiones son GET (modo solo lectura).
"""
from __future__ import annotations

from datetime import datetime
from html import escape
from os import getenv
from typing import Any

import httpx
import pandas as pd
import streamlit as st
import streamlit.components.v1 as components

API_BASE_URL: str = getenv("INTELLIGENCE_API_URL", "http://localhost:8000").rstrip("/")
REQUEST_TIMEOUT_SECONDS: int = 8
BRIEFINGS_PATH: str = "/briefings"
EVENTS_PATH: str = "/intelligence/events"

BRIEFING_TYPES: tuple[str, ...] = (
    "Todos",
    "daily_ops",
    "anomaly_explain",
    "reconciliation_summary",
)
BRIEFING_STATUSES: tuple[str, ...] = (
    "Todos",
    "validated",
    "validated_fallback",
    "needs_review",
)
SEVERITIES: tuple[str, ...] = ("low", "medium", "high", "critical")

STATUS_BADGE_COLORS: dict[str, tuple[str, str]] = {
    "validated": ("#dcfce7", "#166534"),
    "validated_fallback": ("#fef9c3", "#854d0e"),
    "needs_review": ("#fee2e2", "#991b1b"),
    "failed": ("#f3f4f6", "#374151"),
}
GFW_ATTRIBUTION: str = "Data provided by Global Fishing Watch"

HERO_HTML: str = """
<script src="https://cdn.tailwindcss.com"></script>
<style>body { margin: 0; }</style>
<div class="w-full bg-slate-900 text-slate-100">
  <div class="mx-auto flex max-w-7xl flex-col gap-3 px-4 py-5 md:flex-row
              md:items-center md:justify-between">
    <div class="min-w-0">
      <h1 class="truncate text-2xl font-semibold tracking-tight md:text-3xl">
        🧠 Maritime Intelligence
      </h1>
      <p class="mt-1 text-sm text-slate-300">
        Briefings y eventos de inteligencia · capa de consumo en modo solo lectura
      </p>
    </div>
    <div class="w-fit shrink-0 rounded-full border border-emerald-400/40
                bg-emerald-400/10 px-3 py-1 text-xs text-emerald-200">
      🌐 Data provided by Global Fishing Watch
    </div>
  </div>
</div>
"""

EVENT_COLUMN_CONFIG: dict[str, Any] = {
    "Evento": st.column_config.TextColumn("ID evento", width="medium"),
    "Tipo": st.column_config.TextColumn("Tipo", width="medium"),
    "Severidad": st.column_config.TextColumn(
        "Severidad", help="low · medium · high · critical", width="small"
    ),
    "Fecha (UTC)": st.column_config.DatetimeColumn(
        "Fecha (UTC)", format="YYYY-MM-DD HH:mm", width="medium"
    ),
    "Puerto": st.column_config.TextColumn("Puerto", width="small"),
    "Vessel / MMSI": st.column_config.TextColumn("Vessel / MMSI", width="medium"),
    "Fuente": st.column_config.TextColumn(
        "Fuente", help="noaa · gfw · reconciliation", width="small"
    ),
    "Atribución GFW": st.column_config.TextColumn("Atribución GFW", width="large"),
}


def _get_json(path: str, params: dict[str, str | int] | None = None) -> dict[str, Any] | None:
    """Ejecuta un GET contra la API y muestra errores legibles sin stack trace.

    Args:
        path: Ruta relativa del recurso (por ejemplo, ``/briefings``).
        params: Parámetros de consulta opcionales.

    Returns:
        Payload decodificado, o ``None`` si la petición falló.
    """
    try:
        with st.spinner("Consultando la API de inteligencia…"):
            response = httpx.get(
                f"{API_BASE_URL}{path}",
                params=params,
                timeout=REQUEST_TIMEOUT_SECONDS,
            )
    except httpx.TimeoutException:
        st.error(
            f"La API de inteligencia no respondió en {REQUEST_TIMEOUT_SECONDS} s. "
            "Comprueba que el servicio esté activo y revisa INTELLIGENCE_API_URL."
        )
        return None
    except httpx.RequestError:
        st.error(
            "No se pudo conectar con la API de inteligencia. "
            "Revisa la variable INTELLIGENCE_API_URL."
        )
        return None

    if response.status_code != 200:
        st.error(
            f"La API devolvió HTTP {response.status_code} al consultar {path}. "
            "Vuelve a cargar o revisa los filtros."
        )
        return None
    try:
        payload: Any = response.json()
    except ValueError:
        st.error("La API devolvió una respuesta inválida (JSON mal formado).")
        return None
    if not isinstance(payload, dict) or not isinstance(payload.get("items"), list):
        st.error("Formato de respuesta inesperado: se esperaba un objeto con 'items'.")
        return None
    return payload


def _fetch_items(path: str, params: dict[str, str | int]) -> list[dict[str, Any]] | None:
    """Obtiene la colección de items de un endpoint.

    Args:
        path: Ruta relativa del recurso.
        params: Parámetros de consulta.

    Returns:
        Lista de items (puede estar vacía), o ``None`` si hubo error de API.
    """
    payload = _get_json(path, params)
    if payload is None:
        return None
    return [item for item in payload["items"] if isinstance(item, dict)]


def _render_hero() -> None:
    """Dibuja el encabezado hero con Tailwind y atribución GFW permanente."""
    components.html(HERO_HTML, height=150, scrolling=False)


def _render_sidebar() -> tuple[str, str, int]:
    """Muestra los filtros globales de briefings.

    Returns:
        Tupla con tipo de briefing, estado y límite de resultados.
    """
    st.sidebar.header("Filtros")
    briefing_type: str = st.sidebar.selectbox("Tipo de briefing", BRIEFING_TYPES)
    status: str = st.sidebar.selectbox("Estado", BRIEFING_STATUSES)
    limit: int = st.sidebar.slider("Límite de resultados", min_value=5, max_value=50, value=10)
    if st.sidebar.button("Recargar", width="stretch", key="reload_data"):
        st.rerun()
    st.sidebar.caption(GFW_ATTRIBUTION)
    return briefing_type, status, limit


def _status_badge(status: str) -> str:
    """Construye un badge HTML coloreado para el estado del briefing.

    Args:
        status: Estado devuelto por la API.

    Returns:
        Fragmento HTML con el badge escapado.
    """
    background, foreground = STATUS_BADGE_COLORS.get(status, ("#f3f4f6", "#374151"))
    return (
        f'<span style="display:inline-block;padding:2px 8px;border-radius:9999px;'
        f'font-size:11px;font-weight:600;white-space:nowrap;'
        f'background:{background};color:{foreground};">{escape(status)}</span>'
    )


def _render_briefing_table(items: list[dict[str, Any]]) -> None:
    """Muestra fecha, tipo, título, estado y atribución de cada briefing.

    Args:
        items: Briefings devueltos por la API.
    """
    rows: list[str] = []
    for item in items:
        attribution = item.get("attribution")
        gfw_cell = (
            f'<span title="{escape(str(attribution))}">🌐 GFW</span>'
            if attribution
            else "—"
        )
        rows.append(
            "<tr>"
            f'<td style="padding:6px 8px;white-space:nowrap;">'
            f'{escape(str(item.get("data_interval") or "—"))}</td>'
            f'<td style="padding:6px 8px;">{escape(str(item.get("briefing_type") or "—"))}</td>'
            f'<td style="padding:6px 8px;">{escape(str(item.get("title") or "—"))}</td>'
            f'<td style="padding:6px 8px;">{_status_badge(str(item.get("status") or ""))}</td>'
            f'<td style="padding:6px 8px;">{gfw_cell}</td>'
            "</tr>"
        )
    st.markdown(
        '<div style="overflow-x:auto;">'
        '<table style="width:100%;border-collapse:collapse;font-size:13px;">'
        '<thead><tr style="text-align:left;border-bottom:1px solid #334155;">'
        "<th>Fecha</th><th>Tipo</th><th>Título</th><th>Estado</th><th>Atribución</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table></div>",
        unsafe_allow_html=True,
    )


def _render_briefing_detail(item: dict[str, Any]) -> None:
    """Muestra el cuerpo Markdown, la atribución y el JSON estructurado.

    Args:
        item: Briefing seleccionado.
    """
    st.divider()
    st.subheader(str(item.get("title") or "Briefing sin título"))
    st.caption(
        f"{item.get('data_interval') or '—'} · {item.get('briefing_type') or '—'} · "
        f"Generado: {item.get('generated_at') or '—'}"
    )
    attribution = item.get("attribution")
    if attribution:
        st.info(f"**Atribución GFW:** {attribution}")
    st.markdown(str(item.get("body_md") or "_Sin contenido disponible._"), unsafe_allow_html=True)
    with st.expander("Ver JSON estructurado"):
        st.json(item.get("structured_json") or {})


def _render_briefings_tab(briefing_type: str, status: str, limit: int) -> None:
    """Carga y presenta la pestaña de briefings.

    Args:
        briefing_type: Tipo seleccionado en la sidebar.
        status: Estado seleccionado en la sidebar.
        limit: Número máximo de resultados.
    """
    params: dict[str, str | int] = {"limit": limit, "offset": 0}
    if briefing_type != "Todos":
        params["briefing_type"] = briefing_type
    if status != "Todos":
        params["status"] = status
    items = _fetch_items(BRIEFINGS_PATH, params)
    if items is None:
        st.caption("No se pudieron cargar los briefings.")
    elif not items:
        st.info("No hay briefings que coincidan con los filtros seleccionados.")
    else:
        st.caption(f"{len(items)} briefing(s) cargado(s).")
        _render_briefing_table(items)
        selected = st.selectbox(
            "Seleccionar briefing",
            options=range(len(items)),
            format_func=lambda i: (
                f"{items[i].get('data_interval') or '—'} · "
                f"{str(items[i].get('title') or 'Sin título')[:70]}"
            ),
            key="briefing_selector",
        )
        _render_briefing_detail(items[selected])


def _parse_timestamp(value: Any) -> datetime | None:
    """Convierte un ISO8601 a datetime UTC.

    Args:
        value: Cadena ISO8601 o valor vacío.

    Returns:
        Datetime UTC, o ``None`` si el valor no es válido.
    """
    if not value:
        return None
    parsed = pd.to_datetime(value, utc=True, errors="coerce")
    return None if pd.isna(parsed) else parsed.to_pydatetime()


def _build_events_frame(events: list[dict[str, Any]]) -> pd.DataFrame:
    """Construye el DataFrame de eventos a partir de la respuesta de la API.

    Args:
        events: Eventos devueltos por la API.

    Returns:
        DataFrame con columnas listas para ``st.dataframe``.
    """
    rows: list[dict[str, Any]] = []
    for event in events:
        rows.append(
            {
                "Evento": str(event.get("event_id") or "—"),
                "Tipo": str(event.get("event_type") or "—"),
                "Severidad": str(event.get("severity") or "—"),
                "Fecha (UTC)": _parse_timestamp(event.get("occurred_at")),
                "Puerto": str(event.get("port_id") or "—"),
                "Vessel / MMSI": str(event.get("vessel_id") or event.get("mmsi") or "—"),
                "Fuente": str(event.get("source") or "—"),
                "Atribución GFW": str(event.get("attribution") or "—"),
            }
        )
    return pd.DataFrame(rows)


def _render_events_tab(limit: int) -> None:
    """Carga los eventos y muestra el dataframe filtrable y sus métricas.

    Args:
        limit: Número máximo de resultados.
    """
    events = _fetch_items(EVENTS_PATH, {"limit": limit, "offset": 0})
    if events is None:
        st.caption("No se pudieron cargar los eventos.")
        return
    if not events:
        st.info("No hay eventos de inteligencia disponibles.")
        return
    st.caption(f"{len(events)} evento(s) cargado(s).")
    frame = _build_events_frame(events)
    event_types = sorted(frame["Tipo"].unique().tolist())
    event_type = st.selectbox("Tipo de evento", ["Todos", *event_types], key="event_type_filter")
    severity = st.selectbox("Severidad", ["Todos", *SEVERITIES], key="event_severity_filter")
    filtered = frame
    if event_type != "Todos":
        filtered = filtered[filtered["Tipo"] == event_type]
    if severity != "Todos":
        filtered = filtered[filtered["Severidad"] == severity]
    if filtered.empty:
        st.info("No hay eventos que coincidan con los filtros seleccionados.")
        return
    st.dataframe(filtered, column_config=EVENT_COLUMN_CONFIG, hide_index=True, height=400)
    _render_event_metrics(events, filtered)


def _render_event_metrics(events: list[dict[str, Any]], filtered: pd.DataFrame) -> None:
    """Muestra las métricas del evento seleccionado en un expander.

    Args:
        events: Lista original de eventos (índices alineados con ``filtered``).
        filtered: DataFrame ya filtrado mostrado al usuario.
    """
    selected = st.selectbox(
        "Ver métricas del evento",
        options=filtered.index.tolist(),
        format_func=lambda i: f"{filtered.at[i, 'Evento']} · {filtered.at[i, 'Tipo']}",
        key="event_detail_selector",
    )
    event = events[selected]
    with st.expander("Métricas del evento (metrics_json)"):
        st.json(event.get("metrics_json") or {})
        attribution = event.get("attribution")
        if attribution:
            st.info(f"**Atribución GFW:** {attribution}")


def main() -> None:
    """Configura la página y renderiza las dos pestañas del visor."""
    st.set_page_config(page_title="Maritime Intelligence", layout="wide", page_icon="🧠")
    _render_hero()
    briefing_type, status, limit = _render_sidebar()
    tab_briefings, tab_events = st.tabs(["Briefings", "Eventos de inteligencia"])
    with tab_briefings:
        _render_briefings_tab(briefing_type, status, limit)
    with tab_events:
        _render_events_tab(limit)


if __name__ == "__main__":
    main()
