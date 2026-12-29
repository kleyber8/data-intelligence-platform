from pydantic import BaseModel, Field, ConfigDict
from datetime import date, datetime
from typing import List, Literal, Optional

# ---------- Auth ----------
class Token(BaseModel):
    access_token: str
    token_type: str

# ---------- Health ----------
class HealthStatus(BaseModel):
    status: str
    database: str
    version: str
    timestamp: datetime

# ---------- Ports ----------
class PortBase(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    port_id: str
    port_name: str
    country_code: str
    latitude: float
    longitude: float

class PortCongestion(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    port_id: str
    hour: datetime
    unique_vessels: int
    avg_speed_knots: Optional[float]
    congestion_score: float
    congestion_level: str

# ---------- Vessels ----------
class VesselProfile(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    mmsi: str
    vessel_name: Optional[str]
    vessel_type: Optional[str]
    total_voyages: int
    total_distance_km: float
    avg_speed_knots: Optional[float]
    first_seen: datetime
    last_seen: datetime

class Voyage(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    track_id: str
    mmsi: str
    start_ts: datetime
    end_ts: datetime
    total_distance_km: float
    duration_seconds: float
    num_positions: int

# ---------- Routes ----------
class RouteIntelligence(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    origin_port_id: str
    destination_port_id: str
    frequency: int
    avg_distance_km: Optional[float]
    avg_duration_hours: Optional[float]
    unique_vessels: int

# ---------- Anomalies ----------
class Anomaly(BaseModel):
    model_config = ConfigDict(from_attributes=True)
    anomaly_id: str
    vessel_id: str
    timestamp: datetime
    anomaly_type: str
    severity: str
    score: float
    baseline: float
    observed_value: float

# ---------- Predictions ----------
class ETAPredictionRequest(BaseModel):
    total_distance_km: float
    avg_speed_knots: float
    vessel_type: str

class ETAPredictionResponse(BaseModel):
    predicted_eta_hours: float
    model_version: str

# ---------- Intelligence (Fase 10) ----------
class BriefingItem(BaseModel):
    """Briefing trazable de la capa de inteligencia (gold.briefings)."""

    model_config = ConfigDict(from_attributes=True)

    briefing_id: str
    briefing_type: str
    data_interval: date
    title: str
    body_md: str
    structured_json: dict
    status: str
    attribution: str | None = None
    generated_at: datetime


class BriefingList(BaseModel):
    """Lista paginada de briefings con el total de filas del filtro."""

    items: list[BriefingItem]
    total: int
    limit: int
    offset: int


class EventItem(BaseModel):
    """Evento determinista de gold.intelligence_events."""

    model_config = ConfigDict(from_attributes=True)

    event_id: str
    event_type: str
    severity: str
    port_id: str | None = None
    vessel_id: str | None = None
    mmsi: str | None = None
    occurred_at: datetime
    metrics_json: dict
    source: str
    attribution: str | None = None
    created_at: datetime


class EventList(BaseModel):
    """Lista paginada de eventos con el total de filas del filtro."""

    items: list[EventItem]
    total: int
    limit: int
    offset: int


class GenerateBriefingRequest(BaseModel):
    """Cuerpo para generar un briefing bajo demanda (endpoint protegido)."""

    briefing_type: Literal["daily_ops", "anomaly_explain", "reconciliation_summary"]
    data_interval: date
    target_id: str | None = None
