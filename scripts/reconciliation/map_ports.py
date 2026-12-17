"""Mapeo NOAA (port_index/slug) <-> GFW (anchorageId).

Data provided by Global Fishing Watch.
Estrategia eficiente: bucket espacial (grados enteros) para distancia < 5 km
y fallback fuzzy restringido por prefijo de nombre. Sin dependencias nuevas.
"""
from __future__ import annotations

import math
from collections import defaultdict
from difflib import SequenceMatcher

import psycopg2

from src.config import settings

MAX_DISTANCE_KM = 5.0
MIN_SIMILARITY = 0.55


def haversine(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def norm(name: str | None) -> str:
    return "".join(ch for ch in (name or "").upper() if ch.isalnum())[:4]


def run() -> dict[str, int]:
    conn = psycopg2.connect(
        dbname=settings.postgres_db, user=settings.postgres_user,
        password=settings.postgres_password, host=settings.postgres_host,
        port=settings.postgres_port,
    )
    try:
        with conn.cursor() as cur:
            cur.execute("""
                CREATE TABLE IF NOT EXISTS reconciliation.port_mapping_review (
                    gfw_port_id TEXT PRIMARY KEY,
                    gfw_port_name TEXT,
                    lat DOUBLE PRECISION,
                    lon DOUBLE PRECISION,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
                )
            """)
        conn.commit()

        with conn.cursor() as cur:
            cur.execute("""
                SELECT port_index, port_name, latitude, longitude
                FROM bronze.bronze_ports
                WHERE latitude IS NOT NULL AND longitude IS NOT NULL
            """)
            noaa = cur.fetchall()
            cur.execute("SELECT gfw_port_id, port_name, lat, lon FROM silver_gfw.int_gfw_ports")
            gfw = cur.fetchall()

        buckets: dict[tuple[int, int], list] = defaultdict(list)
        prefix: dict[str, list] = defaultdict(list)
        for nid, nname, nlat, nlon in noaa:
            buckets[(math.floor(nlat), math.floor(nlon))].append((nid, nname, float(nlat), float(nlon)))
            prefix[norm(nname)].append((nid, nname, float(nlat), float(nlon)))

        mapped = 0
        unresolved = 0
        with conn.cursor() as cur:
            for gid, gname, glat, glon in gfw:
                glat, glon = float(glat), float(glon)
                best = None
                for dlat in (-1, 0, 1):
                    for dlon in (-1, 0, 1):
                        for cand in buckets.get((math.floor(glat) + dlat, math.floor(glon) + dlon), []):
                            dist = haversine(glat, glon, cand[2], cand[3])
                            if dist <= MAX_DISTANCE_KM and (best is None or dist < best[0]):
                                best = (dist, cand, "coordinates")
                if best is None:
                    for cand in prefix.get(norm(gname), []):
                        sim = SequenceMatcher(None, (gname or "").upper(), (cand[1] or "").upper()).ratio()
                        if sim >= MIN_SIMILARITY:
                            dist = haversine(glat, glon, cand[2], cand[3])
                            if best is None or sim > best[0]:
                                best = (sim, cand, "fuzzy")
                if best:
                    score, cand, method = best
                    dist = haversine(glat, glon, cand[2], cand[3])
                    sim = SequenceMatcher(None, (gname or "").upper(), (cand[1] or "").upper()).ratio()
                    confidence = "alta" if dist <= 2 and sim >= 0.7 else "media"
                    cur.execute("""
                        INSERT INTO reconciliation.port_mapping
                            (noaa_port_id, gfw_port_id, noaa_port_name, gfw_port_name,
                             distance_km, name_similarity, match_method, match_confidence)
                        VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                        ON CONFLICT (noaa_port_id) DO UPDATE SET
                            gfw_port_id=EXCLUDED.gfw_port_id,
                            distance_km=EXCLUDED.distance_km,
                            name_similarity=EXCLUDED.name_similarity,
                            match_method=EXCLUDED.match_method,
                            match_confidence=EXCLUDED.match_confidence,
                            mapped_at=now()
                    """, (cand[0], gid, cand[1], gname, dist, sim, method, confidence))
                    mapped += 1
                else:
                    cur.execute("""
                        INSERT INTO reconciliation.port_mapping_review
                            (gfw_port_id, gfw_port_name, lat, lon)
                        VALUES (%s,%s,%s,%s)
                        ON CONFLICT (gfw_port_id) DO NOTHING
                    """, (gid, gname, glat, glon))
                    unresolved += 1
        conn.commit()
        print(f"Puertos mapeados: {mapped}; pendientes de revisión: {unresolved}")
        return {"mapped": mapped, "unresolved": unresolved}
    finally:
        conn.close()


if __name__ == "__main__":
    run()
