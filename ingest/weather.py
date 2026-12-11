"""Hourly weather from Open-Meteo (free, no API key).

Location comes from WEATHER_LATITUDE / WEATHER_LONGITUDE, stored as GitHub Actions
secrets so it never appears in this public repo or its public logs.
API docs: https://open-meteo.com/en/docs
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timezone
from pathlib import Path

import requests

from .store import high_watermark, upsert

log = logging.getLogger(__name__)
API = "https://api.open-meteo.com/v1/forecast"
SOURCE = "weather"
HOURLY = ["temperature_2m", "precipitation", "wind_speed_10m", "cloud_cover"]


def fetch(lat: str, lon: str, past_days: int, session: requests.Session | None = None) -> list[dict]:
    s = session or requests.Session()
    params = {"latitude": lat, "longitude": lon, "hourly": ",".join(HOURLY), "past_days": past_days, "forecast_days": 1, "timezone": "UTC"}
    resp = s.get(API, params=params, timeout=60)
    resp.raise_for_status()
    hourly = resp.json()["hourly"]
    return [
        {"time": datetime.fromisoformat(t), **{h: hourly[h][i] for h in HOURLY}}
        for i, t in enumerate(hourly["time"])
    ]


def _utcnow() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run(data_dir: Path, backfill_days: int = 30) -> int:
    lat, lon = os.environ.get("WEATHER_LATITUDE"), os.environ.get("WEATHER_LONGITUDE")
    if not (lat and lon):
        log.warning("weather: skipped (WEATHER_LATITUDE or WEATHER_LONGITUDE not set)")
        return 0
    last = high_watermark(data_dir, SOURCE, "time")
    # Open-Meteo serves up to 92 past days on this endpoint; re-read 2 days for late corrections
    past_days = min(92, backfill_days if last is None else max(2, (_utcnow() - last).days + 2))
    rows = fetch(lat, lon, past_days)
    rows = [r for r in rows if r["time"] <= _utcnow()]  # keep observations, drop forecast hours
    written = upsert(data_dir, SOURCE, rows, key=["time"], ts_column="time")
    log.info("weather: fetched %d hours (%d past days), %d new or changed", len(rows), past_days, written)
    return written
