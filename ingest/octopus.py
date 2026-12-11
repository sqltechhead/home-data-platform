"""Half-hourly electricity consumption from the Octopus Energy API.

Needs OCTOPUS_API_KEY, OCTOPUS_MPAN and OCTOPUS_SERIAL. The key is sent as the
HTTP basic-auth username and is never logged.
API docs: https://developer.octopus.energy/rest/guides/endpoints
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from .store import high_watermark, upsert

log = logging.getLogger(__name__)
API = "https://api.octopus.energy/v1"
SOURCE = "electricity"


def fetch(api_key: str, mpan: str, serial: str, period_from: datetime, session: requests.Session | None = None) -> list[dict]:
    """All half-hour readings from `period_from` onwards, following pagination."""
    s = session or requests.Session()
    url = f"{API}/electricity-meter-points/{mpan}/meters/{serial}/consumption/"
    params = {"period_from": period_from.strftime("%Y-%m-%dT%H:%M:%SZ"), "page_size": 25000, "order_by": "period"}
    rows: list[dict] = []
    while url:
        resp = s.get(url, params=params, auth=(api_key, ""), timeout=60)
        resp.raise_for_status()
        body = resp.json()
        for r in body.get("results", []):
            rows.append(
                {
                    "interval_start": _ts(r["interval_start"]),
                    "interval_end": _ts(r["interval_end"]),
                    "consumption_kwh": float(r["consumption"]),
                }
            )
        url, params = body.get("next"), None  # `next` already carries the query string
    return rows


def run(data_dir: Path, backfill_days: int = 30, overlap_hours: int = 48) -> int:
    """Incremental load: start from the latest stored reading minus an overlap.

    The overlap re-reads the last couple of days because smart meter data can
    arrive late; upsert() makes the re-read harmless.
    """
    api_key, mpan, serial = (os.environ.get(k) for k in ("OCTOPUS_API_KEY", "OCTOPUS_MPAN", "OCTOPUS_SERIAL"))
    if not (api_key and mpan and serial):
        log.warning("electricity: skipped (OCTOPUS_API_KEY, OCTOPUS_MPAN or OCTOPUS_SERIAL not set)")
        return 0
    last = high_watermark(data_dir, SOURCE, "interval_end")
    now = datetime.now(timezone.utc)
    start = (last.replace(tzinfo=timezone.utc) - timedelta(hours=overlap_hours)) if last else now - timedelta(days=backfill_days)
    rows = fetch(api_key, mpan, serial, start)
    written = upsert(data_dir, SOURCE, rows, key=["interval_start"], ts_column="interval_start")
    log.info("electricity: fetched %d readings from %s, %d new or changed", len(rows), start.date(), written)
    return written


def _ts(value: str) -> datetime:
    """Octopus returns local-offset ISO timestamps; store everything in UTC (naive)."""
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(timezone.utc).replace(tzinfo=None)
