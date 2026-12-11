from datetime import datetime, timedelta, timezone

import duckdb
import pytest
import responses

from ingest import octopus, weather
from ingest.store import high_watermark, upsert

CONSUMPTION = "https://api.octopus.energy/v1/electricity-meter-points/123/meters/ABC/consumption/"


def reading(start: datetime, kwh: float) -> dict:
    end = start + timedelta(minutes=30)
    return {"consumption": kwh, "interval_start": start.strftime("%Y-%m-%dT%H:%M:%SZ"), "interval_end": end.strftime("%Y-%m-%dT%H:%M:%SZ")}


def rows_in(data_dir, source):
    files = [str(f) for f in sorted((data_dir / "bronze" / source).glob("*.parquet"))]
    return duckdb.connect().execute("SELECT count(*) FROM read_parquet(?)", [files]).fetchone()[0]


@pytest.fixture
def octopus_env(monkeypatch):
    monkeypatch.setenv("OCTOPUS_API_KEY", "sk_test_secret")
    monkeypatch.setenv("OCTOPUS_MPAN", "123")
    monkeypatch.setenv("OCTOPUS_SERIAL", "ABC")


@responses.activate
def test_fetch_follows_pagination():
    t0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
    responses.get(CONSUMPTION, json={"results": [reading(t0, 0.2)], "next": CONSUMPTION + "?page=2"})
    responses.get(CONSUMPTION + "?page=2", json={"results": [reading(t0 + timedelta(minutes=30), 0.3)], "next": None})
    rows = octopus.fetch("key", "123", "ABC", t0)
    assert [r["consumption_kwh"] for r in rows] == [0.2, 0.3]
    assert rows[0]["interval_start"] == datetime(2026, 12, 1, 0, 0)


def test_upsert_is_idempotent_and_newest_wins(tmp_path):
    t = datetime(2026, 12, 1, 0, 0)
    first = [{"interval_start": t, "interval_end": t + timedelta(minutes=30), "consumption_kwh": 0.2}]
    assert upsert(tmp_path, "electricity", first, ["interval_start"], "interval_start") == 1
    assert upsert(tmp_path, "electricity", first, ["interval_start"], "interval_start") == 0
    corrected = [dict(first[0], consumption_kwh=0.25)]
    upsert(tmp_path, "electricity", corrected, ["interval_start"], "interval_start")
    con = duckdb.connect()
    val = con.execute(f"SELECT consumption_kwh FROM read_parquet('{tmp_path}/bronze/electricity/2026-12.parquet')").fetchall()
    assert val == [(0.25,)]


def test_upsert_splits_by_month(tmp_path):
    rows = [
        {"interval_start": datetime(2026, 11, 30, 23, 30), "interval_end": datetime(2026, 12, 1), "consumption_kwh": 0.1},
        {"interval_start": datetime(2026, 12, 1, 0, 0), "interval_end": datetime(2026, 12, 1, 0, 30), "consumption_kwh": 0.2},
    ]
    upsert(tmp_path, "electricity", rows, ["interval_start"], "interval_start")
    names = sorted(p.name for p in (tmp_path / "bronze" / "electricity").glob("*.parquet"))
    assert names == ["2026-11.parquet", "2026-12.parquet"]
    assert high_watermark(tmp_path, "electricity", "interval_end") == datetime(2026, 12, 1, 0, 30)


@responses.activate
def test_incremental_run_starts_from_watermark_with_overlap(tmp_path, octopus_env):
    last = datetime(2026, 12, 5, 12, 0)
    upsert(tmp_path, "electricity", [{"interval_start": last - timedelta(minutes=30), "interval_end": last, "consumption_kwh": 0.4}], ["interval_start"], "interval_start")
    responses.get(CONSUMPTION, json={"results": [reading(datetime(2026, 12, 5, 12, 0, tzinfo=timezone.utc), 0.5)], "next": None})
    octopus.run(tmp_path, overlap_hours=48)
    sent = responses.calls[0].request.url
    assert "period_from=2026-12-03T12%3A00%3A00Z" in sent  # watermark minus 48 hours
    assert rows_in(tmp_path, "electricity") == 2


def test_octopus_skips_cleanly_without_secrets(tmp_path, monkeypatch, caplog):
    for k in ("OCTOPUS_API_KEY", "OCTOPUS_MPAN", "OCTOPUS_SERIAL"):
        monkeypatch.delenv(k, raising=False)
    assert octopus.run(tmp_path) == 0
    assert "skipped" in caplog.text


@responses.activate
def test_api_key_never_logged(tmp_path, octopus_env, caplog):
    from ingest.run import main
    responses.get(CONSUMPTION, status=401)
    caplog.set_level("DEBUG")
    main(["--data-dir", str(tmp_path)])
    assert "sk_test_secret" not in caplog.text
    assert "electricity: failed: HTTPError 401" in caplog.text


@responses.activate
def test_weather_keeps_observations_only(tmp_path, monkeypatch):
    monkeypatch.setenv("WEATHER_LATITUDE", "1")
    monkeypatch.setenv("WEATHER_LONGITUDE", "2")
    now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    times = [(now + timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M") for h in (-2, -1, 0, 1, 2)]
    hourly = {"time": times, **{h: [1.0] * 5 for h in weather.HOURLY}}
    responses.get(weather.API, json={"hourly": hourly})
    weather.run(tmp_path)
    assert rows_in(tmp_path, "weather") == 3  # the two future forecast hours are dropped
