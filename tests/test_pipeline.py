from datetime import datetime, timezone
from pathlib import Path
import pytest

from src.load_metadata import load_cities
from src.transform import flatten_and_validate_city, parse_utc_timestamp


def test_load_cities_validates_default_csv():
    cities = load_cities()
    assert len(cities) == 6
    assert cities[0]["city_id"] == 1
    assert cities[0]["city"] == "Chennai"
    assert cities[0]["who_pm25_24h"] == 15.0


def test_load_cities_fails_fast_on_invalid_latitude(tmp_path: Path):
    bad_csv = tmp_path / "bad_cities.csv"
    bad_csv.write_text(
        "city_id,city,state,region,latitude,longitude,population_millions,population_source,who_pm25_24h,who_pm10_24h\n"
        "1,Chennai,Tamil Nadu,South,130.827,80.2707,12.1,UN 2024,15.0,45.0\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="invalid latitude"):
        load_cities(bad_csv)


def test_load_cities_fails_fast_on_duplicate_id(tmp_path: Path):
    dup_csv = tmp_path / "dup_cities.csv"
    dup_csv.write_text(
        "city_id,city,state,region,latitude,longitude,population_millions,population_source,who_pm25_24h,who_pm10_24h\n"
        "1,Chennai,Tamil Nadu,South,13.0827,80.2707,12.1,UN 2024,15.0,45.0\n"
        "1,Delhi,Delhi,North,28.7041,77.1025,33.8,UN 2024,15.0,45.0\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="duplicate city_id"):
        load_cities(dup_csv)


def test_utc_to_ist_conversion():
    dt_utc = parse_utc_timestamp("2026-12-15T00:00")
    assert dt_utc.tzinfo == timezone.utc

    city_meta = {"city_id": 1, "city": "Chennai"}
    aq = {"hourly": {"time": ["2026-12-15T00:00"], "pm2_5": [12.0], "pm10": [24.0], "us_aqi": [50]}}
    wx = {"hourly": {"time": ["2026-12-15T00:00"], "temperature_2m": [28.0], "relative_humidity_2m": [70.0], "wind_speed_10m": [10.0]}}

    valid, bad = flatten_and_validate_city(
        city_meta, aq, wx, run_id="test_tz", cutoff_utc=datetime(2026, 12, 15, 0, 0, tzinfo=timezone.utc)
    )
    assert len(valid) == 1
    assert len(bad) == 0
    assert valid[0]["timestamp_ist"] == "2026-12-15T05:30:00+05:30"
    assert valid[0]["date_ist"] == "2026-12-15"


def test_quarantine_and_future_forecast_filtering():
    city_meta = {"city_id": 4, "city": "Delhi"}
    aq = {
        "hourly": {
            "time": [
                "2026-12-15T04:00",  # Valid
                "2026-12-15T05:00",  # Negative PM2.5 -> Quarantine
                "2026-12-15T06:00",  # Missing metric -> Quarantine
                "2026-12-15T07:00",  # Humidity > 100 -> Quarantine
                "2026-12-15T09:00",  # Future hour (> cutoff 07:00) -> Skipped
            ],
            "pm2_5": [45.0, -3.5, None, 50.0, 55.0],
            "pm10": [80.0, 70.0, 75.0, 85.0, 90.0],
            "us_aqi": [125, 110, 115, 130, 140],
        }
    }
    wx = {
        "hourly": {
            "time": [
                "2026-12-15T04:00",
                "2026-12-15T05:00",
                "2026-12-15T06:00",
                "2026-12-15T07:00",
                "2026-12-15T09:00",
            ],
            "temperature_2m": [18.0, 19.0, 20.0, 21.0, 22.0],
            "relative_humidity_2m": [60.0, 62.0, 64.0, 115.0, 58.0],
            "wind_speed_10m": [8.0, 7.5, 7.0, 6.5, 9.0],
        }
    }
    cutoff = datetime(2026, 12, 15, 7, 0, tzinfo=timezone.utc)

    valid, bad = flatten_and_validate_city(city_meta, aq, wx, run_id="test_rules", cutoff_utc=cutoff)

    assert len(valid) == 1
    assert valid[0]["timestamp_utc"] == "2026-12-15T04:00:00+00:00"

    assert len(bad) == 3
    reasons = [row["reason"] for row in bad]
    assert reasons == [
        "negative_pollution_value",
        "missing_required_metric",
        "humidity_out_of_range",
    ]