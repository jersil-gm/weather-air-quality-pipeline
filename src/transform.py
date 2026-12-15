from datetime import datetime, timezone, timedelta

IST = timezone(timedelta(hours=5, minutes=30))


def parse_utc_timestamp(iso_str: str) -> datetime:
    """Parse an Open-Meteo ISO-8601 UTC string into a timezone-aware UTC datetime."""
    dt = datetime.fromisoformat(iso_str)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def flatten_and_validate_city(
    city_meta: dict,
    aq_payload: dict,
    wx_payload: dict,
    run_id: str,
    cutoff_utc: datetime | None = None,
) -> tuple[list[dict], list[dict]]:
    """
    Merge columnar Air Quality and Weather payloads for one city into
    validated hourly rows (fact_hourly) and rejected rows (quarantine).
    """
    if cutoff_utc is None:
        cutoff_utc = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)

    aq_hourly = aq_payload.get("hourly", {})
    wx_hourly = wx_payload.get("hourly", {})

    aq_times = aq_hourly.get("time", [])
    wx_times = wx_hourly.get("time", [])

    # Map weather readings by UTC timestamp string for O(1) lookup
    wx_by_time = {}
    for i, t_str in enumerate(wx_times):
        wx_by_time[t_str] = {
            "temperature_c": wx_hourly.get("temperature_2m", [None] * len(wx_times))[i],
            "humidity_pct": wx_hourly.get("relative_humidity_2m", [None] * len(wx_times))[i],
            "wind_speed_kmh": wx_hourly.get("wind_speed_10m", [None] * len(wx_times))[i],
        }

    valid_rows = []
    quarantined_rows = []
    seen_keys = set()

    for i, t_str in enumerate(aq_times):
        ts_utc = parse_utc_timestamp(t_str)

        # Exclude future forecast hours from observed hourly facts
        if ts_utc > cutoff_utc:
            continue

        pm25 = aq_hourly.get("pm2_5", [None] * len(aq_times))[i]
        pm10 = aq_hourly.get("pm10", [None] * len(aq_times))[i]
        us_aqi = aq_hourly.get("us_aqi", [None] * len(aq_times))[i]

        wx = wx_by_time.get(t_str, {})
        temp_c = wx.get("temperature_c")
        humidity = wx.get("humidity_pct")
        wind_kmh = wx.get("wind_speed_kmh")

        raw_record = {
            "city_id": city_meta["city_id"],
            "city": city_meta["city"],
            "timestamp_utc": ts_utc.isoformat(),
            "pm2_5": pm25,
            "pm10": pm10,
            "us_aqi": us_aqi,
            "temperature_c": temp_c,
            "humidity_pct": humidity,
            "wind_speed_kmh": wind_kmh,
        }

        # Data contract checks
        reason = None
        unique_key = (city_meta["city_id"], ts_utc.isoformat())

        if unique_key in seen_keys:
            reason = "duplicate_city_timestamp"
        elif any(v is None for v in (pm25, pm10, us_aqi, temp_c, humidity, wind_kmh)):
            reason = "missing_required_metric"
        elif pm25 < 0 or pm10 < 0 or us_aqi < 0:
            reason = "negative_pollution_value"
        elif not (0 <= humidity <= 100):
            reason = "humidity_out_of_range"
        elif wind_kmh < 0 or not (-50 <= temp_c <= 65):
            reason = "weather_out_of_range"

        if reason:
            quarantined_rows.append({
                "run_id": run_id,
                "city_id": city_meta["city_id"],
                "timestamp_utc": ts_utc.isoformat(),
                "reason": reason,
                "raw_payload": raw_record,
            })
            continue

        seen_keys.add(unique_key)
        ts_ist = ts_utc.astimezone(IST)

        valid_rows.append({
            "city_id": city_meta["city_id"],
            "timestamp_utc": ts_utc.isoformat(),
            "timestamp_ist": ts_ist.isoformat(),
            "date_ist": ts_ist.date().isoformat(),
            "pm2_5": float(pm25),
            "pm10": float(pm10),
            "us_aqi": int(us_aqi),
            "temperature_c": float(temp_c),
            "humidity_pct": float(humidity),
            "wind_speed_kmh": float(wind_kmh),
            "is_modelled": True,
        })

    return valid_rows, quarantined_rows


if __name__ == "__main__":
    # Quick local verification with 1 valid hour, 1 bad hour, and 1 future forecast hour
    sample_city = {"city_id": 1, "city": "Chennai"}
    sample_aq = {
        "hourly": {
            "time": ["2026-12-11T05:00", "2026-12-11T06:00", "2026-12-11T08:00"],
            "pm2_5": [14.2, -5.0, 16.0],
            "pm10": [28.5, 22.0, 30.1],
            "us_aqi": [55, 48, 60],
        }
    }
    sample_wx = {
        "hourly": {
            "time": ["2026-12-11T05:00", "2026-12-11T06:00", "2026-12-11T08:00"],
            "temperature_2m": [29.5, 30.1, 31.0],
            "relative_humidity_2m": [68.0, 65.0, 62.0],
            "wind_speed_10m": [12.4, 14.0, 15.2],
        }
    }
    fixed_cutoff = datetime(2026, 12, 11, 6, 0, tzinfo=timezone.utc)

    valid, bad = flatten_and_validate_city(
        sample_city, sample_aq, sample_wx, run_id="test_run_001", cutoff_utc=fixed_cutoff
    )
    print(f"Valid rows: {len(valid)} | Quarantined rows: {len(bad)}")
    print("Sample Valid Row:", valid[0])
    print("Sample Quarantined Row:", bad[0])