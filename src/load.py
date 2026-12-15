import json
import os
from datetime import date, datetime, timezone
from pathlib import Path
import psycopg
from dotenv import load_dotenv

try:
    from src.load_metadata import load_cities
    from src.extract import extract_all_cities
except ImportError:
    from load_metadata import load_cities
    from extract import extract_all_cities

BASE_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BASE_DIR / ".env")


def get_db_url() -> str:
    db_url = os.getenv("SUPABASE_DB_URL", "").strip()
    if not db_url:
        raise RuntimeError("SUPABASE_DB_URL is missing. Set it in .env or environment variables.")
    return db_url


def upsert_dim_city(cur: psycopg.Cursor, cities: list[dict]) -> int:
    sql = """
        INSERT INTO dim_city (
            city_id, city, state, region, latitude, longitude,
            population_millions, population_source, who_pm25_24h, who_pm10_24h
        )
        VALUES (
            %(city_id)s, %(city)s, %(state)s, %(region)s, %(latitude)s, %(longitude)s,
            %(population_millions)s, %(population_source)s, %(who_pm25_24h)s, %(who_pm10_24h)s
        )
        ON CONFLICT (city_id) DO UPDATE SET
            city = EXCLUDED.city,
            state = EXCLUDED.state,
            region = EXCLUDED.region,
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            population_millions = EXCLUDED.population_millions,
            population_source = EXCLUDED.population_source,
            who_pm25_24h = EXCLUDED.who_pm25_24h,
            who_pm10_24h = EXCLUDED.who_pm10_24h;
    """
    cur.executemany(sql, cities)
    return len(cities)


def upsert_fact_hourly(cur: psycopg.Cursor, rows: list[dict]) -> int:
    if not rows:
        return 0
    sql = """
        INSERT INTO fact_hourly (
            city_id, timestamp_utc, timestamp_ist, date_ist,
            pm2_5, pm10, us_aqi, temperature_c, humidity_pct,
            wind_speed_kmh, is_modelled, updated_at
        )
        VALUES (
            %(city_id)s, %(timestamp_utc)s, %(timestamp_ist)s, %(date_ist)s,
            %(pm2_5)s, %(pm10)s, %(us_aqi)s, %(temperature_c)s, %(humidity_pct)s,
            %(wind_speed_kmh)s, %(is_modelled)s, NOW()
        )
        ON CONFLICT (city_id, timestamp_utc) DO UPDATE SET
            timestamp_ist = EXCLUDED.timestamp_ist,
            date_ist = EXCLUDED.date_ist,
            pm2_5 = EXCLUDED.pm2_5,
            pm10 = EXCLUDED.pm10,
            us_aqi = EXCLUDED.us_aqi,
            temperature_c = EXCLUDED.temperature_c,
            humidity_pct = EXCLUDED.humidity_pct,
            wind_speed_kmh = EXCLUDED.wind_speed_kmh,
            is_modelled = EXCLUDED.is_modelled,
            updated_at = NOW();
    """
    cur.executemany(sql, rows)
    return len(rows)


def refresh_agg_city_daily(cur: psycopg.Cursor, affected_dates: list[date]) -> int:
    if not affected_dates:
        return 0
    sql = """
        INSERT INTO agg_city_daily (
            city_id, date_ist, avg_pm2_5, avg_pm10, max_us_aqi,
            avg_temp_c, avg_humidity_pct, avg_wind_speed_kmh,
            valid_hours, is_complete_day, breached_who_pm25, breached_who_pm10, updated_at
        )
        SELECT
            f.city_id,
            f.date_ist,
            ROUND(AVG(f.pm2_5)::numeric, 2)::double precision AS avg_pm2_5,
            ROUND(AVG(f.pm10)::numeric, 2)::double precision AS avg_pm10,
            MAX(f.us_aqi) AS max_us_aqi,
            ROUND(AVG(f.temperature_c)::numeric, 2)::double precision AS avg_temp_c,
            ROUND(AVG(f.humidity_pct)::numeric, 2)::double precision AS avg_humidity_pct,
            ROUND(AVG(f.wind_speed_kmh)::numeric, 2)::double precision AS avg_wind_speed_kmh,
            COUNT(*)::int AS valid_hours,
            (COUNT(*) = 24) AS is_complete_day,
            (AVG(f.pm2_5) > d.who_pm25_24h) AS breached_who_pm25,
            (AVG(f.pm10) > d.who_pm10_24h) AS breached_who_pm10,
            NOW() AS updated_at
        FROM fact_hourly f
        JOIN dim_city d ON f.city_id = d.city_id
        WHERE f.date_ist = ANY(%s)
        GROUP BY f.city_id, f.date_ist, d.who_pm25_24h, d.who_pm10_24h
        ON CONFLICT (city_id, date_ist) DO UPDATE SET
            avg_pm2_5 = EXCLUDED.avg_pm2_5,
            avg_pm10 = EXCLUDED.avg_pm10,
            max_us_aqi = EXCLUDED.max_us_aqi,
            avg_temp_c = EXCLUDED.avg_temp_c,
            avg_humidity_pct = EXCLUDED.avg_humidity_pct,
            avg_wind_speed_kmh = EXCLUDED.avg_wind_speed_kmh,
            valid_hours = EXCLUDED.valid_hours,
            is_complete_day = EXCLUDED.is_complete_day,
            breached_who_pm25 = EXCLUDED.breached_who_pm25,
            breached_who_pm10 = EXCLUDED.breached_who_pm10,
            updated_at = NOW();
    """
    cur.execute(sql, (affected_dates,))
    return cur.rowcount


def insert_quarantine(cur: psycopg.Cursor, quarantined_rows: list[dict]) -> int:
    if not quarantined_rows:
        return 0
    sql = """
        INSERT INTO quarantine (run_id, city_id, timestamp_utc, reason, raw_payload)
        VALUES (%s, %s, %s, %s, %s::jsonb);
    """
    params = [
        (
            r["run_id"],
            r.get("city_id"),
            r.get("timestamp_utc"),
            r["reason"],
            json.dumps(r["raw_payload"]),
        )
        for r in quarantined_rows
    ]
    cur.executemany(sql, params)
    return len(params)


def log_pipeline_run(cur: psycopg.Cursor, run_meta: dict) -> None:
    sql = """
        INSERT INTO pipeline_runs (
            run_id, started_at_utc, ended_at_utc,
            rows_in, rows_rejected, rows_loaded, status, error_summary
        )
        VALUES (
            %(run_id)s, %(started_at_utc)s, %(ended_at_utc)s,
            %(rows_in)s, %(rows_rejected)s, %(rows_loaded)s, %(status)s, %(error_summary)s
        )
        ON CONFLICT (run_id) DO UPDATE SET
            ended_at_utc = EXCLUDED.ended_at_utc,
            rows_in = EXCLUDED.rows_in,
            rows_rejected = EXCLUDED.rows_rejected,
            rows_loaded = EXCLUDED.rows_loaded,
            status = EXCLUDED.status,
            error_summary = EXCLUDED.error_summary;
    """
    cur.execute(sql, run_meta)


def run_etl(past_days: int = 2) -> dict:
    cities = load_cities()
    extract_result = extract_all_cities(past_days=past_days)

    valid_rows = extract_result["valid_rows"]
    quarantined_rows = extract_result["quarantined_rows"]
    affected_dates = sorted({date.fromisoformat(r["date_ist"]) for r in valid_rows})

    db_url = get_db_url()
    with psycopg.connect(db_url) as conn:
        with conn.cursor() as cur:
            dim_count = upsert_dim_city(cur, cities)
            fact_count = upsert_fact_hourly(cur, valid_rows)
            agg_count = refresh_agg_city_daily(cur, affected_dates)
            quarantine_count = insert_quarantine(cur, quarantined_rows)

            ended_at = datetime.now(timezone.utc).isoformat()
            error_summary = "; ".join(extract_result["errors"]) if extract_result["errors"] else None

            log_pipeline_run(
                cur,
                {
                    "run_id": extract_result["run_id"],
                    "started_at_utc": extract_result["started_at_utc"],
                    "ended_at_utc": ended_at,
                    "rows_in": len(valid_rows) + len(quarantined_rows),
                    "rows_rejected": quarantine_count,
                    "rows_loaded": fact_count,
                    "status": extract_result["status"],
                    "error_summary": error_summary,
                },
            )
        conn.commit()

    return {
        "run_id": extract_result["run_id"],
        "status": extract_result["status"],
        "dim_city_upserted": dim_count,
        "fact_hourly_upserted": fact_count,
        "agg_city_daily_upserted": agg_count,
        "quarantined_inserted": quarantine_count,
    }


if __name__ == "__main__":
    summary = run_etl(past_days=2)
    print("\n--- Warehouse Load Summary ---")
    for k, v in summary.items():
        print(f"{k}: {v}")