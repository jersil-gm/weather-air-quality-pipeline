import json
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
import requests

try:
    from src.load_metadata import load_cities
    from src.transform import flatten_and_validate_city
except ImportError:
    from load_metadata import load_cities
    from transform import flatten_and_validate_city

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DIR = BASE_DIR / "raw_data"

AQ_API_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WX_API_URL = "https://api.open-meteo.com/v1/forecast"


def fetch_json_with_retry(
    url: str,
    params: dict,
    max_retries: int = 3,
    timeout: int = 15,
) -> dict:
    """Send an HTTP GET request with timeout and exponential backoff retries."""
    last_error = None
    for attempt in range(1, max_retries + 1):
        try:
            response = requests.get(url, params=params, timeout=timeout)
            if response.status_code in (429, 500, 502, 503, 504):
                raise requests.HTTPError(
                    f"Transient HTTP {response.status_code}", response=response
                )
            response.raise_for_status()
            return response.json()
        except (requests.RequestException, ValueError) as exc:
            last_error = exc
            if attempt < max_retries:
                sleep_seconds = 2 ** (attempt - 1)  # 1s, then 2s
                print(f"  [Retry {attempt}/{max_retries - 1}] {exc} -> waiting {sleep_seconds}s...")
                time.sleep(sleep_seconds)
    raise RuntimeError(f"Failed after {max_retries} attempts: {last_error}")


def extract_all_cities(past_days: int = 2) -> dict:
    """
    Extract hourly Air Quality and Weather data for all configured cities,
    save raw JSON payloads, transform/validate rows, and return run summary.
    """
    started_at = datetime.now(timezone.utc)
    run_id = f"{started_at.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
    cities = load_cities()

    raw_records = []
    all_valid_rows = []
    all_quarantined_rows = []
    city_errors = []

    print(f"Starting extraction run_id={run_id} for {len(cities)} cities...")

    for city in cities:
        city_name = city["city"]
        try:
            aq_params = {
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "hourly": "pm10,pm2_5,us_aqi",
                "past_days": past_days,
                "forecast_days": 1,
                "timezone": "UTC",
            }
            wx_params = {
                "latitude": city["latitude"],
                "longitude": city["longitude"],
                "hourly": "temperature_2m,relative_humidity_2m,wind_speed_10m",
                "past_days": past_days,
                "forecast_days": 1,
                "timezone": "UTC",
            }

            aq_payload = fetch_json_with_retry(AQ_API_URL, aq_params)
            wx_payload = fetch_json_with_retry(WX_API_URL, wx_params)
            ingested_at = datetime.now(timezone.utc).isoformat()

            raw_records.append({
                "run_id": run_id,
                "ingested_at_utc": ingested_at,
                "city_metadata": city,
                "air_quality_raw": aq_payload,
                "weather_raw": wx_payload,
            })

            valid_rows, bad_rows = flatten_and_validate_city(
                city_meta=city,
                aq_payload=aq_payload,
                wx_payload=wx_payload,
                run_id=run_id,
                cutoff_utc=started_at.replace(minute=0, second=0, microsecond=0),
            )
            all_valid_rows.extend(valid_rows)
            all_quarantined_rows.extend(bad_rows)
            print(f"  [OK] {city_name}: {len(valid_rows)} valid rows, {len(bad_rows)} quarantined")

        except Exception as exc:
            error_msg = f"{city_name}: {exc}"
            city_errors.append(error_msg)
            print(f"  [ERROR] {error_msg}")

    # Save raw JSON snapshot before any database load
    date_folder = RAW_DIR / started_at.strftime("%Y-%m-%d")
    date_folder.mkdir(parents=True, exist_ok=True)
    raw_file_path = date_folder / f"run_{run_id}.json"

    with open(raw_file_path, mode="w", encoding="utf-8") as f:
        json.dump(
            {
                "run_id": run_id,
                "started_at_utc": started_at.isoformat(),
                "cities_attempted": len(cities),
                "cities_succeeded": len(cities) - len(city_errors),
                "records": raw_records,
            },
            f,
            indent=2,
        )

    ended_at = datetime.now(timezone.utc)
    if len(city_errors) == 0:
        status = "SUCCESS"
    elif len(city_errors) < len(cities):
        status = "PARTIAL"
    else:
        status = "FAILED"

    return {
        "run_id": run_id,
        "started_at_utc": started_at.isoformat(),
        "ended_at_utc": ended_at.isoformat(),
        "status": status,
        "raw_file": str(raw_file_path),
        "rows_valid": len(all_valid_rows),
        "rows_quarantined": len(all_quarantined_rows),
        "errors": city_errors,
        "valid_rows": all_valid_rows,
        "quarantined_rows": all_quarantined_rows,
    }


if __name__ == "__main__":
    result = extract_all_cities(past_days=2)
    print("\n--- Extraction Summary ---")
    print(f"Run ID      : {result['run_id']}")
    print(f"Status      : {result['status']}")
    print(f"Valid Rows  : {result['rows_valid']}")
    print(f"Quarantined : {result['rows_quarantined']}")
    print(f"Raw Saved   : {result['raw_file']}")
    if result["valid_rows"]:
        print("Latest Sample Row:", result["valid_rows"][-1])