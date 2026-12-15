import csv
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent
CSV_PATH = BASE_DIR / "data" / "cities_metadata.csv"

REQUIRED_COLUMNS = {
    "city_id",
    "city",
    "state",
    "region",
    "latitude",
    "longitude",
    "population_millions",
    "population_source",
    "who_pm25_24h",
    "who_pm10_24h",
}


def load_cities(file_path: Path = CSV_PATH) -> list[dict]:
    if not file_path.exists():
        raise FileNotFoundError(f"Metadata file not found: {file_path}")

    with open(file_path, mode="r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            raise ValueError("Metadata CSV is empty or missing a header row.")

        missing = REQUIRED_COLUMNS - set(reader.fieldnames)
        if missing:
            raise ValueError(f"Missing required columns in metadata CSV: {sorted(missing)}")

        cities = []
        seen_ids = set()
        seen_names = set()

        for row_num, row in enumerate(reader, start=2):
            city_id = int(row["city_id"])
            city_name = row["city"].strip()
            lat = float(row["latitude"])
            lon = float(row["longitude"])
            pop = float(row["population_millions"])
            pm25_limit = float(row["who_pm25_24h"])
            pm10_limit = float(row["who_pm10_24h"])

            if not city_name:
                raise ValueError(f"Row {row_num}: city name cannot be empty.")
            if city_id in seen_ids:
                raise ValueError(f"Row {row_num}: duplicate city_id {city_id}.")
            if city_name.lower() in seen_names:
                raise ValueError(f"Row {row_num}: duplicate city '{city_name}'.")
            if not (-90.0 <= lat <= 90.0):
                raise ValueError(f"Row {row_num}: invalid latitude {lat} for {city_name}.")
            if not (-180.0 <= lon <= 180.0):
                raise ValueError(f"Row {row_num}: invalid longitude {lon} for {city_name}.")
            if pop <= 0 or pm25_limit <= 0 or pm10_limit <= 0:
                raise ValueError(f"Row {row_num}: population and WHO limits must be positive.")

            seen_ids.add(city_id)
            seen_names.add(city_name.lower())

            cities.append({
                "city_id": city_id,
                "city": city_name,
                "state": row["state"].strip(),
                "region": row["region"].strip(),
                "latitude": lat,
                "longitude": lon,
                "population_millions": pop,
                "population_source": row["population_source"].strip(),
                "who_pm25_24h": pm25_limit,
                "who_pm10_24h": pm10_limit,
            })

    if not cities:
        raise ValueError("Metadata CSV contains headers but zero city rows.")

    return cities


if __name__ == "__main__":
    city_list = load_cities()
    print(f"Validated and loaded {len(city_list)} cities:\n")
    for c in city_list:
        print(
            f"[{c['city_id']}] {c['city']}, {c['state']} ({c['region']}) | "
            f"Lat: {c['latitude']}, Lon: {c['longitude']} | "
            f"Pop: {c['population_millions']}M | WHO 24h PM2.5: {c['who_pm25_24h']}"
        )