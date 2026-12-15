# Databricks notebook source
# MAGIC %md
# MAGIC # Weather & Air Quality Medallion Lakehouse (Bronze -> Silver -> Gold)
# MAGIC **Author:** Jersil G M
# MAGIC **Architecture:** Delta Lake Medallion Pipeline on Databricks Unity Catalog

# COMMAND ----------

from datetime import datetime, timezone
import uuid
import requests
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, IntegerType, StringType, DoubleType, TimestampType
)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Initialize Unity Catalog Schema & Run Metadata

# COMMAND ----------

CATALOG = "workspace"
SCHEMA = "weather_aqi"
RUN_ID = f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:6]}"
INGESTED_AT = datetime.now(timezone.utc)

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"USE {CATALOG}.{SCHEMA}")

CITIES = [
    {"city_id": 1, "city": "Chennai",   "state": "Tamil Nadu",  "region": "South", "lat": 13.0827, "lon": 80.2707, "who_pm25": 15.0},
    {"city_id": 2, "city": "Bengaluru", "state": "Karnataka",   "region": "South", "lat": 12.9716, "lon": 77.5946, "who_pm25": 15.0},
    {"city_id": 3, "city": "Mumbai",    "state": "Maharashtra", "region": "West",  "lat": 19.0760, "lon": 72.8777, "who_pm25": 15.0},
    {"city_id": 4, "city": "Delhi",     "state": "Delhi",       "region": "North", "lat": 28.7041, "lon": 77.1025, "who_pm25": 15.0},
    {"city_id": 5, "city": "Hyderabad", "state": "Telangana",   "region": "South", "lat": 17.3850, "lon": 78.4867, "who_pm25": 15.0},
    {"city_id": 6, "city": "Kolkata",   "state": "West Bengal", "region": "East",  "lat": 22.5726, "lon": 88.3639, "who_pm25": 15.0},
]

print(f"Initialized Medallion Run: {RUN_ID} in {CATALOG}.{SCHEMA}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. BRONZE LAYER: Raw API Ingestion into Delta Lake (Append-Only)

# COMMAND ----------

def fetch_city_raw_rows(city_meta: dict, past_days: int = 2) -> list[dict]:
    aq_url = (
        f"https://air-quality-api.open-meteo.com/v1/air-quality"
        f"?latitude={city_meta['lat']}&longitude={city_meta['lon']}"
        f"&hourly=pm2_5,pm10,us_aqi&timezone=UTC&past_days={past_days}&forecast_days=1"
    )
    wx_url = (
        f"https://api.open-meteo.com/v1/forecast"
        f"?latitude={city_meta['lat']}&longitude={city_meta['lon']}"
        f"&hourly=temperature_2m,relative_humidity_2m,wind_speed_10m&timezone=UTC&past_days={past_days}&forecast_days=1"
    )
    aq_data = requests.get(aq_url, timeout=20).json().get("hourly", {})
    wx_data = requests.get(wx_url, timeout=20).json().get("hourly", {})

    wx_lookup = {
        t: (
            wx_data.get("temperature_2m", [])[i],
            wx_data.get("relative_humidity_2m", [])[i],
            wx_data.get("wind_speed_10m", [])[i],
        )
        for i, t in enumerate(wx_data.get("time", []))
    }

    rows = []
    for i, t_str in enumerate(aq_data.get("time", [])):
        temp, hum, wind = wx_lookup.get(t_str, (None, None, None))
        rows.append({
            "run_id": RUN_ID,
            "ingested_at_utc": INGESTED_AT,
            "city_id": city_meta["city_id"],
            "city": city_meta["city"],
            "state": city_meta["state"],
            "region": city_meta["region"],
            "who_pm25_limit": city_meta["who_pm25"],
            "raw_timestamp_utc": t_str,
            "pm2_5": float(aq_data["pm2_5"][i]) if aq_data["pm2_5"][i] is not None else None,
            "pm10": float(aq_data["pm10"][i]) if aq_data["pm10"][i] is not None else None,
            "us_aqi": int(aq_data["us_aqi"][i]) if aq_data["us_aqi"][i] is not None else None,
            "temperature_c": float(temp) if temp is not None else None,
            "humidity_pct": float(hum) if hum is not None else None,
            "wind_speed_kmh": float(wind) if wind is not None else None,
        })
    return rows

bronze_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("ingested_at_utc", TimestampType(), False),
    StructField("city_id", IntegerType(), False),
    StructField("city", StringType(), False),
    StructField("state", StringType(), False),
    StructField("region", StringType(), False),
    StructField("who_pm25_limit", DoubleType(), False),
    StructField("raw_timestamp_utc", StringType(), False),
    StructField("pm2_5", DoubleType(), True),
    StructField("pm10", DoubleType(), True),
    StructField("us_aqi", IntegerType(), True),
    StructField("temperature_c", DoubleType(), True),
    StructField("humidity_pct", DoubleType(), True),
    StructField("wind_speed_kmh", DoubleType(), True),
])

all_raw = []
for c in CITIES:
    all_raw.extend(fetch_city_raw_rows(c))

df_bronze_batch = spark.createDataFrame(all_raw, schema=bronze_schema)
df_bronze_batch.write.format("delta").mode("append").saveAsTable("bronze_raw_readings")

print(f"Bronze layer appended: {df_bronze_batch.count()} raw rows.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. SILVER LAYER: Cleansing, Timezone Normalization, Quarantine & Deduplication

# COMMAND ----------

df_bronze_latest = spark.table("bronze_raw_readings").filter(F.col("run_id") == RUN_ID)

# Parse UTC timestamp, filter out future forecast hours, and convert to IST (+05:30)
df_parsed = (
    df_bronze_latest
    .withColumn("timestamp_utc", F.to_timestamp("raw_timestamp_utc", "yyyy-MM-dd'T'HH:mm"))
    .filter(F.col("timestamp_utc") <= F.current_timestamp())
    .withColumn("timestamp_ist", F.from_utc_timestamp("timestamp_utc", "Asia/Kolkata"))
    .withColumn("date_ist", F.to_date("timestamp_ist"))
)

# Data Quality Contract evaluation
quality_condition = (
    F.col("pm2_5").isNotNull()
    & F.col("pm10").isNotNull()
    & F.col("us_aqi").isNotNull()
    & F.col("temperature_c").isNotNull()
    & (F.col("pm2_5") >= 0)
    & (F.col("pm10") >= 0)
    & (F.col("humidity_pct").between(0, 100))
)

df_valid = (
    df_parsed
    .filter(quality_condition)
    .withColumn(
        "aqi_category",
        F.when(F.col("us_aqi") <= 50, "Good")
        .when(F.col("us_aqi") <= 100, "Moderate")
        .when(F.col("us_aqi") <= 150, "Unhealthy for Sensitive Groups")
        .when(F.col("us_aqi") <= 200, "Unhealthy")
        .when(F.col("us_aqi") <= 300, "Very Unhealthy")
        .otherwise("Hazardous")
    )
    .withColumn("exceeds_who_pm25", F.col("pm2_5") > F.col("who_pm25_limit"))
    .dropDuplicates(["city_id", "timestamp_utc"])
)

df_quarantine = (
    df_parsed
    .filter(~quality_condition)
    .withColumn("quarantine_reason", F.lit("failed_silver_data_contract"))
)

if df_quarantine.count() > 0:
    df_quarantine.write.format("delta").mode("append").saveAsTable("silver_quarantine")

# Idempotent Upsert (MERGE INTO) into Silver Delta table
df_valid.createOrReplaceTempView("stg_silver_valid")

spark.sql("""
CREATE TABLE IF NOT EXISTS silver_hourly_cleaned (
    city_id INT,
    city STRING,
    state STRING,
    region STRING,
    timestamp_utc TIMESTAMP,
    timestamp_ist TIMESTAMP,
    date_ist DATE,
    pm2_5 DOUBLE,
    pm10 DOUBLE,
    us_aqi INT,
    aqi_category STRING,
    exceeds_who_pm25 BOOLEAN,
    temperature_c DOUBLE,
    humidity_pct DOUBLE,
    wind_speed_kmh DOUBLE,
    run_id STRING,
    updated_at_utc TIMESTAMP
) USING DELTA
""")

spark.sql("""
MERGE INTO silver_hourly_cleaned AS target
USING stg_silver_valid AS source
ON target.city_id = source.city_id AND target.timestamp_utc = source.timestamp_utc
WHEN MATCHED THEN UPDATE SET
    target.pm2_5 = source.pm2_5,
    target.pm10 = source.pm10,
    target.us_aqi = source.us_aqi,
    target.aqi_category = source.aqi_category,
    target.exceeds_who_pm25 = source.exceeds_who_pm25,
    target.temperature_c = source.temperature_c,
    target.humidity_pct = source.humidity_pct,
    target.wind_speed_kmh = source.wind_speed_kmh,
    target.run_id = source.run_id,
    target.updated_at_utc = current_timestamp()
WHEN NOT MATCHED THEN INSERT (
    city_id, city, state, region, timestamp_utc, timestamp_ist, date_ist,
    pm2_5, pm10, us_aqi, aqi_category, exceeds_who_pm25,
    temperature_c, humidity_pct, wind_speed_kmh, run_id, updated_at_utc
) VALUES (
    source.city_id, source.city, source.state, source.region,
    source.timestamp_utc, source.timestamp_ist, source.date_ist,
    source.pm2_5, source.pm10, source.us_aqi, source.aqi_category, source.exceeds_who_pm25,
    source.temperature_c, source.humidity_pct, source.wind_speed_kmh,
    source.run_id, current_timestamp()
)
""")

print(f"Silver layer merged: {df_valid.count()} clean rows | Quarantined: {df_quarantine.count()} rows.")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. GOLD LAYER: City-Day Business Aggregations & WHO Compliance KPIs

# COMMAND ----------

df_gold_daily = (
    spark.table("silver_hourly_cleaned")
    .groupBy("city_id", "city", "state", "region", "date_ist")
    .agg(
        F.count("*").alias("observed_hours"),
        F.round(F.avg("pm2_5"), 2).alias("avg_pm25"),
        F.round(F.max("pm2_5"), 2).alias("max_pm25"),
        F.round(F.avg("pm10"), 2).alias("avg_pm10"),
        F.round(F.avg("us_aqi"), 1).alias("avg_us_aqi"),
        F.max("us_aqi").alias("peak_us_aqi"),
        F.sum(F.when(F.col("exceeds_who_pm25"), 1).otherwise(0)).alias("who_exceedance_hours"),
        F.round(F.avg("temperature_c"), 2).alias("avg_temp_c"),
        F.round(F.avg("humidity_pct"), 1).alias("avg_humidity_pct"),
        F.round(F.avg("wind_speed_kmh"), 1).alias("avg_wind_kmh"),
    )
    .withColumn(
        "daily_health_advisory",
        F.when(F.col("avg_us_aqi") <= 50, "Safe")
        .when(F.col("avg_us_aqi") <= 100, "Moderate")
        .when(F.col("avg_us_aqi") <= 150, "Sensitive Groups Alert")
        .otherwise("Unhealthy Air Alert")
    )
    .withColumn("gold_refreshed_at_utc", F.current_timestamp())
)

df_gold_daily.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("gold_city_daily_kpis")

display(
    spark.table("gold_city_daily_kpis")
    .orderBy(F.col("date_ist").desc(), F.col("avg_us_aqi").desc())
)