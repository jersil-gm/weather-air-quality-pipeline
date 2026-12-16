import os
from datetime import datetime, timedelta, timezone
import altair as alt
import numpy as np
import pandas as pd
import psycopg
import streamlit as st
from dotenv import load_dotenv

load_dotenv()

st.set_page_config(
    page_title="India Metro Weather & AQI Monitor",
    page_icon="🌦️",
    layout="wide",
)

IST = timezone(timedelta(hours=5, minutes=30))
WHO_PM25_LIMIT = 15.0
CITIES = ["Chennai", "Bengaluru", "Mumbai", "Delhi", "Hyderabad", "Kolkata"]

# Lightweight accent styling built cleanly on top of native dark theme
st.markdown(
    """
    <style>
    div[data-testid="stMetric"] {
        background-color: #131C31;
        border: 1px solid #263554;
        border-left: 4px solid #38BDF8;
        padding: 14px 16px;
        border-radius: 10px;
    }
    .pipeline-card {
        background-color: #131C31;
        border: 1px solid #2B426B;
        border-top: 3px solid #38BDF8;
        border-radius: 10px;
        padding: 16px 18px;
        margin-bottom: 10px;
    }
    .pipeline-card h4 {
        margin: 0 0 6px 0;
        font-size: 0.8rem;
        text-transform: uppercase;
        letter-spacing: 0.06em;
        color: #38BDF8;
    }
    .pipeline-card .big-val {
        font-size: 1.15rem;
        font-weight: 700;
        color: #F8FAFC;
        margin-bottom: 4px;
    }
    .pipeline-card .sub-val {
        font-size: 0.84rem;
        color: #CBD5E1;
    }
    .badge-live {
        display: inline-block;
        background-color: #064E3B;
        color: #6EE7B7;
        border: 1px solid #10B981;
        padding: 3px 12px;
        border-radius: 999px;
        font-size: 0.82rem;
        font-weight: 600;
    }
    .badge-demo {
        display: inline-block;
        background-color: #78350F;
        color: #FDE68A;
        border: 1px solid #F59E0B;
        padding: 3px 12px;
        border-radius: 999px;
        font-size: 0.82rem;
        font-weight: 600;
    }
    </style>
    """,
    unsafe_allow_html=True,
)


def classify_aqi(aqi: float) -> str:
    if aqi <= 50:
        return "Good"
    if aqi <= 100:
        return "Moderate"
    if aqi <= 150:
        return "Unhealthy (Sensitive)"
    if aqi <= 200:
        return "Unhealthy"
    return "Very Unhealthy"


def get_db_url() -> str | None:
    db_url = os.getenv("SUPABASE_DB_URL")
    if db_url:
        return db_url
    try:
        return st.secrets.get("SUPABASE_DB_URL", None)
    except Exception:
        return None


def compute_next_schedule(last_extract_utc: datetime, cadence_hours: int = 1) -> tuple[datetime, str]:
    now_utc = datetime.now(timezone.utc)
    candidate = last_extract_utc.replace(minute=0, second=0, microsecond=0) + timedelta(hours=cadence_hours)
    while candidate <= now_utc:
        candidate += timedelta(hours=cadence_hours)
    remaining = candidate - now_utc
    mins_left = max(1, int(remaining.total_seconds() // 60))
    hours_left, rem_mins = divmod(mins_left, 60)
    countdown = f"in {hours_left}h {rem_mins}m" if hours_left > 0 else f"in {rem_mins} mins"
    return candidate, countdown


def style_dark_chart(chart: alt.Chart) -> alt.Chart:
    return (
        chart.configure(background="#131C31")
        .configure_axis(
            gridColor="#263554",
            domainColor="#475569",
            tickColor="#475569",
            labelColor="#E2E8F0",
            titleColor="#F8FAFC",
        )
        .configure_legend(
            labelColor="#F8FAFC",
            titleColor="#38BDF8",
            orient="top",
        )
        .configure_view(strokeWidth=0)
    )


def generate_fallback_data() -> tuple[pd.DataFrame, int, datetime]:
    rng = np.random.default_rng(42)
    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    prev_run = now - timedelta(hours=1)
    hours = [now - timedelta(hours=h) for h in range(47, -1, -1)]
    baselines = {
        "Chennai": (24.0, 30.5, 74.0, 15.0),
        "Bengaluru": (19.0, 24.0, 62.0, 12.0),
        "Mumbai": (34.0, 29.0, 70.0, 16.0),
        "Delhi": (92.0, 18.5, 58.0, 9.0),
        "Hyderabad": (28.0, 27.5, 55.0, 11.0),
        "Kolkata": (56.0, 25.0, 68.0, 10.0),
    }
    records = []
    for city, (base_pm25, base_temp, base_hum, base_wind) in baselines.items():
        for ts in hours:
            diurnal = np.sin((ts.hour / 24.0) * 2 * np.pi)
            pm25 = max(5.0, round(base_pm25 + diurnal * 8 + rng.normal(0, 3.5), 2))
            pm10 = round(pm25 * 1.65, 2)
            us_aqi = int(min(300, max(15, pm25 * 2.2)))
            records.append(
                {
                    "city": city,
                    "timestamp_utc": ts,
                    "ingested_at": now if ts == now else prev_run,
                    "pm2_5": pm25,
                    "pm10": pm10,
                    "us_aqi": us_aqi,
                    "temperature_c": round(base_temp + diurnal * 3.2 + rng.normal(0, 0.6), 1),
                    "humidity_pct": round(min(100.0, max(20.0, base_hum - diurnal * 8)), 1),
                    "wind_speed_kmh": round(max(2.0, base_wind + rng.normal(0, 2.0)), 1),
                }
            )
    return pd.DataFrame(records), 3, now


@st.cache_data(ttl=300)
def load_warehouse_data() -> tuple[pd.DataFrame, int, str, datetime]:
    db_url = get_db_url()
    if not db_url:
        df_demo, q_count, last_run = generate_fallback_data()
        return df_demo, q_count, "Demo Preview (SUPABASE_DB_URL not set)", last_run

    try:
        with psycopg.connect(db_url, connect_timeout=8) as conn:
            cols_df = pd.read_sql(
                """
                SELECT table_name, column_name
                FROM information_schema.columns
                WHERE table_schema = 'public'
                """,
                conn,
            )
            if cols_df.empty:
                raise RuntimeError("No tables found in public schema.")

            table_cols = cols_df.groupby("table_name")["column_name"].apply(set).to_dict()
            fact_table = None
            for t_name, cols in table_cols.items():
                if "quarantine" in t_name.lower():
                    continue
                if {"pm2_5", "temperature_c"} & cols:
                    fact_table = t_name
                    break

            if not fact_table:
                raise RuntimeError(f"Could not match weather/AQI columns across tables: {list(table_cols.keys())}")

            fact_cols = table_cols[fact_table]
            ts_col = "timestamp_utc" if "timestamp_utc" in fact_cols else next(
                (c for c in fact_cols if "time" in c or "timestamp" in c), "timestamp_utc"
            )

            dim_table = None
            if "city" not in fact_cols and "city_name" not in fact_cols and "city_id" in fact_cols:
                for t_name, cols in table_cols.items():
                    if t_name != fact_table and "city_id" in cols and ({"city", "city_name"} & cols):
                        dim_table = t_name
                        break

            if dim_table:
                dim_city_col = "city" if "city" in table_cols[dim_table] else "city_name"
                query = f"""
                    SELECT c.{dim_city_col} AS city, f.*
                    FROM {fact_table} f
                    JOIN {dim_table} c ON f.city_id = c.city_id
                    ORDER BY f.{ts_col} DESC
                    LIMIT 2000
                """
            else:
                query = f"""
                    SELECT * FROM {fact_table}
                    ORDER BY {ts_col} DESC
                    LIMIT 2000
                """

            df = pd.read_sql(query, conn)
            if "city" not in df.columns and "city_name" in df.columns:
                df = df.rename(columns={"city_name": "city"})
            if ts_col != "timestamp_utc":
                df = df.rename(columns={ts_col: "timestamp_utc"})

            df["timestamp_utc"] = pd.to_datetime(df["timestamp_utc"], utc=True)

            audit_col = next((c for c in ["ingested_at", "loaded_at", "created_at", "updated_at"] if c in df.columns), None)
            if audit_col:
                df[audit_col] = pd.to_datetime(df[audit_col], utc=True)
                last_extract_utc = df[audit_col].max().to_pydatetime()
            else:
                last_extract_utc = df["timestamp_utc"].max().to_pydatetime()

            q_count = 0
            q_tables = [t for t in table_cols.keys() if "quarantine" in t.lower()]
            if q_tables:
                q_df = pd.read_sql(f"SELECT COUNT(*) AS cnt FROM {q_tables[0]}", conn)
                q_count = int(q_df["cnt"].iloc[0])

            return df, q_count, f"Live Supabase ({fact_table})", last_extract_utc
    except Exception as exc:
        df_demo, q_count, last_run = generate_fallback_data()
        return df_demo, q_count, f"Demo Preview ({exc})", last_run


def extract_two_snapshots(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, datetime, datetime, str]:
    audit_col = next((c for c in ["ingested_at", "loaded_at", "created_at", "updated_at"] if c in df.columns), None)

    if audit_col:
        sorted_runs = df[audit_col].dropna().sort_values(ascending=False).unique()
        run_clusters: list[pd.Timestamp] = []
        for ts in sorted_runs:
            if not run_clusters or (run_clusters[-1] - ts) > timedelta(minutes=5):
                run_clusters.append(ts)
            if len(run_clusters) == 2:
                break

        if len(run_clusters) == 2:
            latest_run_ts, prev_run_ts = run_clusters[0], run_clusters[1]
            latest_batch = df[
                (df[audit_col] <= latest_run_ts) & (df[audit_col] >= latest_run_ts - timedelta(minutes=5))
            ]
            prev_batch = df[
                (df[audit_col] <= prev_run_ts) & (df[audit_col] >= prev_run_ts - timedelta(minutes=5))
            ]
            latest_snap = latest_batch.sort_values("timestamp_utc").groupby("city", as_index=False).last()
            prev_snap = prev_batch.sort_values("timestamp_utc").groupby("city", as_index=False).last()
            return (
                latest_snap,
                prev_snap,
                latest_run_ts.to_pydatetime(),
                prev_run_ts.to_pydatetime(),
                "Extract Batch Run",
            )

    unique_obs = sorted(df["timestamp_utc"].dropna().unique(), reverse=True)
    latest_obs = unique_obs[0]
    prev_obs = unique_obs[1] if len(unique_obs) > 1 else unique_obs[0]
    latest_snap = df[df["timestamp_utc"] == latest_obs].groupby("city", as_index=False).last()
    prev_snap = df[df["timestamp_utc"] == prev_obs].groupby("city", as_index=False).last()
    return (
        latest_snap,
        prev_snap,
        pd.Timestamp(latest_obs).to_pydatetime(),
        pd.Timestamp(prev_obs).to_pydatetime(),
        "Hourly Telemetry Snapshot",
    )


df_all, quarantine_count, source_status, last_extract_utc = load_warehouse_data()
is_live = source_status.startswith("Live Supabase")

latest_obs_ts = df_all["timestamp_utc"].max()
audit_col = next((c for c in ["ingested_at", "loaded_at", "created_at", "updated_at"] if c in df_all.columns), None)
if audit_col:
    latest_batch_df = df_all[df_all[audit_col] >= (last_extract_utc - timedelta(minutes=5))]
else:
    latest_batch_df = df_all[df_all["timestamp_utc"] == latest_obs_ts]

next_run_utc, countdown_str = compute_next_schedule(last_extract_utc, cadence_hours=1)
last_extract_ist = last_extract_utc.astimezone(IST)
next_run_ist = next_run_utc.astimezone(IST)

latest_snap_df, prev_snap_df, latest_diff_ts, prev_diff_ts, diff_mode = extract_two_snapshots(df_all)

# Sidebar Controls
st.sidebar.title("⚙️ Pipeline Controls")
available_cities = sorted(df_all["city"].unique().tolist()) if "city" in df_all.columns else CITIES
selected_city = st.sidebar.selectbox("Select Metro City", available_cities, index=0)
hours_window = st.sidebar.radio("Hourly Trend Window", [24, 48, 72], index=1, format_func=lambda h: f"Last {h} Hours")

if st.sidebar.button("🔄 Refresh Warehouse Data", type="primary", use_container_width=True):
    st.cache_data.clear()
    st.rerun()

st.sidebar.markdown("---")
st.sidebar.markdown(f"**Source:** `{source_status}`")
st.sidebar.markdown("**Orchestration:** GitHub Actions (Hourly Cron)")
st.sidebar.markdown("**Lakehouse:** Databricks (`workspace.weather_aqi`)")

# Header
st.title("🌦️ India Metro Weather & Air Quality Monitor")
badge_html = (
    f"<span class='badge-live'>● {source_status}</span>"
    if is_live
    else f"<span class='badge-demo'>● {source_status}</span>"
)
st.markdown(
    f"{badge_html} &nbsp;&nbsp; Latest Telemetry Timestamp: **{latest_obs_ts.astimezone(IST).strftime('%d %b %Y, %I:%M %p IST')}**",
    unsafe_allow_html=True,
)
st.write("")

# 3-Card Pipeline Extract & Schedule Tracker
e1, e2, e3 = st.columns(3)
with e1:
    st.markdown(
        f"""
        <div class="pipeline-card">
            <h4>⏱️ Last Extract Completed</h4>
            <div class="big-val">{last_extract_ist.strftime('%d %b %Y, %I:%M %p IST')}</div>
            <div class="sub-val">UTC: {last_extract_utc.strftime('%Y-%m-%d %H:%M UTC')}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with e2:
    cities_captured = latest_batch_df["city"].nunique() if "city" in latest_batch_df.columns else 6
    avg_batch_pm25 = latest_batch_df["pm2_5"].mean() if not latest_batch_df.empty else 0.0
    st.markdown(
        f"""
        <div class="pipeline-card">
            <h4>📦 Captured in Last Extract</h4>
            <div class="big-val">{len(latest_batch_df)} Hourly Rows ({cities_captured} Cities)</div>
            <div class="sub-val">Batch Mean PM2.5: {avg_batch_pm25:.1f} µg/m³ | Quarantined: {quarantine_count}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )
with e3:
    st.markdown(
        f"""
        <div class="pipeline-card">
            <h4>🗓️ Next Scheduled Extract</h4>
            <div class="big-val">{next_run_ist.strftime('%d %b %Y, %I:%M %p IST')} ({countdown_str})</div>
            <div class="sub-val">UTC: {next_run_utc.strftime('%Y-%m-%d %H:%M UTC')} • GitHub Actions</div>
        </div>
        """,
        unsafe_allow_html=True,
    )

with st.expander("🔍 Inspect Exact Data Captured in the Latest Extract Batch", expanded=False):
    display_cols = [
        c
        for c in ["city", "timestamp_utc", "pm2_5", "pm10", "us_aqi", "temperature_c", "humidity_pct", "wind_speed_kmh"]
        if c in latest_batch_df.columns
    ]
    st.dataframe(latest_batch_df[display_cols].sort_values("city"), use_container_width=True, hide_index=True)

st.markdown("---")

# Filter for selected city
city_df = df_all[df_all["city"] == selected_city].sort_values("timestamp_utc").copy()
cutoff_ts = latest_obs_ts - timedelta(hours=hours_window)
city_window_df = city_df[city_df["timestamp_utc"] >= cutoff_ts].copy()

latest_row = city_df.iloc[-1]
prev_row = city_df.iloc[-2] if len(city_df) > 1 else latest_row

# Top City KPI Cards
st.subheader(f"📍 Live Conditions — {selected_city}")
col1, col2, col3, col4, col5 = st.columns(5)
col1.metric(
    "PM2.5 (µg/m³)",
    f"{latest_row['pm2_5']:.1f}",
    f"{latest_row['pm2_5'] - prev_row['pm2_5']:+.1f} vs prev hr",
    delta_color="inverse",
)
col2.metric(
    "US AQI",
    f"{int(latest_row['us_aqi'])}",
    classify_aqi(latest_row["us_aqi"]),
    delta_color="off",
)
col3.metric(
    "Temperature",
    f"{latest_row['temperature_c']:.1f} °C",
    f"{latest_row['temperature_c'] - prev_row['temperature_c']:+.1f} °C",
)
col4.metric("Humidity", f"{latest_row['humidity_pct']:.0f}%")
col5.metric("Wind Speed", f"{latest_row['wind_speed_kmh']:.1f} km/h")

st.write("")

# Tabs
tab1, tab2, tab3, tab4 = st.tabs(
    [
        "🔄 Extract-over-Extract Diff",
        "📈 Hourly Trends (1-Hr)",
        "🏙️ 6-City Comparison",
        "🛡️ Data Quality & Health",
    ]
)

with tab1:
    st.subheader(f"🔄 What Changed Between Extracts — {selected_city}")
    st.caption(
        f"Comparison Mode: **{diff_mode}** | "
        f"Previous Extract: **{prev_diff_ts.astimezone(IST).strftime('%d %b %Y, %I:%M %p IST')}** → "
        f"Latest Extract: **{latest_diff_ts.astimezone(IST).strftime('%d %b %Y, %I:%M %p IST')}**"
    )

    city_latest_s = latest_snap_df[latest_snap_df["city"] == selected_city]
    city_prev_s = prev_snap_df[prev_snap_df["city"] == selected_city]

    if not city_latest_s.empty and not city_prev_s.empty:
        cur = city_latest_s.iloc[0]
        prv = city_prev_s.iloc[0]

        d1, d2, d3, d4, d5 = st.columns(5)
        d1.metric(
            "Temperature Change",
            f"{cur['temperature_c']:.1f} °C",
            f"{cur['temperature_c'] - prv['temperature_c']:+.1f} °C (was {prv['temperature_c']:.1f}°C)",
        )
        d2.metric(
            "PM2.5 Change",
            f"{cur['pm2_5']:.1f} µg/m³",
            f"{cur['pm2_5'] - prv['pm2_5']:+.1f} (was {prv['pm2_5']:.1f})",
            delta_color="inverse",
        )
        d3.metric(
            "US AQI Change",
            f"{int(cur['us_aqi'])}",
            f"{int(cur['us_aqi'] - prv['us_aqi']):+d} (was {int(prv['us_aqi'])})",
            delta_color="inverse",
        )
        d4.metric(
            "Humidity Change",
            f"{cur['humidity_pct']:.0f}%",
            f"{cur['humidity_pct'] - prv['humidity_pct']:+.0f}% (was {prv['humidity_pct']:.0f}%)",
        )
        d5.metric(
            "Wind Speed Change",
            f"{cur['wind_speed_kmh']:.1f} km/h",
            f"{cur['wind_speed_kmh'] - prv['wind_speed_kmh']:+.1f} km/h (was {prv['wind_speed_kmh']:.1f})",
        )

    st.markdown("### All 6 Metro Cities — Previous Extract vs. Latest Extract Table")
    merged_diff = pd.merge(
        prev_snap_df[["city", "temperature_c", "pm2_5", "us_aqi", "humidity_pct"]],
        latest_snap_df[["city", "temperature_c", "pm2_5", "us_aqi", "humidity_pct"]],
        on="city",
        suffixes=("_prev", "_curr"),
    )
    if not merged_diff.empty:
        diff_table = pd.DataFrame(
            {
                "City": merged_diff["city"],
                "Prev Temp (°C)": merged_diff["temperature_c_prev"].round(1),
                "Latest Temp (°C)": merged_diff["temperature_c_curr"].round(1),
                "Temp Δ (°C)": (merged_diff["temperature_c_curr"] - merged_diff["temperature_c_prev"]).round(1),
                "Prev PM2.5": merged_diff["pm2_5_prev"].round(1),
                "Latest PM2.5": merged_diff["pm2_5_curr"].round(1),
                "PM2.5 Δ": (merged_diff["pm2_5_curr"] - merged_diff["pm2_5_prev"]).round(1),
                "Prev US AQI": merged_diff["us_aqi_prev"].astype(int),
                "Latest US AQI": merged_diff["us_aqi_curr"].astype(int),
                "AQI Δ": (merged_diff["us_aqi_curr"] - merged_diff["us_aqi_prev"]).astype(int),
            }
        ).sort_values("City")
        st.dataframe(diff_table, use_container_width=True, hide_index=True)

with tab2:
    st.subheader(f"{selected_city} — Hourly PM2.5 vs. WHO Guideline ({WHO_PM25_LIMIT} µg/m³)")
    pm_long = city_window_df[["timestamp_utc", "pm2_5"]].copy()
    pm_long["WHO Safe Limit (15 µg/m³)"] = WHO_PM25_LIMIT
    pm_melted = pm_long.melt("timestamp_utc", var_name="Metric", value_name="Concentration")

    pm_chart = (
        alt.Chart(pm_melted)
        .mark_line(strokeWidth=2.5)
        .encode(
            x=alt.X("timestamp_utc:T", title="Time (UTC)"),
            y=alt.Y("Concentration:Q", title="PM2.5 (µg/m³)"),
            color=alt.Color(
                "Metric:N",
                scale=alt.Scale(
                    domain=["pm2_5", "WHO Safe Limit (15 µg/m³)"],
                    range=["#FB7185", "#38BDF8"],
                ),
            ),
            tooltip=["timestamp_utc:T", "Metric:N", "Concentration:Q"],
        )
        .properties(height=300)
    )
    st.altair_chart(style_dark_chart(pm_chart), use_container_width=True)

    st.subheader(f"{selected_city} — Hourly Temperature (°C) & Humidity (%)")
    wx_melted = city_window_df[["timestamp_utc", "temperature_c", "humidity_pct"]].melt(
        "timestamp_utc", var_name="Metric", value_name="Value"
    )
    wx_chart = (
        alt.Chart(wx_melted)
        .mark_line(strokeWidth=2.5)
        .encode(
            x=alt.X("timestamp_utc:T", title="Time (UTC)"),
            y=alt.Y("Value:Q", title="Value (°C / %)"),
            color=alt.Color(
                "Metric:N",
                scale=alt.Scale(
                    domain=["temperature_c", "humidity_pct"],
                    range=["#FBBF24", "#34D399"],
                ),
            ),
            tooltip=["timestamp_utc:T", "Metric:N", "Value:Q"],
        )
        .properties(height=280)
    )
    st.altair_chart(style_dark_chart(wx_chart), use_container_width=True)

with tab3:
    st.subheader("Cross-City Air Quality Summary (Selected Window)")
    window_all = df_all[df_all["timestamp_utc"] >= cutoff_ts].copy()
    window_all["who_breach"] = window_all["pm2_5"] > WHO_PM25_LIMIT

    summary = (
        window_all.groupby("city", as_index=False)
        .agg(
            observed_hours=("pm2_5", "count"),
            avg_pm25=("pm2_5", "mean"),
            peak_pm25=("pm2_5", "max"),
            avg_us_aqi=("us_aqi", "mean"),
            who_exceedance_hours=("who_breach", "sum"),
            avg_temp_c=("temperature_c", "mean"),
        )
        .sort_values("avg_us_aqi", ascending=False)
    )
    summary["avg_pm25"] = summary["avg_pm25"].round(2)
    summary["peak_pm25"] = summary["peak_pm25"].round(2)
    summary["avg_us_aqi"] = summary["avg_us_aqi"].round(1)
    summary["avg_temp_c"] = summary["avg_temp_c"].round(1)

    bar_chart = (
        alt.Chart(summary)
        .mark_bar(cornerRadiusTopLeft=6, cornerRadiusTopRight=6, color="#38BDF8")
        .encode(
            x=alt.X("city:N", sort="-y", title="Metro City"),
            y=alt.Y("avg_pm25:Q", title="Average PM2.5 (µg/m³)"),
            tooltip=["city", "avg_pm25", "peak_pm25", "avg_us_aqi", "who_exceedance_hours"],
        )
        .properties(height=280)
    )
    st.altair_chart(style_dark_chart(bar_chart), use_container_width=True)
    st.dataframe(summary, use_container_width=True, hide_index=True)

with tab4:
    st.subheader("ETL Contract & Warehouse Observability")
    m1, m2, m3 = st.columns(3)
    m1.metric("Valid Hourly Rows Loaded", f"{len(df_all):,}")
    m2.metric("Quarantined Invalid Rows", f"{quarantine_count:,}")
    m3.metric("Monitored Metro Cities", f"{df_all['city'].nunique()}")

    st.markdown("**Latest Warehouse Records (Supabase PostgreSQL)**")
    st.dataframe(
        city_window_df.sort_values("timestamp_utc", ascending=False),
        use_container_width=True,
        hide_index=True,
    )