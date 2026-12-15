import requests

url = "https://air-quality-api.open-meteo.com/v1/air-quality"

params = {
    "latitude": 13.0827,
    "longitude": 80.2707,
    "hourly": "pm10,pm2_5,us_aqi",
    "forecast_days": 1
}

response = requests.get(url, params=params, timeout=10)
print("Status Code:", response.status_code)

if response.status_code == 200:
    data = response.json()
    print("Top-level keys:", list(data.keys()))

    hourly = data["hourly"]
    print("Hourly keys:", list(hourly.keys()))

    for i in range(3):
        t = hourly["time"][i]
        pm25 = hourly["pm2_5"][i]
        pm10 = hourly["pm10"][i]
        aqi = hourly["us_aqi"][i]
        print(f"Hour {i}: {t} | PM2.5: {pm25} | PM10: {pm10} | AQI: {aqi}")