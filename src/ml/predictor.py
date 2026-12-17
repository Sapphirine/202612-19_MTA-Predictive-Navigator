import os
import joblib
import requests
import numpy as np
import pandas as pd
from pathlib import Path
from datetime import datetime

MODEL_PATH = Path(__file__).parent.parent.parent / "models" / "delay_model.joblib"
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "48ba85ae339ce64db3099f9d4f90a9c9")
WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather?q=New+York&appid={}&units=metric"


class DelayPredictor:
    """
    Predicts MTA subway delay (seconds) for a trip segment.

    All inputs except route/from_station/to_station are optional:
    - Missing numeric features (avg_delay_window, weather fields) are imputed
      using medians learned during training.
    - Unseen station/route codes are handled by OrdinalEncoder (mapped to -1).
    """

    def __init__(self, model_path: str = None):
        path = Path(model_path) if model_path else MODEL_PATH
        artifact = joblib.load(path)
        self.pipeline = artifact["pipeline"]
        self.numeric_features = artifact["numeric_features"]
        self.categorical_features = artifact["categorical_features"]
        self.weather_fallback = artifact["weather_fallback"]

    def _fetch_weather(self, api_key: str) -> dict:
        try:
            resp = requests.get(WEATHER_URL.format(api_key), timeout=5)
            if resp.status_code == 200:
                d = resp.json()
                return {
                    "weather_temp": d["main"]["temp"],
                    "weather_humidity": d["main"]["humidity"],
                    "weather_wind_speed": d["wind"]["speed"],
                    "weather_rain_1h": d.get("rain", {}).get("1h", 0.0),
                    "weather_condition_code": d["weather"][0]["id"],
                }
        except Exception:
            pass
        return {}

    def predict(
        self,
        route: str,
        from_station: str,
        to_station: str,
        avg_delay_window: float = None,
        anomaly: bool = False,
        timestamp: datetime = None,
        weather_api_key: str = None,
        weather_override: dict = None,
    ) -> dict:
        """
        Parameters
        ----------
        route            : MTA route id, e.g. "A", "4", "L"
        from_station     : GTFS stop id for origin, e.g. "A15N"
        to_station       : GTFS stop id for destination, e.g. "A12N"
        avg_delay_window : rolling average delay (seconds) seen on this route recently
        anomaly          : True if a service anomaly is currently active
        timestamp        : timezone-aware datetime; defaults to now()
        weather_api_key  : override the default API key
        weather_override : supply weather dict directly (skips API call); keys:
                           weather_temp, weather_humidity, weather_wind_speed,
                           weather_rain_1h, weather_condition_code

        Returns
        -------
        dict with delay_seconds, delay_minutes, weather_source
        """
        ts = timestamp or datetime.now().astimezone()

        hour = ts.hour
        minute = ts.minute
        dow = ts.weekday()
        is_weekend = int(dow >= 5)
        is_rush = int((7 <= hour < 10) or (16 <= hour < 19))

        if weather_override is not None:
            # Caller supplied a dict (even empty) — use it, fill missing keys from fallback
            weather = {**self.weather_fallback, **weather_override}
            weather_source = "override" if weather_override else "imputed (training medians)"
        else:
            weather = self._fetch_weather(weather_api_key or WEATHER_API_KEY)
            weather_source = "api" if weather else "imputed (training medians)"
            if not weather:
                weather = self.weather_fallback

        row = {
            "hour": hour,
            "minute": minute,
            "day_of_week": dow,
            "is_weekend": is_weekend,
            "is_rush_hour": is_rush,
            "avg_delay_window": avg_delay_window if avg_delay_window is not None else np.nan,
            "anomaly": int(anomaly),
            "weather_temp": weather.get("weather_temp", np.nan),
            "weather_humidity": weather.get("weather_humidity", np.nan),
            "weather_wind_speed": weather.get("weather_wind_speed", np.nan),
            "weather_rain_1h": weather.get("weather_rain_1h", np.nan),
            "weather_condition_code": weather.get("weather_condition_code", np.nan),
            "route": route,
            "from_station": from_station,
            "to_station": to_station,
        }

        X = pd.DataFrame([row])[self.numeric_features + self.categorical_features]
        delay_sec = float(self.pipeline.predict(X)[0])

        return {
            "delay_seconds": round(delay_sec),
            "delay_minutes": round(delay_sec / 60, 1),
            "weather_source": weather_source,
        }


if __name__ == "__main__":
    predictor = DelayPredictor()
    result = predictor.predict(
        route="A",
        from_station="A15N",
        to_station="A12N",
        avg_delay_window=0.0,
    )
    print(f"Predicted delay: {result['delay_seconds']}s ({result['delay_minutes']} min)")
    print(f"Weather source: {result['weather_source']}")

    # Example: predict with missing avg_delay_window and no weather
    result2 = predictor.predict(
        route="4",
        from_station="640",
        to_station="631",
        weather_override={},  # force imputation
    )
    print(f"\nWith missing features — delay: {result2['delay_seconds']}s, weather: {result2['weather_source']}")
