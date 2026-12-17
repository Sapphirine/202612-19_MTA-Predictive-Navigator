import json
import os
import joblib
import requests
import numpy as np
import pandas as pd
from pathlib import Path
from sklearn.ensemble import RandomForestRegressor
from sklearn.pipeline import Pipeline
from sklearn.compose import ColumnTransformer
from sklearn.preprocessing import OrdinalEncoder
from sklearn.impute import SimpleImputer
from sklearn.model_selection import train_test_split
from sklearn.metrics import mean_absolute_error, r2_score

DATA_DIR = Path(__file__).parent.parent.parent / "data" / "historical" / "mta_training_data"
MODEL_DIR = Path(__file__).parent.parent.parent / "models"
WEATHER_API_KEY = os.getenv("WEATHER_API_KEY", "48ba85ae339ce64db3099f9d4f90a9c9")
WEATHER_URL = "https://api.openweathermap.org/data/2.5/weather?q=New+York&appid={}&units=metric"

NUMERIC_FEATURES = [
    "hour", "minute", "day_of_week", "is_weekend", "is_rush_hour",
    "avg_delay_window", "anomaly",
    "weather_temp", "weather_humidity", "weather_wind_speed",
    "weather_rain_1h", "weather_condition_code",
]
CATEGORICAL_FEATURES = ["route", "from_station", "to_station"]
WEATHER_COLS = ["weather_temp", "weather_humidity", "weather_wind_speed", "weather_rain_1h", "weather_condition_code"]


def fetch_weather(api_key: str) -> dict:
    """Fetch current NYC weather; returns feature dict or {} on failure."""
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
        print(f"Warning: weather API returned {resp.status_code}")
    except Exception as e:
        print(f"Warning: weather fetch failed ({e})")
    return {}


def load_data(data_dir: Path) -> pd.DataFrame:
    rows = []
    for f in sorted(data_dir.glob("*.json")):
        with open(f) as fh:
            for line in fh:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    return pd.DataFrame(rows)


def engineer_features(df: pd.DataFrame, weather: dict) -> pd.DataFrame:
    df = df.copy()

    # Rename to avoid collision with Python keyword
    df = df.rename(columns={"from": "from_station", "to": "to_station"})

    # Time features (convert UTC → NYC, GMT-4 in summer)
    ts = pd.to_datetime(df["timestamp"])
    if ts.dt.tz is None:
        ts = ts.dt.tz_localize("UTC")
    ts = ts.dt.tz_convert("America/New_York")

    df["hour"] = ts.dt.hour
    df["minute"] = ts.dt.minute
    df["day_of_week"] = ts.dt.dayofweek  # 0=Mon, 6=Sun
    df["is_weekend"] = (ts.dt.dayofweek >= 5).astype(int)
    df["is_rush_hour"] = (
        ((ts.dt.hour >= 7) & (ts.dt.hour < 10)) |
        ((ts.dt.hour >= 16) & (ts.dt.hour < 19))
    ).astype(int)

    df["anomaly"] = df["anomaly"].astype(int)

    # Apply weather snapshot to all training rows (all from same ~2-hr window)
    for col in WEATHER_COLS:
        df[col] = weather.get(col, np.nan)

    return df


def build_pipeline() -> Pipeline:
    numeric_transformer = Pipeline([
        ("imputer", SimpleImputer(strategy="median")),
    ])
    categorical_transformer = Pipeline([
        ("imputer", SimpleImputer(strategy="most_frequent")),
        # handle_unknown="use_encoded_value" maps unseen categories to -1 at predict time
        ("encoder", OrdinalEncoder(handle_unknown="use_encoded_value", unknown_value=-1)),
    ])
    preprocessor = ColumnTransformer([
        ("num", numeric_transformer, NUMERIC_FEATURES),
        ("cat", categorical_transformer, CATEGORICAL_FEATURES),
    ])
    return Pipeline([
        ("preprocessor", preprocessor),
        ("model", RandomForestRegressor(
            n_estimators=200,
            min_samples_leaf=5,
            n_jobs=-1,
            random_state=42,
        )),
    ])


def train():
    print("Loading training data...")
    df = load_data(DATA_DIR)
    print(f"  {len(df):,} records from {df['timestamp'].min()} → {df['timestamp'].max()}")

    print("Fetching weather data for training snapshot...")
    weather = fetch_weather(WEATHER_API_KEY)
    if weather:
        print(f"  {weather['weather_temp']}°C, humidity {weather['weather_humidity']}%, "
              f"wind {weather['weather_wind_speed']} m/s, rain {weather['weather_rain_1h']} mm")
    else:
        print("  Weather unavailable — weather features will be NaN (imputed during fit)")

    print("Engineering features...")
    df = engineer_features(df, weather)

    X = df[NUMERIC_FEATURES + CATEGORICAL_FEATURES]
    y = df["delay"]

    print(f"  Target — min: {y.min()}s, max: {y.max()}s, mean: {y.mean():.1f}s, "
          f"delayed (>0): {(y > 0).sum():,} / {len(y):,}")

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)

    print(f"Training RandomForest on {len(X_train):,} samples...")
    pipeline = build_pipeline()
    pipeline.fit(X_train, y_train)

    y_pred = pipeline.predict(X_test)
    mae = mean_absolute_error(y_test, y_pred)
    r2 = r2_score(y_test, y_pred)
    print(f"  Test MAE: {mae:.1f}s  |  R²: {r2:.3f}")

    # Compute per-weather-column medians from training data for use as inference fallback
    weather_fallback = {
        col: float(df[col].median()) if not df[col].isna().all() else 0.0
        for col in WEATHER_COLS
    }

    MODEL_DIR.mkdir(exist_ok=True)
    model_path = MODEL_DIR / "delay_model.joblib"
    joblib.dump({
        "pipeline": pipeline,
        "numeric_features": NUMERIC_FEATURES,
        "categorical_features": CATEGORICAL_FEATURES,
        "weather_fallback": weather_fallback,
    }, model_path)
    print(f"Model saved → {model_path}")
    return str(model_path)


if __name__ == "__main__":
    train()
