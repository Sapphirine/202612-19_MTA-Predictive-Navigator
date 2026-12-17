# Random forrest model report

## Training results

190,303 records  |  Test MAE: 0.3s  |  R²: 0.812
Weather: 25.89°C, 42% humidity, 9.26 m/s wind
MAE of 0.3s looks great numerically, but note the data is from one 1.5-hr evening window and ~99% of trips have zero delay — so the model is mainly learning "almost always on-time." It will improve dramatically with more diverse historical data (different hours, days, weather, incident events).

## Robustness to missing features
The pipeline uses SimpleImputer (median for numeric, most-frequent for categorical) inside a ColumnTransformer, so the model never crashes on NaN. The OrdinalEncoder uses unknown_value=-1 for unseen route/station codes.

## How to run

### Train
```bash
python src/ml/train.py
```

### Predict (with weather auto-fetched)
```bash
python src/ml/predictor.py
```
Or use DelayPredictor in code:

```bash
from src.ml.predictor import DelayPredictor

predictor = DelayPredictor()

# Full features
result = predictor.predict(route="A", from_station="A15N", to_station="A12N",
                           avg_delay_window=30.0, anomaly=True)

# Missing weather and avg_delay_window — both get imputed automatically
result = predictor.predict(route="4", from_station="640", to_station="631",
                           weather_override={})
# weather_override={} → uses training medians; omit it entirely → calls live API
```

### To improve accuracy
* More historical data — collect across different hours, weekdays/weekends, and seasons
* Historical weather — OpenWeatherMap's paid One Call API 3.0 timemachine endpoint lets you fetch weather for past timestamps so each training row gets its actual weather
* GTFS schedule data — you already have data/gtfs_static/; you could add "scheduled travel time" as a feature to detect if a trip is running ahead/behind schedule