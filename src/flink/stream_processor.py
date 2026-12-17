from __future__ import annotations

import json
import os
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

import redis as _redis_lib
import requests
from google.transit import gtfs_realtime_pb2
from kafka import KafkaProducer
from pyflink.common.typeinfo import Types
from pyflink.datastream import StreamExecutionEnvironment

env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(1)

_REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
_EDGES_REDIS_KEY = "mta:realtime_edges"
_EDGES_TTL_S = 90   # 3× the 30-second polling interval; stale data expires automatically

try:
    _redis = _redis_lib.Redis.from_url(_REDIS_URL, decode_responses=True)
    _redis.ping()
    print("[Redis] Connected.")
except Exception as _re:
    _redis = None
    print(f"[Redis] Unavailable at startup ({_re}). Will retry each cycle.")

_KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
_MTA_EDGES_TOPIC = "mta_edges"

try:
    _kafka_producer = KafkaProducer(
        bootstrap_servers=_KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
        linger_ms=50,   # small batch window to reduce per-edge overhead
    )
    print(f"[Kafka] Producer connected to {_KAFKA_BROKERS}.")
except Exception as _ke:
    _kafka_producer = None
    print(f"[Kafka] Unavailable at startup ({_ke}). Will retry each cycle.")

FEEDS = [
    "nyct%2Fgtfs-ace",
    "nyct%2Fgtfs-bdfm",
    "nyct%2Fgtfs-g",
    "nyct%2Fgtfs-jz",
    "nyct%2Fgtfs-nqrw",
    "nyct%2Fgtfs-l",
    "nyct%2Fgtfs",
    "nyct%2Fgtfs-si"
]

BASE_URL = "https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/"

# --------------------------------------------------------------------------- #
# Blend config                                                                  #
# --------------------------------------------------------------------------- #

# API confidence weights by edge_status: how much of the final delay comes
# from MTA's real-time estimate vs the ML model prediction.
_API_WEIGHT_BY_STATUS = {
    "current":  0.80,   # train is on this segment — strong real-time signal
    "upcoming": 0.60,   # scheduled — model adds meaningful forward-looking value
    "past":     0.70,   # already departed — moderate trust, useful for siblings
}
_DEFAULT_API_WEIGHT = 0.65   # fallback for unknown/other statuses

# A route is flagged as anomalous when its mean absolute delay exceeds this.
_ANOMALY_THRESHOLD_S = 300   # 5 minutes

# --------------------------------------------------------------------------- #
# ML predictor — optional, graceful degradation if unavailable                 #
# --------------------------------------------------------------------------- #

try:
    import numpy as _np
    import pandas as _pd
    from src.ml.predictor import DelayPredictor as _DelayPredictor
    _predictor = _DelayPredictor()
    print("[ML] Delay predictor loaded successfully.")
except Exception as _e:
    _predictor = None
    _np = None
    _pd = None
    print(f"[ML] Predictor unavailable ({_e}). Using MTA API delays only.")


def _blend_delays(edges: list[dict]) -> list[dict]:
    """
    Blends MTA API delay estimates with ML model predictions.

    For each edge:
      - travel_time < 0 (no API timing): 100% ML prediction.
      - Otherwise: weighted sum, weights depend on edge_status.

    Adds a ``ml_delay`` field (int, seconds) to every edge for observability.
    Updates ``delay``, ``weight``, and ``status`` in-place on a copy.
    Falls back to original values if prediction fails.
    """
    if not edges or _predictor is None:
        return edges

    # Compute per-route mean delay as a rolling-window proxy.
    route_delays: dict[str, list[float]] = defaultdict(list)
    for e in edges:
        if e.get("travel_time", -1) >= 0:
            route_delays[e.get("route", "")].append(float(e.get("delay", 0)))

    route_avg: dict[str, float] = {
        route: sum(ds) / len(ds)
        for route, ds in route_delays.items()
        if ds
    }

    # Fetch current weather once for the whole batch.
    # Falls back to training-time medians if the API is unreachable.
    _wkey = os.getenv("WEATHER_API_KEY", "48ba85ae339ce64db3099f9d4f90a9c9")
    weather = _predictor._fetch_weather(_wkey) or _predictor.weather_fallback

    ts = datetime.now().astimezone()
    hour, minute, dow = ts.hour, ts.minute, ts.weekday()
    is_weekend = int(dow >= 5)
    is_rush = int((7 <= hour < 10) or (16 <= hour < 19))

    # Build a single DataFrame for batch inference (avoids per-row overhead).
    rows = []
    for e in edges:
        route = e.get("route", "")
        avg_dw = route_avg.get(route, _np.nan)
        anomaly = int(route_avg.get(route, 0.0) > _ANOMALY_THRESHOLD_S)
        rows.append({
            "hour": hour,
            "minute": minute,
            "day_of_week": dow,
            "is_weekend": is_weekend,
            "is_rush_hour": is_rush,
            "avg_delay_window": avg_dw,
            "anomaly": anomaly,
            "weather_temp": weather.get("weather_temp", _np.nan),
            "weather_humidity": weather.get("weather_humidity", _np.nan),
            "weather_wind_speed": weather.get("weather_wind_speed", _np.nan),
            "weather_rain_1h": weather.get("weather_rain_1h", 0.0),
            "weather_condition_code": weather.get("weather_condition_code", _np.nan),
            "route": route,
            "from_station": e.get("from", ""),
            "to_station": e.get("to", ""),
        })

    try:
        feats = _predictor.numeric_features + _predictor.categorical_features
        X = _pd.DataFrame(rows)[feats]
        ml_delays = _predictor.pipeline.predict(X).tolist()
    except Exception as exc:
        print(f"[ML] Batch prediction failed ({exc}). Keeping API delays.")
        return edges

    blended_edges = []
    for e, ml_delay in zip(edges, ml_delays):
        e = dict(e)  # copy — never mutate the original
        api_delay = float(e.get("delay", 0) or 0)
        travel_time = e.get("travel_time", -1)
        edge_status = e.get("edge_status", "unknown")

        if travel_time < 0:
            # MTA provided no timing info for this edge — rely entirely on ML.
            blended = ml_delay
        else:
            api_w = _API_WEIGHT_BY_STATUS.get(edge_status, _DEFAULT_API_WEIGHT)
            blended = api_w * api_delay + (1.0 - api_w) * ml_delay

        blended = round(blended)
        e["delay"] = blended
        e["ml_delay"] = round(float(ml_delay))
        e["status"] = get_status(blended)
        if travel_time >= 0:
            e["weight"] = travel_time + max(blended, 0)

        blended_edges.append(e)

    return blended_edges


# --------------------------------------------------------------------------- #
# GTFS-RT helpers (unchanged)                                                   #
# --------------------------------------------------------------------------- #

def get_time(stop, field):
    if stop.HasField(field):
        obj = getattr(stop, field)
        if obj.time:
            return obj.time
    return None

def get_delay(stop):
    if stop.HasField("arrival") and stop.arrival.delay is not None:
        return stop.arrival.delay
    if stop.HasField("departure") and stop.departure.delay is not None:
        return stop.departure.delay
    return 0

def get_status(delay):
    if delay < 0:
        return "early"
    if delay == 0:
        return "on_time"
    return "delayed"

def get_edge_status(now, dep_time, arr_time):
    if dep_time is None or arr_time is None:
        return "unknown"
    if now < dep_time:
        return "upcoming"
    if dep_time <= now <= arr_time:
        return "current"
    return "past"

def fetch_all_data():
    edges = []
    now = int(time.time())

    for feed in FEEDS:
        try:
            url = BASE_URL + feed
            response = requests.get(url, timeout=10)

            feed_msg = gtfs_realtime_pb2.FeedMessage()
            feed_msg.ParseFromString(response.content)

            for entity in feed_msg.entity:
                if entity.HasField("trip_update"):
                    trip = entity.trip_update

                    trip_id = trip.trip.trip_id
                    route_id = trip.trip.route_id
                    stops = list(trip.stop_time_update)

                    for i in range(len(stops) - 1):
                        s1 = stops[i]
                        s2 = stops[i + 1]

                        from_departure_time = get_time(s1, "departure")
                        if from_departure_time is None:
                            from_departure_time = get_time(s1, "arrival")

                        to_arrival_time = get_time(s2, "arrival")
                        if to_arrival_time is None:
                            to_arrival_time = get_time(s2, "departure")

                        if from_departure_time is not None and to_arrival_time is not None:
                            travel_time = to_arrival_time - from_departure_time
                        else:
                            travel_time = -1

                        delay = get_delay(s2)
                        status = get_status(delay)

                        if from_departure_time is not None:
                            eta_to_from = from_departure_time - now
                        else:
                            eta_to_from = None

                        if to_arrival_time is not None:
                            eta_to_to = to_arrival_time - now
                        else:
                            eta_to_to = None

                        edge_status = get_edge_status(now, from_departure_time, to_arrival_time)

                        if travel_time >= 0:
                            weight = travel_time + max(delay, 0)
                        else:
                            weight = -1

                        edges.append(json.dumps({
                            "trip_id": trip_id,
                            "route": route_id,
                            "from": s1.stop_id,
                            "to": s2.stop_id,
                            "from_stop_sequence": s1.stop_sequence,
                            "to_stop_sequence": s2.stop_sequence,
                            "from_departure_time": from_departure_time,
                            "to_arrival_time": to_arrival_time,
                            "travel_time": travel_time,
                            "delay": delay,
                            "status": status,
                            "current_time": now,
                            "eta_to_from": eta_to_from,
                            "eta_to_to": eta_to_to,
                            "edge_status": edge_status,
                            "weight": weight
                        }))

        except Exception as e:
            print("Error:", e)

    return edges

def parse(x):
    d = json.loads(x)
    return (
        d["trip_id"],
        d["route"],
        d["from"],
        d["to"],
        d["from_stop_sequence"],
        d["to_stop_sequence"],
        d["from_departure_time"],
        d["to_arrival_time"],
        d["travel_time"],
        d["delay"],
        d["status"],
        d["current_time"],
        d["eta_to_from"],
        d["eta_to_to"],
        d["edge_status"],
        d["weight"]
    )

def passthrough(x):
    (
        trip_id,
        route,
        src,
        dst,
        from_stop_sequence,
        to_stop_sequence,
        from_departure_time,
        to_arrival_time,
        travel_time,
        delay,
        status,
        current_time,
        eta_to_from,
        eta_to_to,
        edge_status,
        weight
    ) = x

    return {
        "trip_id": trip_id,
        "route": route,
        "from": src,
        "to": dst,
        "from_stop_sequence": from_stop_sequence,
        "to_stop_sequence": to_stop_sequence,
        "from_departure_time": from_departure_time,
        "to_arrival_time": to_arrival_time,
        "travel_time": travel_time,
        "delay": delay,
        "status": status,
        "current_time": current_time,
        "eta_to_from": eta_to_from,
        "eta_to_to": eta_to_to,
        "edge_status": edge_status,
        "weight": weight
    }

# --------------------------------------------------------------------------- #
# Main loop                                                                     #
# --------------------------------------------------------------------------- #

while True:
    print("Fetching new data...")

    ds = env.from_collection(fetch_all_data(), type_info=Types.STRING())

    parsed = ds.map(
        parse,
        output_type=Types.TUPLE([
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.STRING(),
            Types.INT(),
            Types.INT(),
            Types.LONG(),
            Types.LONG(),
            Types.INT(),
            Types.INT(),
            Types.STRING(),
            Types.LONG(),
            Types.LONG(),
            Types.LONG(),
            Types.STRING(),
            Types.INT()
        ])
    )

    final_stream = parsed.map(passthrough)

    result = list(final_stream.execute_and_collect())

    # Blend MTA API delays with ML model predictions.
    result = _blend_delays(result)

    with open("data/output/edges_output.json", "w") as f:
        for r in result:
            f.write(json.dumps(r) + "\n")

    delay_count = 0

    with open("data/output/edges_output_delay.json", "w") as f_delay:
        for r in result:
            if r["delay"] != 0:
                f_delay.write(json.dumps(r) + "\n")
                delay_count += 1

        if delay_count == 0:
            f_delay.write(json.dumps({
                "message": "no delay data",
                "timestamp": int(time.time())
            }) + "\n")

    print("Saved to data/output/edges_output.json and data/output/edges_output_delay.json")

    # Mirror to Redis so the gateway can serve fresh edges without file I/O.
    # Files above remain the fallback if Redis is unavailable.
    try:
        if _redis is None:
            _redis = _redis_lib.Redis.from_url(_REDIS_URL, decode_responses=True)
        _redis.setex(_EDGES_REDIS_KEY, _EDGES_TTL_S, json.dumps(result))
        print(f"[Redis] Wrote {len(result)} edges to {_EDGES_REDIS_KEY} (TTL {_EDGES_TTL_S}s).")
    except Exception as exc:
        _redis = None
        print(f"[Redis] Write failed ({exc}). Edges available from files only.")

    # Publish blended edges to Kafka so the Flink routing job picks up live
    # delay data via broadcast state (mta_edges topic).
    try:
        if _kafka_producer is None:
            _kafka_producer = KafkaProducer(
                bootstrap_servers=_KAFKA_BROKERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks=1,
                linger_ms=50,
            )
        for edge in result:
            _kafka_producer.send(_MTA_EDGES_TOPIC, value=edge)
        _kafka_producer.flush()
        print(f"[Kafka] Published {len(result)} blended edges to {_MTA_EDGES_TOPIC}.")
    except Exception as exc:
        _kafka_producer = None
        print(f"[Kafka] Publish failed ({exc}). Flink will use last broadcast state.")

    print("Sleeping 30 seconds...\n")

    time.sleep(30)
