# MTA Predictive Navigator

A real-time NYC subway route planner that blends live MTA feed data with an ML-based delay predictor to compute the fastest path between any two stations.

---

## Architecture Overview

```
MTA GTFS-RT API  (every 30 s)
        │
        ▼
src/flink/stream_processor.py
  ├─ Fetches all 8 subway feeds (A/C/E, B/D/F/M, G, J/Z, N/Q/R/W, L, 1-7, SI)
  ├─ Enriches each edge with ML-blended delay (Random Forest + API weight)
  ├─ Writes ──► data/output/edges_output.json        (always — file fallback)
  ├─ Writes ──► Redis  mta:realtime_edges  TTL=90s   (gateway /edges endpoint)
  └─ Publishes ──► Kafka  mta_edges  (live blended edges for Flink broadcast state)
        │
        ▼
┌─────────────────────────────────────────────────────────────┐
│  Apache Flink Cluster                                       │
│                                                             │
│  mta_edges topic ──► BroadcastStream ──┐                   │
│  (live blended edges, refreshed every 30 s)                 │
│                                         ├─ RoutingBroadcast │
│  user_queries topic ──► key_by(start) ─┘   ProcessFunction │
│                                              │              │
│                              State-based Dijkstra           │
│                              (mirrors navigation.html)      │
│                                              │              │
│                                              ▼              │
│                                    Redis  result:{uuid}     │
└─────────────────────────────────────────────────────────────┘
        ▲                                      │
        │                                      ▼
src/api/gateway.py  (FastAPI, 4 workers)
  ├─ POST /find-path   ──► Kafka user_queries
  ├─ GET  /result/{id} ──► Redis result:{id}
  ├─ GET  /edges       ──► Redis mta:realtime_edges
  │                         └─ fallback: data/output/edges_output.json
  └─ GET  /health
        ▲
        │  HTTP  (CORS enabled)
        ▼
frontend/navigation.html
  ├─ Loads static graph:  data/static/base_edges.json
  │                       data/static/base_edges_time.json
  │                       data/gtfs_static/transfers.txt
  ├─ Loads realtime edges: GET http://localhost:8000/edges
  │                         └─ fallback: data/output/edges_output.json
  └─ Runs state-based Dijkstra in-browser (same algorithm as Flink job)
```

---

## Components

### `src/flink/stream_processor.py` — MTA Feed Poller

Runs as a standalone Python process (outside Docker, or inside the Flink container). Every 30 seconds it:

1. Fetches all 8 GTFS-RT protobuf feeds from the MTA API.
2. For each consecutive stop pair in every active trip, computes:
   - `travel_time` — seconds between departure and arrival
   - `delay` — signed offset from schedule (negative = early)
   - `eta_to_from` — seconds until the train reaches the origin stop
   - `edge_status` — `current` / `upcoming` / `past`
3. Runs the ML blender (`_blend_delays`) on the full batch.
4. Writes results to **both** `data/output/edges_output.json` (JSONL) and Redis key `mta:realtime_edges` (JSON array, TTL 90 s). Redis failure is non-fatal — the file is always written.
5. Publishes each blended edge as a JSON string to the Kafka topic `mta_edges`. The Flink routing job consumes this topic via `BroadcastStream`, so its Dijkstra always uses the latest ML-blended delays. Kafka failure is non-fatal — the routing job falls back to its last broadcast state.

### `src/flink/routing_job.py` — Flink Streaming Router

Implements the route computation as a PyFlink streaming job:

- **Stream A** (`mta_edges` Kafka topic): live blended edge updates published by the stream processor every 30 s, held in Flink broadcast state keyed as `{from}_{to}`. Each message carries the full ML-blended delay, so Dijkstra uses the same fused signal as the frontend.
- **Stream B** (`user_queries` Kafka topic): route requests from the gateway, keyed by start station.
- **`RoutingBroadcastFunction`**: merges static graph data (loaded once on open) with live broadcast state, then runs state-based Dijkstra.
- Result is written to Redis at `result:{request_id}` with a 300-second TTL.

#### State-based Dijkstra

State key: `station | trip_id | current_delay`

Edge cost: `wait_time + travel_time + added_delay + transfer_time + transfer_penalty`

- `wait_time` — `eta_to_from` for boarding a new train; 0 if staying on the same trip.
- `added_delay` — incremental delay gained on this segment (`max(raw_delay − prev_delay, 0)` for same trip; `max(raw_delay, 0)` for a new train).
- `transfer_penalty` — 300 s flat penalty for any line or direction change.

This algorithm is identical to the one in `frontend/navigation.html`, ensuring the browser demo and the Flink job produce consistent results.

### `src/api/gateway.py` — FastAPI Ingestion Gateway

Stateless HTTP layer; all heavy computation happens in Flink.

| Endpoint | Purpose |
|---|---|
| `POST /find-path` | Assigns a UUID, pushes `{request_id, start, end}` to Kafka, returns immediately (HTTP 202). |
| `GET /result/{id}` | Polls Redis for `result:{id}`. Returns `status: pending` until Flink writes the result. |
| `GET /edges` | Returns the current realtime edge list. Reads Redis first; falls back to `data/output/edges_output.json` if Redis is unavailable. |
| `GET /health` | Liveness check used by Docker healthcheck. |

CORS is open (`*`) so the frontend HTML file can call `/edges` when opened directly from the filesystem.

### `frontend/navigation.html` — In-Browser Route Planner

A self-contained HTML file that loads all data and runs Dijkstra in JavaScript.

**Data sources (with fallback):**

| Data | Primary | Fallback |
|---|---|---|
| Realtime edges | `GET http://localhost:8000/edges` | `data/output/edges_output.json` |
| Static topology | `data/static/base_edges.json` | *(none — file always present)* |
| Static travel times | `data/static/base_edges_time.json` | *(none — file always present)* |
| Transfer times | `data/gtfs_static/transfers.txt` | *(none — file always present)* |

The frontend can run with no services at all by reading from the local files. When the gateway is up, it automatically uses the fresher Redis-backed data.

### `src/ml/` — Delay Predictor

A scikit-learn Random Forest pipeline (`models/delay_model.joblib`) trained on 190 K historical trip records.

**Features:**

| Category | Features |
|---|---|
| Temporal | `hour`, `minute`, `day_of_week`, `is_weekend`, `is_rush_hour` |
| Operational | `avg_delay_window` (mean delay of the route in this batch), `anomaly` (flag if mean > 5 min) |
| Weather | `weather_temp`, `weather_humidity`, `weather_wind_speed`, `weather_rain_1h`, `weather_condition_code` |
| Categorical | `route`, `from_station`, `to_station` |

**Blend weights by `edge_status`:**

| Status | API weight | ML weight | Rationale |
|---|---|---|---|
| `current` | 0.80 | 0.20 | Train is on the segment — real-time signal is most reliable. |
| `past` | 0.70 | 0.30 | Train has passed — moderate trust, useful for sibling predictions. |
| `upcoming` | 0.60 | 0.40 | Scheduled — ML adds forward-looking value. |
| *(missing travel_time)* | 0.00 | 1.00 | MTA provided no timing — rely entirely on ML. |

If the predictor fails to load or prediction throws, the original API delay values are used unchanged.

**Training results:** Test MAE 0.3 s, R² 0.812 on the current dataset (one 1.5-hour evening window, ~99% on-time trips). Accuracy will improve significantly with data spanning different hours, days, weather conditions, and incident events.

---

## Project Structure

```
├── Dockerfile              # FastAPI gateway image
├── Dockerfile.flink        # PyFlink image (JobManager, TaskManagers, submitter)
├── docker-compose.yml      # Full production stack
├── pyproject.toml          # uv dependency groups (gateway / stream / dev)
├── requirements-gateway.txt
├── requirements-flink.txt
│
├── data/
│   ├── static/             # Pre-built graph data (generated by scripts/)
│   │   ├── base_edges.json       # Adjacency list: [{from, to, weight}]
│   │   └── base_edges_time.json  # Static travel times: [{from, to, travel_time}]
│   ├── output/             # Runtime outputs written every 30 s
│   │   ├── edges_output.json       # All realtime edges (JSONL)
│   │   └── edges_output_delay.json # Delayed edges only (JSONL)
│   ├── gtfs_static/        # Raw GTFS files from MTA (stops, trips, transfers, …)
│   ├── historical/         # Historical trip records for ML training
│   └── processed/          # stops_metadata.json for map visualization
│
├── scripts/                # One-time data-building scripts (run from project root)
│   ├── build_base_graph.py       # Builds data/static/base_edges.json from GTFS
│   └── build_base_edges_time.py  # Builds data/static/base_edges_time.json from GTFS
│
├── src/
│   ├── api/gateway.py      # FastAPI service
│   ├── engine/
│   │   ├── gtfs_graph_engine.py  # GTFS parser + NetworkX graph builder
│   │   └── router.py
│   ├── flink/
│   │   ├── routing_job.py        # Flink streaming Dijkstra job
│   │   └── stream_processor.py   # MTA feed poller + ML blender
│   ├── ml/
│   │   ├── train.py              # Model training
│   │   └── predictor.py          # DelayPredictor class
│   └── test/
│       ├── stress_test.py
│       └── test_weather_API.py
│
├── models/
│   └── delay_model.joblib  # Trained Random Forest pipeline artifact
│
└── frontend/
    ├── navigation.html     # In-browser route planner
    └── subway_map.html     # Interactive station map (generated by gtfs_graph_engine)
```

---

## Building the Environment from Scratch

### Prerequisites

| Tool | Version | Install |
|---|---|---|
| Python | ≥ 3.11 | [python.org](https://www.python.org/downloads/) or `pyenv` |
| uv | latest | `curl -LsSf https://astral.sh/uv/install.sh \| sh` |
| Docker | ≥ 24 | [docs.docker.com](https://docs.docker.com/get-docker/) (full stack only) |
| MTA API key | — | [api.mta.info](https://api.mta.info/) (free registration) |

### Step 1 — Clone and enter the project

```bash
git clone <repo-url> mta-predictive-navigator
cd mta-predictive-navigator
```

### Step 2 — Create the virtual environment

`pyproject.toml` defines three dependency groups:

| Group | What it covers |
|---|---|
| `gateway` | FastAPI service (`src/api/gateway.py`) |
| `stream` | MTA feed poller + ML blender (`src/flink/stream_processor.py`) |
| `dev` | Stress test (`src/test/stress_test.py`) |

Install everything at once (recommended for development):

```bash
uv sync --all-groups
```

Or install only what you need for a specific component:

```bash
uv sync --group gateway   # gateway only
uv sync --group stream    # stream processor + ML
uv sync --group dev       # stress test tools
```

`uv` creates `.venv/` in the project root automatically. To activate it:

```bash
source .venv/bin/activate
```

### Step 3 — Set environment variables

```bash
export MTA_API_KEY=<your-key>            # required for the stream processor
export WEATHER_API_KEY=<your-key>        # optional; ML falls back to medians if absent
export REDIS_URL=redis://localhost:6379  # default; set only if Redis is elsewhere
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092  # external listener (full stack only)
```

Add these to `.env` or your shell profile to avoid re-exporting each session.

### Step 4 — Verify the environment

```bash
uv run python -c "import pyflink, fastapi, sklearn; print('OK')"
```

### Step 5 — (Optional) Rebuild static graph files

Only needed if `data/static/` files are missing or GTFS data is updated:

```bash
uv run python scripts/build_base_graph.py
uv run python scripts/build_base_edges_time.py
```

### Step 6 — (Optional) Re-train the ML model

Only needed if `models/delay_model.joblib` is missing or you have new training data:

```bash
uv run python src/ml/train.py
```

---

## Running the Stack

The system is designed so that **each component works independently**. Redis, the gateway, and the frontend each degrade gracefully when the others are unavailable. The table below shows every supported combination.

| Mode | Redis | Gateway | Frontend data source |
|---|---|---|---|
| Full stack | running | running | gateway → Redis → JSON files |
| Gateway without Redis | down | running | gateway → JSON files |
| Frontend only (file server) | — | down | JSON files (served by Python) |
| Frontend only (file://) | — | down | JSON files (same directory only) |

---

### Mode 1 — Full Stack (Docker Compose)

Starts Redis, Kafka, Flink, and the gateway in one command:

```bash
docker compose up --build
```

Services started:

| Service | Port | Notes |
|---|---|---|
| Zookeeper | — | Kafka coordination |
| Kafka | 9092 / 29092 | 12 partitions on `user_queries` and `route_results` |
| Redis | 6379 | LRU eviction, 512 MB cap, no persistence |
| Flink JobManager | 8081 | Web UI at `http://localhost:8081` |
| Flink TaskManagers | — | 2 replicas × 4 slots = 8 parallel Dijkstra threads |
| Gateway | 8000 | FastAPI at `http://localhost:8000/docs` |

`kafka-init` creates topics and seeds the base graph into `mta_edges` before Flink starts. `flink-submit` submits `routing_job.py` once the cluster is healthy.

Then run the stream processor on the host (it needs direct MTA API access):

```bash
export REDIS_URL=redis://localhost:6379
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092   # external listener
uv run --group stream python -m src.flink.stream_processor
```

> **Note:** Use `python -m src.flink.stream_processor`, not `python src/flink/stream_processor.py`. The `-m` flag adds the project root to `sys.path`, which is required for `from src.ml.predictor import` to resolve correctly.

It polls every 30 seconds. On the first successful cycle, `data/output/edges_output.json` is written and `mta:realtime_edges` in Redis is populated (TTL 90 s).

**Frontend data flow (gateway running + Redis populated):**
```
navigation.html → GET http://localhost:8000/edges → Redis mta:realtime_edges
               → GET http://localhost:8000/data/static/base_edges.json → file
               → GET http://localhost:8000/data/static/base_edges_time.json → file
               → GET http://localhost:8000/data/gtfs_static/transfers.txt → file
```

Open `frontend/navigation.html` in a browser (no extra steps needed).

---

### Mode 2 — Gateway Without Redis

Start only the gateway (no Docker required):

```bash
uv sync --group gateway
uv run uvicorn src.api.gateway:app --port 8000
```

The gateway's `/edges` endpoint will skip Redis and read `data/output/edges_output.json` directly. Run the stream processor at least once first so the file exists:

```bash
uv run --group stream python -m src.flink.stream_processor   # runs until Ctrl-C; file written on first cycle
```

**Frontend data flow (gateway running, Redis down):**
```
navigation.html → GET http://localhost:8000/edges → data/output/edges_output.json
               → GET http://localhost:8000/data/static/... → files (served by gateway)
```

Open `frontend/navigation.html` in a browser.

---

### Mode 3 — Frontend Only (No Gateway, No Redis)

No services needed. Run a local file server from the **project root** so that relative paths like `../data/...` resolve correctly:

```bash
uv run python -m http.server 8080
```

Then open `http://localhost:8080/frontend/navigation.html` in a browser.

**Frontend data flow (no gateway):**
```
navigation.html → ../data/static/base_edges.json       (static graph topology)
               → ../data/static/base_edges_time.json   (static travel times)
               → ../data/output/edges_output.json       (last realtime snapshot)
               → ../data/gtfs_static/transfers.txt      (transfer times)
```

All data comes from local files. The route planner works fully offline using the last snapshot written by the stream processor. If `edges_output.json` does not exist, realtime edges are skipped and the router falls back to static travel times only.

> **Note:** Do not open `navigation.html` as a `file://` URL directly in Chrome — Chrome blocks cross-directory `../` fetches from `file://` pages. Use the Python file server above instead.

---

## One-Time Data Setup

These scripts rebuild the static graph files from GTFS data. Run them from the project root if `data/static/` files are missing or GTFS data is updated.

```bash
# Build adjacency list
uv run python scripts/build_base_graph.py

# Build static travel times
uv run python scripts/build_base_edges_time.py
```

## ML Model

```bash
# Re-train on data/historical/
uv run --group stream python src/ml/train.py

# Run a single prediction (fetches live weather automatically)
uv run --group stream python src/ml/predictor.py
```

See [model.md](model.md) for training metrics and improvement suggestions.

---

## Redis Key Reference

| Key | Written by | Read by | TTL |
|---|---|---|---|
| `mta:realtime_edges` | `stream_processor.py` | `gateway.py /edges` | 90 s |
| `result:{uuid}` | `routing_job.py` | `gateway.py /result/{id}` | 300 s |
