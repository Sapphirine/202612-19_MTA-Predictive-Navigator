# Stress-Testing the MTA Predictive Navigator

This guide walks through every step needed to bring the full stack up and run
`src/test/stress_test.py` against it — from zero to a P99 latency report.

---

## Table of Contents

1. [Prerequisites](#1-prerequisites)
2. [Project Layout](#2-project-layout)
3. [Option A — Full Docker Stack (recommended)](#3-option-a--full-docker-stack-recommended)
   - [3.1 Build & start all services](#31-build--start-all-services)
   - [3.2 Verify every service is healthy](#32-verify-every-service-is-healthy)
   - [3.3 Confirm the Flink job is running](#33-confirm-the-flink-job-is-running)
   - [3.4 Start the stream processor](#34-start-the-stream-processor)
4. [Option B — Run the Gateway locally (no Docker)](#4-option-b--run-the-gateway-locally-no-docker)
   - [4.1 Start Kafka + Redis with Docker](#41-start-kafka--redis-with-docker)
   - [4.2 Start the FastAPI gateway](#42-start-the-fastapi-gateway)
   - [4.3 Start the Flink job](#43-start-the-flink-job)
   - [4.4 Start the stream processor](#44-start-the-stream-processor)
5. [Smoke-test the API manually](#5-smoke-test-the-api-manually)
6. [Test Redis Integration](#6-test-redis-integration)
   - [6.1 Verify stream_processor writes to Redis](#61-verify-stream_processor-writes-to-redis)
   - [6.2 Verify the gateway reads from Redis](#62-verify-the-gateway-reads-from-redis)
   - [6.3 Test the Redis → file fallback](#63-test-the-redis--file-fallback)
   - [6.4 Verify routing results land in Redis](#64-verify-routing-results-land-in-redis)
7. [Install stress-test dependencies](#7-install-stress-test-dependencies)
8. [Run the stress test](#8-run-the-stress-test)
   - [8.1 Default run (10 k requests)](#81-default-run-10-k-requests)
   - [8.2 Common flag combinations](#82-common-flag-combinations)
   - [8.3 Reading the output](#83-reading-the-output)
9. [Tuning for the P99 < 100 ms SLO](#9-tuning-for-the-p99--100-ms-slo)
10. [Monitoring during the test](#10-monitoring-during-the-test)
11. [Teardown](#11-teardown)
12. [Injecting debug delays](#12-injecting-debug-delays)
13. [Troubleshooting](#13-troubleshooting)

---

## 1. Prerequisites

| Tool | Minimum version | Check |
|---|---|---|
| Docker Desktop / Docker Engine | 24.x | `docker --version` |
| Docker Compose v2 | 2.20 | `docker compose version` |
| Python | 3.11 | `python3 --version` |
| uv | latest | `uv --version` |
| curl or httpie | any | `curl --version` |

Install uv if missing:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

Then create the virtual environment from the project root (one-time):

```bash
uv sync --all-groups   # installs gateway + stream + dev deps into .venv/
```

> **macOS / Linux only.** Windows users should run inside WSL 2 with Docker
> Desktop's WSL backend enabled.

---

## 2. Project Layout

```
mta-predictive-navigator/
├── docker-compose.yml          # full stack definition
├── Dockerfile                  # FastAPI gateway image
├── Dockerfile.flink            # PyFlink worker image
├── pyproject.toml              # uv dependency groups (gateway / stream / dev)
├── base_edges.json             # 2,276 static GTFS edges (seeded to Kafka on startup)
├── requirements-gateway.txt    # gateway-only deps (legacy reference)
├── requirements-flink.txt      # PyFlink worker deps (legacy reference)
└── src/
    ├── api/
    │   └── gateway.py          # FastAPI: POST /find-path, GET /result/{id}
    ├── flink/
    │   └── routing_job.py      # PyFlink: BroadcastProcessFunction + Dijkstra
    └── test/
        └── stress_test.py      # ← the script this guide targets
```

---

## 3. Option A — Full Docker Stack (recommended)

This brings up Zookeeper, Kafka, Redis, Flink (JobManager + 2 TaskManagers),
the PyFlink routing job, and the FastAPI gateway in one command.

### 3.1 Build & start all services

```bash
cd mta-predictive-navigator

# First run builds the gateway and Flink images (~3–5 min)
docker compose up --build -d
```

Service startup order is enforced by health checks:

```
zookeeper → kafka → kafka-init (topics + base-graph seed)
                  → flink-jobmanager → flink-taskmanager ×2
                                     → flink-submit (submits PyFlink job)
                  → gateway
         → redis
```

`kafka-init` publishes all 2,276 `base_edges.json` edges to the `mta_edges`
Kafka topic so the Flink broadcast state is warm before the first query arrives.

### 3.2 Verify every service is healthy

```bash
docker compose ps
```

All services should show `healthy` or `exited (0)` (for one-shot init jobs):

```
NAME                    STATUS          PORTS
kafka                   healthy         0.0.0.0:9092->9092/tcp
zookeeper               healthy         2181/tcp
redis                   healthy         0.0.0.0:6379->6379/tcp
flink-jobmanager        healthy         0.0.0.0:8081->8081/tcp
flink-taskmanager-1     running
flink-taskmanager-2     running
flink-submit            exited (0)
kafka-init              exited (0)
gateway                 healthy         0.0.0.0:8000->8000/tcp
```

If a service shows `unhealthy`, inspect its logs:

```bash
docker compose logs <service-name> --tail 50
```

### 3.3 Confirm the Flink job is running

Open the **Flink Web UI** at [http://localhost:8081](http://localhost:8081).

- Navigate to **Jobs → Running Jobs**.
- You should see **"MTA Predictive Router"** with status `RUNNING`.
- Click the job → verify the `RoutingBroadcastFunction` operator shows
  parallelism 4 and non-zero input records.

Or check via the REST API:

```bash
curl -s http://localhost:8081/jobs | python3 -m json.tool
```

### 3.4 Start the stream processor

The stream processor is **not** part of `docker compose` — it must be started manually in a
separate terminal. It polls the live MTA API every 30 seconds, blends delays with the ML model,
writes to `data/output/edges_output.json`, and pushes the result to Redis.

```bash
# In a new terminal, from the project root
cd mta-predictive-navigator   # adjust to your path

export REDIS_URL=redis://localhost:6379
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092

# Run as a module so Python resolves src.ml.predictor correctly
uv run python -m src.flink.stream_processor
```

> **Why `-m` and not `python src/flink/stream_processor.py`?**
> Running as a script adds `src/flink/` to `sys.path`, which breaks the
> `from src.ml.predictor import DelayPredictor` import. The `-m` flag adds
> the project root instead, so all `src.*` imports resolve correctly.

Wait for the first cycle to complete (≤ 30 s). You should see:

```
[Redis] Connected.
[ML] Delay predictor loaded successfully.
Fetching new data...
Saved to data/output/edges_output.json and data/output/edges_output_delay.json
[Redis] Wrote 18615 edges to mta:realtime_edges (TTL 90s).
Sleeping 30 seconds...
```

Verify the key landed in Redis:

```bash
docker compose exec redis redis-cli EXISTS mta:realtime_edges
# → (integer) 1

docker compose exec redis redis-cli TTL mta:realtime_edges
# → (integer) ≤ 90
```

If `[ML] Predictor unavailable` appears, the ML model is skipped and raw MTA API delays are
used instead. Routing still works — but without the Random Forest blend. See
[Troubleshooting](#12-troubleshooting) if you need ML active.

The stream processor loops forever. Leave it running in its terminal throughout smoke-testing
and stress-testing so Redis stays fresh.

---

## 4. Option B — Run the Gateway locally (no Docker)

Use this when you want faster iteration on gateway or Flink code without
rebuilding Docker images.

### 4.1 Start Kafka + Redis with Docker

```bash
# Start only the infrastructure services
docker compose up -d zookeeper kafka kafka-init redis
```

Wait until kafka-init exits cleanly:

```bash
docker compose logs kafka-init
# Should end with: "kafka-init done."
```

### 4.2 Start the FastAPI gateway

```bash
# From the project root — uv creates .venv/ automatically if not present
uv sync --group gateway

export KAFKA_BOOTSTRAP_SERVERS=localhost:29092   # external listener
export REDIS_URL=redis://localhost:6379

uv run uvicorn src.api.gateway:app --host 0.0.0.0 --port 8000 --reload
```

> **Port note:** From the host, Kafka is reachable on `29092` (the
> `PLAINTEXT_HOST` listener). Inside Docker containers, use `kafka:9092`.

### 4.3 Start the Flink job

The Flink job requires a running Flink cluster. The simplest approach is to
keep using the Docker-managed cluster and submit from the host:

```bash
# Ensure the Flink cluster is running
docker compose up -d flink-jobmanager flink-taskmanager

# Install stream deps (PyFlink, redis, ML stack) if not already done
uv sync --group stream

export KAFKA_BOOTSTRAP_SERVERS=localhost:29092
export REDIS_URL=redis://localhost:6379
export BASE_EDGES_PATH=./base_edges.json
export FLINK_PARALLELISM=4

# Submit via the Flink CLI (proxied through the JobManager REST API)
flink run \
  --jobmanager localhost:8081 \
  --python src/flink/routing_job.py \
  --pyFiles src \
  -D parallelism.default=4
```

### 4.4 Start the stream processor

Same as [3.4](#34-start-the-stream-processor) — open a new terminal and run:

```bash
export REDIS_URL=redis://localhost:6379
export KAFKA_BOOTSTRAP_SERVERS=localhost:29092

uv run python -m src.flink.stream_processor
```

Leave it running. It refreshes `mta:realtime_edges` in Redis every 30 seconds.

---

## 5. Smoke-test the API manually

Before running thousands of requests, verify the full round-trip works.

```bash
# 1. POST a route request
curl -s -X POST http://localhost:8000/find-path \
  -H "Content-Type: application/json" \
  -d '{"start": "A12S", "end": "A15S"}' | python3 -m json.tool
```

Expected response:
```json
{
    "request_id": "3f8a1c2d-...",
    "status": "queued"
}
```

```bash
# 2. Poll for the result (replace the UUID with yours)
REQUEST_ID="3f8a1c2d-..."

curl -s http://localhost:8000/result/$REQUEST_ID | python3 -m json.tool
```

Expected response (once Flink processes it):
```json
{
    "request_id": "3f8a1c2d-...",
    "status": "ready",
    "path": ["A12S", "A14N", "A15S"],
    "total_delay": 3.0
}
```

If it shows `"status": "pending"` for more than 5 seconds, check the Flink job
logs (see [Troubleshooting](#12-troubleshooting)).

---

## 6. Test Redis Integration

This section verifies the full Redis data path: `stream_processor → Redis → gateway → frontend`.
All commands assume the full Docker stack is running (`docker compose up --build -d`) and the
stream processor has completed at least one cycle.

### 6.1 Verify stream_processor writes to Redis

After the stream processor runs, the key `mta:realtime_edges` must exist in Redis.

```bash
# Check the key exists
docker compose exec redis redis-cli EXISTS mta:realtime_edges
# → (integer) 1

# Check remaining TTL (should be ≤ 90, resets every 30 s when stream_processor runs)
docker compose exec redis redis-cli TTL mta:realtime_edges
# → (integer) 74   (example — anything ≤ 90 is correct)

# Count how many edges are stored
docker compose exec redis redis-cli GET mta:realtime_edges | python3 -c "import sys,json; d=json.load(sys.stdin); print(len(d), 'edges')"
# → 3821 edges   (count varies with live MTA data)
```

If the key is missing, check stream_processor logs for `[Redis]` lines:

```bash
# Run one cycle manually and watch Redis output
uv run python -m src.flink.stream_processor 2>&1 | grep -E "\[Redis\]|Error"
# Expected: [Redis] Connected.
#           [Redis] Wrote 3821 edges to mta:realtime_edges (TTL 90s).
```

### 6.2 Verify the gateway reads from Redis

The gateway's `/edges` endpoint serves Redis data when available. Compare the count returned
by the API to the count stored in Redis — they must match.

```bash
# Count edges from the gateway
curl -s http://localhost:8000/edges | python3 -c "import sys,json; print(len(json.load(sys.stdin)), 'edges')"

# Count edges directly from Redis
docker compose exec redis redis-cli GET mta:realtime_edges | \
  python3 -c "import sys,json; print(len(json.load(sys.stdin)), 'edges')"
```

Both numbers should be identical when Redis is populated. To confirm the gateway is
hitting Redis (not the file fallback), check the gateway logs for the request:

```bash
docker compose logs gateway --tail 20
```

You should see a `GET /edges 200` line with a sub-millisecond response time (Redis read),
not a multi-millisecond one (file I/O).

### 6.3 Test the Redis → file fallback

Flush the Redis key and verify the gateway falls back to `data/output/edges_output.json`:

```bash
# 1. Delete the key
docker compose exec redis redis-cli DEL mta:realtime_edges
# → (integer) 1

# 2. Immediately call the gateway — it must still return edges from the file
curl -s http://localhost:8000/edges | python3 -c "import sys,json; print(len(json.load(sys.stdin)), 'edges')"
# → (non-zero count from the JSON file)

# 3. Confirm the key is gone during this window
docker compose exec redis redis-cli EXISTS mta:realtime_edges
# → (integer) 0
```

The gateway response count should match the line count of the fallback file:

```bash
grep -c '"trip_id"' data/output/edges_output.json
```

After the next stream_processor cycle (≤30 s), the key will reappear automatically and
the gateway reverts to the fast Redis path without any restart.

### 6.4 Verify routing results land in Redis

Each `POST /find-path` request produces a `result:{uuid}` key written by the Flink job.
Confirm the key appears and expires correctly:

```bash
# 1. Submit a route request and capture the ID
REQUEST_ID=$(curl -s -X POST http://localhost:8000/find-path \
  -H "Content-Type: application/json" \
  -d '{"start": "A12S", "end": "A15S"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['request_id'])")
echo "Request ID: $REQUEST_ID"

# 2. Wait for Flink to compute the result
sleep 2

# 3. Check the key exists in Redis with TTL ≤ 300 s
docker compose exec redis redis-cli TTL "result:$REQUEST_ID"
# → (integer) 298   (anything ≤ 300 is correct)

# 4. Inspect the raw result
docker compose exec redis redis-cli GET "result:$REQUEST_ID" | python3 -m json.tool
# Expected:
# {
#     "path": ["A12S", "A14N", "A15S"],
#     "cost": 3.0
# }

# 5. Confirm the gateway returns the same data
curl -s http://localhost:8000/result/$REQUEST_ID | python3 -m json.tool
```

If `TTL` returns `-2` (key missing) after 2 seconds, the Flink job is not writing results —
see [Troubleshooting](#12-troubleshooting) → *All results stay "pending"*.

---

## 7. Install stress-test dependencies

The `dev` dependency group covers `aiohttp` and `numpy` for the stress test.
If you ran `uv sync --all-groups` during setup, these are already installed.
Otherwise:

```bash
uv sync --group dev
```

Verify:

```bash
uv run python -c "import aiohttp, numpy; print('OK')"
```

---

## 8. Run the stress test

### 8.1 Default run (10 k requests)

```bash
uv run python src/test/stress_test.py
```

This fires 10,000 requests at `http://localhost:8000` with up to 500
simultaneous connections.

### 8.2 Common flag combinations

```bash
# All defaults — 10 k requests, 500 concurrency
uv run python src/test/stress_test.py

# Quick sanity check — 500 requests, 50 concurrency
uv run python src/test/stress_test.py --n 500 --concurrency 50

# Full load test — 10 k requests, 1000 concurrency
uv run python src/test/stress_test.py --n 10000 --concurrency 1000

# Against a remote gateway
uv run python src/test/stress_test.py --url http://your-server:8000 --n 10000

# Custom SLO and poll settings
uv run python src/test/stress_test.py --slo 150 --poll-interval 0.01 --poll-timeout 10

# CI-friendly (exit code 1 if P99 >= SLO)
uv run python src/test/stress_test.py --n 2000 --concurrency 200 --slo 100
echo "Exit code: $?"

# Skip histogram output (e.g. for CI logs)
uv run python src/test/stress_test.py --no-histogram
```

| Flag | Default | Description |
|---|---|---|
| `--url` | `http://localhost:8000` | Gateway base URL |
| `--n` | `10000` | Total number of route requests |
| `--concurrency` | `500` | Max simultaneous HTTP connections |
| `--warmup` | `20` | Requests sent before timing starts |
| `--slo` | `100` | P99 target in ms; exit code 1 if missed |
| `--poll-interval` | `0.04` | Seconds between result polls |
| `--poll-timeout` | `5.0` | Seconds before a request is counted as timed out |
| `--no-histogram` | off | Suppress the ASCII latency histogram |

### 8.3 Reading the output

```
MTA Route Gateway — stress test
  Target:      http://localhost:8000
  Requests:    10,000
  Concurrency: 500
  P99 target:  <100 ms

  Warming up with 20 requests...
  Firing 10,000 requests (concurrency=500)...

  Latency histogram (ms):
    12.3–  19.1  ██████████████████████████████   4,201
    19.1–  25.9  ████████████████████             2,853
    25.9–  32.7  ███████████                      1,512
    32.7–  39.5  ████                               541
    39.5–  46.3  ██                                 290
    46.3–  53.1  █                                  180
    53.1–  59.9                                      98
    59.9–  66.7                                      47
    66.7–  73.5                                      22
    73.5– 256.0                                      56

════════════════════════════════════════════════════
  MTA Gateway Benchmark  (10,000 requests)
════════════════════════════════════════════════════
  Elapsed              18.73 s
  Throughput              534 req/s
  Successful           9,976
  Errors                   8
  Timeouts                16
────────────────────────────────────────────────────
  P50 latency           22.4 ms
  P95 latency           58.1 ms
  P99 latency           87.3 ms  ✓ PASS (<100ms)
  P99.9 latency        142.6 ms
════════════════════════════════════════════════════
```

| Field | Meaning |
|---|---|
| **Successful** | Requests where Flink returned a path within the 5 s timeout |
| **Errors** | HTTP errors (non-202 or connection failure) |
| **Timeouts** | Requests where the result stayed `"pending"` for > 5 s |
| **P99 PASS/FAIL** | Whether the 99th-percentile E2E latency is under 100 ms |

Exit code `0` = SLO met, `1` = SLO missed. Suitable for CI pipelines.

---

## 9. Tuning for the P99 < 100 ms SLO

If P99 exceeds 100 ms, work through these levers in order:

### Scale Flink parallelism

```bash
# Stop the stack, then re-start with more TaskManager slots
docker compose up -d --scale flink-taskmanager=4
```

Also raise the `FLINK_PARALLELISM` env var (must be ≤ total slots):

```bash
FLINK_PARALLELISM=8 docker compose up -d flink-submit
```

### Increase Kafka partitions

More partitions allow more parallel consumers:

```bash
docker compose exec kafka \
  kafka-topics --bootstrap-server localhost:9092 \
  --alter --topic user_queries --partitions 24
```

### Tune the gateway batching window

In [src/api/gateway.py](src/api/gateway.py), reduce `linger_ms` to trade
throughput for lower publish latency:

```python
linger_ms=1,      # was 5 — lower latency, slightly less batching
```

### Raise Redis connection pool

Under heavy concurrency, Redis pool exhaustion adds queuing latency:

```python
# In gateway.py lifespan
_redis = aioredis.from_url(REDIS_URL, max_connections=512)  # was 256
```

### Reduce poll cadence in the stress test

The default `--poll-interval 0.04` (40 ms) is the floor for measured P50. Lowering it
measures real completion latency more precisely but adds HTTP load:

```bash
uv run python src/test/stress_test.py --poll-interval 0.01   # 10 ms — more accurate, higher overhead
```

---

## 10. Monitoring during the test

Run these in separate terminals while the stress test is executing.

### Flink operator throughput

```
http://localhost:8081 → Jobs → MTA Predictive Router → Metrics
```

Watch **Records In/s** on the `RoutingBroadcastFunction` operator.

### Kafka consumer lag

```bash
docker compose exec kafka \
  kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group flink-query-consumer
```

`LAG` should stay close to 0. Growing lag means Flink can't keep up —
increase parallelism.

### Redis key growth

```bash
docker compose exec redis redis-cli --stat
# or watch result TTLs
docker compose exec redis redis-cli keys "result:*" | wc -l
```

### Live gateway logs

```bash
docker compose logs gateway -f
```

### Live Flink TaskManager logs

```bash
docker compose logs flink-taskmanager --tail 100 -f
```

---

## 11. Teardown

```bash
# Stop all containers, keep volumes
docker compose down

# Stop and remove volumes (clears Flink checkpoints)
docker compose down -v

# Remove built images too
docker compose down -v --rmi all
```

---

## 12. Injecting debug delays

`scripts/delay_editor.py` lets you write controlled, realistic delay profiles into
`data/output/edges_output.json` without waiting for a real MTA incident. Use it when
you want to verify that the routing algorithm, the gateway, or the frontend all respond
correctly to delayed trains.

### How the delay model works

Delays follow a "mountain" profile along a trip's stop sequence:

```
delay │          ▌
      │        ▌   ▌
      │      ▌       ▌
      │    ▌           ▌
      │  ▌               ▌
      └──────────────────────── stop sequence
         ramp  peak  decay
```

| Phase | Behaviour |
|---|---|
| **Ramp** (`rise_width` stops before incident) | Linear 0 → peak — train slows approaching congestion |
| **Peak** (incident stop) | Full delay spike |
| **Decay** (stops after incident) | `peak × recovery_rate ^ k` per stop — MTA compensates |

`recovery_rate = 0.65` recovers to ~5 % of peak after 8 stops (≈ normal operation restored).
`recovery_rate = 0.5` is faster — mostly recovered in 5 stops.

### Start the editor

```bash
# From the project root
uv run python scripts/delay_editor.py
```

Output on startup:

```
Loading edges… 15,363 edges · 710 trips · 27 routes
```

### Available commands

| Command | What it does |
|---|---|
| `routes` | List every route with trip count and number currently delayed |
| `trips` | List all trips on a chosen route with stop previews |
| `inject` | Step-by-step wizard: pick one trip, set incident edge, peak, rise, recovery |
| `incident` | Station-incident mode: apply the wave to **all** trips on a route that pass through a named station |
| `reset` | Zero out all injected delays — one route or everything |
| `save` | Write changes to disk — **nothing touches the files until you run this** |
| `help` | Show the command list |
| `quit` | Exit without saving |

### Example: single-trip wave

```
delay-editor> inject
  Route (e.g. L, A, 1): L
  ...
  [  0] 083750_L..S  L28S → L29S → L01S…
  ...
  Trip index [0]: 0

  Edges for 083750_L..S:
  [  0] L28S   → L29S    seq:  0  delay:    0s  eta:   215s  upcoming
  [  1] L29S   → L01S    seq:  1  delay:    0s  eta:   260s  upcoming
  ...

  Incident edge index (0–N, peak delay here) [3]: 3
  Peak delay in seconds  (e.g. 120=2 min, 300=5 min) [180]: 240
  Rise: edges before incident that ramp up to peak [3]: 3
  Recovery rate per stop after peak  (0.5=fast, 0.7=slow) [0.65]:

  Preview (recovery ×0.65 per stop):
    Edge               Seq     Old     New  Bar
    ---------------    ----  ------  ------
    L28S→L29S            0       0s      0s
    L29S→L01S            1       0s     80s  ████████
    ...
    (incident)→next      3       0s    240s  ████████████████████████
    next→next+1          4       0s    156s  ███████████████
    ...

  Apply? [y/N]: y
  Applied. Type 'save' to write to disk.

delay-editor> save
  Saved 15,363 edges  →  edges_output.json
  Saved 12 delayed edges  →  edges_output_delay.json
```

### Example: station incident (affects all trips on a route)

This is the most realistic mode — it simulates an obstacle at one station rippling
across every train that will pass through it.

```
delay-editor> incident
  Route: L
  Incident station stop_id (e.g. L20S): L20S
  Peak delay in seconds [240]: 300
  Recovery rate per stop after peak [0.65]:
  Applied incident to 10 trips: 085250_L..S, 085750_L..S, …
  Type 'save' to write to disk.

delay-editor> save
```

Then reload the frontend — the delay heatmap dots will shift from green to
orange/red around `L20S`, and the router will prefer routes that avoid the L train
near the affected stations.

### Resetting after debugging

```
delay-editor> reset
  Reset [r]oute or [a]ll? a
  Reset 15,363 edges. Type 'save' to write to disk.

delay-editor> save
```

Or reset only the L line:

```
delay-editor> reset
  Reset [r]oute or [a]ll? r
  Route: L
  Reset 371 edges. Type 'save' to write to disk.
```

> **Note:** the editor modifies the static output files. If the stream processor is
> running alongside, it will overwrite your injected delays on its next 30-second
> cycle. Stop the stream processor (Ctrl-C in its terminal) before using the editor
> if you need delays to persist.

---

## 13. Troubleshooting

### `Connection refused` on `localhost:8000`

- Check `docker compose ps` — is `gateway` healthy?
- Check `docker compose logs gateway` for startup errors (common: Kafka not
  reachable yet; the gateway retries on first request, not on startup).

### All results stay `"status": "pending"`

Flink is not writing to Redis. Check in order:

```bash
# 1. Is the Flink job actually running?
curl -s http://localhost:8081/jobs | python3 -m json.tool

# 2. Are there errors in the TaskManager?
docker compose logs flink-taskmanager | grep -i error

# 3. Is the routing function consuming queries?
docker compose exec kafka \
  kafka-consumer-groups --bootstrap-server localhost:9092 \
  --describe --group flink-query-consumer

# 4. Can the Flink worker reach Redis?
docker compose exec flink-taskmanager \
  python3 -c "import redis; r=redis.Redis(host='redis'); print(r.ping())"
```

### `kafka-init` exits with code 1

The base-graph seed script failed. Re-run it manually:

```bash
docker compose up kafka-init
docker compose logs kafka-init
```

### High timeout count in stress test results

Flink's processing rate is lower than the request rate. Solutions:

1. Add TaskManager replicas: `docker compose up -d --scale flink-taskmanager=4`
2. Increase `FLINK_PARALLELISM` and Kafka partition count together.
3. Lower `--concurrency` in the stress test to reduce burst pressure.

### `[ML] Predictor unavailable (No module named 'src')`

You ran the stream processor as a script instead of a module:

```bash
# Wrong — adds src/flink/ to sys.path, breaking src.ml imports
python src/flink/stream_processor.py

# Correct — adds project root to sys.path
uv run python -m src.flink.stream_processor
```

### `ImportError: No module named 'aiohttp'`

The `dev` dependency group is missing. Run:

```bash
uv sync --group dev
```

### PyFlink version mismatch error on job submit

The `apache-flink` Python package version must exactly match the Flink cluster
version set in `Dockerfile.flink`. If you see a handshake error:

```bash
# Check cluster version
curl -s http://localhost:8081/overview | python3 -m json.tool | grep flink-version

# Update pyproject.toml stream group pin, then re-sync
uv sync --group stream
```


## 14. Test Results

### Intel(R) Xeon(R) Platinum 8481C (Sapphire Rapids) @ 2.70GHz, 8 vCPUs (4 Cores / 8 Threads), 32 GiB Memory

+─────────+──────────+──────────+──────────+───────────+────────+───────+────────+─────────+────────+
| Concur. |   P50 ms |   P95 ms |   P99 ms |  P99.9 ms |    r/s |  OK % | Errors | Timeout | Wall s |
+═════════+══════════+══════════+══════════+═══════════+════════+═══════+════════+═════════+════════+
|     100 |   1925.2 |   2670.1 |   3162.9 |    3300.3 |     58 |  100% |      0 |       0 |   52.9 |
|     500 |   2029.7 |   3071.9 |   3241.6 |    3391.5 |    227 |  100% |      0 |       0 |   15.2 |
|    1000 |   2272.2 |   3594.5 |   4281.8 |    4767.7 |    359 |  100% |      0 |       0 |   10.2 |
|    2000 |   3325.2 |   4712.3 |   5223.6 |    5477.2 |    420 |  100% |      0 |       0 |    8.9 |
|    3000 |   3750.1 |   4990.9 |   5293.8 |    5417.1 |    544 |   93% |    203 |       0 |    7.2 |
|    5000 |   5672.4 |   6858.9 |   7032.0 |    7174.5 |    411 |   96% |    116 |       0 |    8.9 |
|    8000 |   5231.0 |   6689.8 |   6971.7 |    7081.4 |    419 |   82% |    548 |       0 |    8.8 |
|   10000 |   4758.3 |   5982.7 |   6297.4 |    6389.1 |    459 |   82% |    529 |       0 |    8.4 |
+─────────+──────────+──────────+──────────+───────────+────────+───────+────────+─────────+────────+