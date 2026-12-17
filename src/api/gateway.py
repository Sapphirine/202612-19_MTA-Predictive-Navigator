"""
FastAPI Ingestion Gateway — pure Kafka producer, zero routing logic.

Flow:
  POST /find-path  →  assign UUID  →  push to Kafka topic 'user_queries'
  GET  /result/{id}  →  poll Redis for Flink-computed result

Designed for 10k+ concurrent connections via aiokafka async I/O.
"""

import json
import os
import uuid
from contextlib import asynccontextmanager

import redis.asyncio as aioredis
from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaConnectionError
from fastapi import FastAPI, HTTPException, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse, PlainTextResponse
from pydantic import BaseModel, field_validator

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
QUERY_TOPIC = "user_queries"
RESULT_TTL = 300  # seconds — matches Flink sink TTL

EDGES_REDIS_KEY = "mta:realtime_edges"
EDGES_FILE_FALLBACK = "data/output/edges_output.json"

_producer: AIOKafkaProducer | None = None
_redis: aioredis.Redis | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _producer, _redis

    _producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BROKERS,
        value_serializer=lambda v: json.dumps(v).encode(),
        # Throughput tuning: batch small messages before sending
        linger_ms=5,
        compression_type="gzip",
        # Durability: wait for leader ACK only (acks=1)
        acks=1,
        # Bounded retries so the gateway doesn't stall under broker failure
        request_timeout_ms=5_000,
        retry_backoff_ms=100,
    )
    await _producer.start()

    _redis = aioredis.from_url(
        REDIS_URL,
        encoding="utf-8",
        decode_responses=True,
        max_connections=256,
    )

    yield

    await _producer.stop()
    await _redis.aclose()


app = FastAPI(title="MTA Route Gateway", version="1.0.0", lifespan=lifespan)

# Allow cross-origin requests so the frontend HTML (opened as file://) can reach this API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


# --------------------------------------------------------------------------- #
# Request / Response models                                                     #
# --------------------------------------------------------------------------- #

class RouteRequest(BaseModel):
    start: str
    end: str

    @field_validator("start", "end", mode="before")
    @classmethod
    def normalise_station(cls, v: str) -> str:
        return v.strip().upper()


class RouteQueued(BaseModel):
    request_id: str
    status: str = "queued"


class RouteResult(BaseModel):
    request_id: str
    status: str                   # "queued" | "pending" | "ready" | "error"
    path: list[str] | None = None
    total_delay: float | None = None
    error: str | None = None


# --------------------------------------------------------------------------- #
# Endpoints                                                                     #
# --------------------------------------------------------------------------- #

@app.post(
    "/find-path",
    response_model=RouteQueued,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Enqueue a route-finding request",
)
async def find_path(req: RouteRequest) -> RouteQueued:
    """
    Assigns a UUID, pushes the request to Kafka, and returns immediately.
    The Flink streaming layer handles all computation asynchronously.
    """
    request_id = str(uuid.uuid4())
    payload = {
        "request_id": request_id,
        "start": req.start,
        "end": req.end,
    }

    try:
        # Key by request_id so Kafka partitioning is uniform
        await _producer.send(
            QUERY_TOPIC,
            value=payload,
            key=request_id.encode(),
        )
    except KafkaConnectionError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Kafka unavailable: {exc}",
        )

    return RouteQueued(request_id=request_id)


@app.get(
    "/result/{request_id}",
    response_model=RouteResult,
    summary="Poll for a computed route result",
)
async def get_result(request_id: str) -> RouteResult:
    """
    Reads the Flink-written result from Redis.
    Returns status='pending' until Flink completes the computation.
    """
    raw = await _redis.get(f"result:{request_id}")
    if raw is None:
        return RouteResult(request_id=request_id, status="pending")

    data: dict = json.loads(raw)

    if "error" in data:
        return RouteResult(
            request_id=request_id,
            status="error",
            error=data["error"],
        )

    return RouteResult(
        request_id=request_id,
        status="ready",
        path=data["path"],
        total_delay=data["cost"],
    )


@app.get(
    "/edges",
    summary="Return latest realtime edge data",
    response_class=JSONResponse,
)
async def get_edges() -> JSONResponse:
    """
    Returns the current realtime edge list as a JSON array.

    Priority:
      1. Redis key ``mta:realtime_edges`` (written every 30 s by stream_processor).
      2. File fallback: ``data/output/edges_output.json`` (JSONL, always present).

    The frontend and any other consumer can call this endpoint without knowing
    whether stream_processor is currently running or has written to Redis.
    """
    # 1. Try Redis (fast path)
    try:
        raw = await _redis.get(EDGES_REDIS_KEY)
        if raw is not None:
            return JSONResponse(content=json.loads(raw))
    except Exception:
        pass  # Redis unavailable — fall through to file

    # 2. Fall back to the JSON-lines file written by stream_processor
    try:
        edges: list[dict] = []
        with open(EDGES_FILE_FALLBACK, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if line:
                    obj = json.loads(line)
                    if "message" not in obj:   # skip sentinel {"message": "no delay data"}
                        edges.append(obj)
        return JSONResponse(content=edges)
    except FileNotFoundError:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Edge data not yet available (stream_processor has not run).",
        )


@app.get("/data/static/base_edges.json", include_in_schema=False)
async def serve_base_edges():
    """Serve static graph topology so the browser can reach it via http:// regardless of how the HTML is opened."""
    try:
        with open("data/static/base_edges.json", encoding="utf-8") as f:
            return JSONResponse(content=json.load(f))
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="base_edges.json not found")


@app.get("/data/static/base_edges_time.json", include_in_schema=False)
async def serve_base_edges_time():
    try:
        with open("data/static/base_edges_time.json", encoding="utf-8") as f:
            return JSONResponse(content=json.load(f))
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="base_edges_time.json not found")


@app.get("/data/gtfs_static/transfers.txt", include_in_schema=False)
async def serve_transfers():
    try:
        with open("data/gtfs_static/transfers.txt", encoding="utf-8") as f:
            return PlainTextResponse(content=f.read())
    except FileNotFoundError:
        raise HTTPException(status_code=404, detail="transfers.txt not found")


@app.get("/health", include_in_schema=False)
async def health():
    return {"status": "ok"}
