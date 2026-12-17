"""
PyFlink Streaming Routing Job
─────────────────────────────
Architecture
  Stream A (mta_edges topic)   →  BroadcastStream  ─┐
                                                      ├─ KeyedBroadcastProcessFunction
  Stream B (user_queries topic) → .key_by(request_id)  ─┘      └─ State-Dijkstra → Redis sink

Routing Algorithm
  State-based Dijkstra matching navigation.html:
    state = (station, trip_id, current_delay)
    cost  = wait + travel_time + added_delay + transfer_time + transfer_penalty

  Data layers (merged at query time):
    base_edges.json       — graph topology (adjacency list)
    base_edges_time.json  — static travel times per edge
    transfers.txt         — inter-station transfer times
    broadcast state       — live realtime edges from Kafka (trip_id, eta, delay, …)
"""

import heapq
import json
import os
import re

from pyflink.common import Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    DeliveryGuarantee,
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedBroadcastProcessFunction
from pyflink.datastream.state import MapStateDescriptor

# --------------------------------------------------------------------------- #
# Config                                                                        #
# --------------------------------------------------------------------------- #

KAFKA_BROKERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379")
BASE_EDGES_PATH = os.getenv("BASE_EDGES_PATH", "/app/base_edges.json")
BASE_EDGES_TIME_PATH = os.getenv("BASE_EDGES_TIME_PATH", "/app/base_edges_time.json")
TRANSFERS_PATH = os.getenv("TRANSFERS_PATH", "/app/data/gtfs_static/transfers.txt")
PARALLELISM = int(os.getenv("FLINK_PARALLELISM", "4"))
RESULT_TTL_S = 300
TRANSFER_PENALTY = 300  # seconds added for any line/direction change

# Broadcast state: one map entry per "{from}_{to}" edge pair, value is a JSON
# list of trip entries for that pair. This keeps each update O(1) — only the
# affected edge key is read and written, not the entire 15k-edge map.
EDGE_STATE_DESCRIPTOR = MapStateDescriptor(
    "live_realtime_edges_v2",
    Types.STRING(),
    Types.STRING(),
)


# --------------------------------------------------------------------------- #
# State-based Dijkstra helpers                                                  #
# --------------------------------------------------------------------------- #

def _normalize(station: str) -> str:
    """Strip trailing N/S direction suffix → physical station ID for transfer lookup."""
    return re.sub(r"[NS]$", "", station)


def _state_id(station: str, trip: str, delay: float) -> str:
    return f"{station}|{trip}|{delay}"


def _parse_state(sid: str):
    parts = sid.split("|", 2)
    return parts[0], parts[1], float(parts[2])


def _get_train_candidates(
    station: str,
    cur_trip: str,
    cur_delay: float,
    to: str,
    realtime_map: dict,
    base_time_map: dict,
) -> list:
    """
    Mirrors navigation.html getTrainCandidates().
    Returns candidate edges with type/trip/train/wait/raw_delay fields.
    """
    key = f"{station}_{to}"
    candidates = []

    if key in realtime_map:
        rt_list = realtime_map[key]

        if cur_trip:
            # Already on a train — look for the same trip continuing forward.
            for r in rt_list:
                if r["trip_id"] == cur_trip:
                    train = r["travel_time"]
                    if train < 0:
                        train = base_time_map.get(key, -1)
                    if train >= 0:
                        candidates.append({
                            "type": "train",
                            "trip": r["trip_id"],
                            "train": train,
                            "raw_delay": r.get("delay", 0),
                            "wait": 0,
                            "source": "realtime",
                            "edge_status": r.get("edge_status", ""),
                        })
        else:
            # Boarding a new train — include wait time (eta_to_from).
            for r in rt_list:
                eta = r.get("eta_to_from")
                usable_eta = 0 if eta is None else eta
                if usable_eta >= 0:
                    train = r["travel_time"]
                    if train < 0:
                        train = base_time_map.get(key, -1)
                    if train >= 0:
                        candidates.append({
                            "type": "train",
                            "trip": r["trip_id"],
                            "train": train,
                            "raw_delay": r.get("delay", 0),
                            "wait": usable_eta,
                            "source": "realtime",
                            "edge_status": r.get("edge_status", ""),
                        })

    # Fall back to static travel time when no usable realtime data and no active trip.
    if not candidates and not cur_trip and key in base_time_map:
        candidates.append({
            "type": "train",
            "trip": "",
            "train": base_time_map[key],
            "raw_delay": 0,
            "wait": 0,
            "source": "base_missing_realtime",
            "edge_status": "static",
        })

    return candidates


def dijkstra_state(
    graph: dict,
    base_time_map: dict,
    realtime_map: dict,
    transfer_map: dict,
    start: str,
    end: str,
) -> tuple:
    """
    State-based Dijkstra mirroring navigation.html findRoute().

    State key: "station|trip_id|delay"
    Cost:      wait + travel_time + added_delay + transfer_time + TRANSFER_PENALTY

    Returns (path, total_cost). Returns ([], inf) when no path exists.
    """
    if start not in graph:
        return [], float("inf")

    start_state = _state_id(start, "", 0.0)
    dist = {start_state: 0.0}
    prev = {}
    visited = set()
    heap = [(0.0, start_state)]
    final_state = None

    while heap:
        cost, current = heapq.heappop(heap)
        if current in visited:
            continue
        visited.add(current)

        cur_station, cur_trip, cur_delay = _parse_state(current)

        if cur_station == end:
            final_state = current
            break

        for to in graph.get(cur_station, []):
            norm_cur = _normalize(cur_station)
            norm_to = _normalize(to)
            transfer_key = f"{norm_cur}_{norm_to}"

            candidates = _get_train_candidates(
                cur_station, cur_trip, cur_delay, to, realtime_map, base_time_map
            )

            transfer_time = 0
            if transfer_key in transfer_map:
                transfer_time = transfer_map[transfer_key]
            elif norm_cur == norm_to:
                # Same physical station, different platform — default transfer.
                transfer_time = 120

            if transfer_time > 0:
                candidates.append({
                    "type": "transfer",
                    "trip": "",
                    "train": 0,
                    "raw_delay": 0,
                    "wait": 0,
                    "transfer": transfer_time,
                    "source": "transfer",
                    "edge_status": "transfer",
                })

            for c in candidates:
                transfer = c.get("transfer", 0)

                if c["type"] == "train":
                    if cur_trip and cur_trip == c["trip"]:
                        added_delay = max(c["raw_delay"] - cur_delay, 0)
                    else:
                        added_delay = max(c["raw_delay"], 0)
                    next_trip = c["trip"]
                    next_delay = float(c["raw_delay"])
                else:
                    added_delay = 0
                    next_trip = ""
                    next_delay = 0.0

                penalty = TRANSFER_PENALTY if transfer > 0 else 0
                edge_cost = c["wait"] + c["train"] + added_delay + transfer + penalty
                next_state = _state_id(to, next_trip, next_delay)
                alt = dist.get(current, float("inf")) + edge_cost

                if alt < dist.get(next_state, float("inf")):
                    dist[next_state] = alt
                    prev[next_state] = {
                        "from_state": current,
                        "from": cur_station,
                        "to": to,
                    }
                    heapq.heappush(heap, (alt, next_state))

    if final_state is None:
        return [], float("inf")

    # Reconstruct station path from prev chain.
    path = []
    cur = final_state
    while cur in prev:
        path.append(prev[cur]["to"])
        cur = prev[cur]["from_state"]
    path.append(_parse_state(cur)[0])  # start station
    path.reverse()
    return path, dist[final_state]


# --------------------------------------------------------------------------- #
# KeyedBroadcastProcessFunction                                                 #
# --------------------------------------------------------------------------- #

class RoutingBroadcastFunction(KeyedBroadcastProcessFunction):
    """
    Joins the query stream (keyed by start station) with the broadcast realtime
    state (live MTA edge data) to run state-based Dijkstra in memory-local state.

    process_broadcast_element  →  update realtime edge list in broadcast state
    process_element            →  merge static + live data, run Dijkstra, write Redis
    """

    def open(self, runtime_context):
        """
        Called once per TaskManager subtask on startup.
        Loads all static data into instance memory so queries never touch disk.
        """
        import redis as _redis_lib

        # In-memory mirror of broadcast state. Updated O(1) on every
        # process_broadcast_element call; read directly in process_element
        # without touching broadcast state (read-only context has no entries()).
        # None = not yet initialised; populated lazily on first broadcast element
        # so that a checkpoint-restore replay populates it correctly.
        self._realtime_map: dict | None = None

        self._redis = _redis_lib.Redis.from_url(
            REDIS_URL,
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )

        # -- Adjacency list (graph) and station groups ---------------------- #
        self._graph: dict = {}           # {station: [neighbor, ...]}
        self._station_groups: dict = {}  # {normalized_id: set(directional_ids)}

        def add_edge(frm, to):
            self._graph.setdefault(frm, [])
            if to not in self._graph[frm]:
                self._graph[frm].append(to)
            for sid in (frm, to):
                norm = _normalize(sid)
                self._station_groups.setdefault(norm, set()).add(sid)

        try:
            with open(BASE_EDGES_PATH, encoding="utf-8") as fh:
                for edge in json.load(fh):
                    add_edge(edge["from"], edge["to"])
        except Exception as exc:
            print(f"[WARN] Could not load base edges: {exc}")

        # -- Base travel times --------------------------------------------- #
        self._base_time_map: dict = {}   # {"from_to": seconds}

        try:
            with open(BASE_EDGES_TIME_PATH, encoding="utf-8") as fh:
                for edge in json.load(fh):
                    key = f"{edge['from']}_{edge['to']}"
                    self._base_time_map[key] = float(edge["travel_time"])
                    add_edge(edge["from"], edge["to"])
        except Exception as exc:
            print(f"[WARN] Could not load base edge times: {exc}")

        # -- Transfer times and transfer edges ----------------------------- #
        self._transfer_map: dict = {}    # {"norm_from_norm_to": seconds}

        try:
            with open(TRANSFERS_PATH, encoding="utf-8") as fh:
                lines = fh.read().strip().split("\n")
            for line in lines[1:]:
                parts = line.strip().split(",")
                if len(parts) < 4:
                    continue
                from_id, to_id = parts[0], parts[1]
                try:
                    min_time = int(parts[3])
                except ValueError:
                    continue
                tkey = f"{from_id}_{to_id}"
                self._transfer_map[tkey] = min_time

                # Add transfer edges between all directional variants.
                from_set = self._station_groups.get(from_id, set())
                to_set = self._station_groups.get(to_id, set())
                for a in from_set:
                    for b in to_set:
                        add_edge(a, b)
        except Exception as exc:
            print(f"[WARN] Could not load transfers: {exc}")

    # ------------------------------------------------------------------ #
    # Broadcast side: incoming live MTA edge                              #
    # ------------------------------------------------------------------ #

    def process_broadcast_element(
        self,
        edge_json: str,
        ctx: "KeyedBroadcastProcessFunction.Context",
        out=None,
    ) -> None:
        """
        Updates one edge-pair key in the broadcast map.
        Each key is "{from}_{to}"; value is a JSON list of trip entries.
        Only the affected key is read and written — O(1) per message.
        """
        try:
            edge = json.loads(edge_json)
        except json.JSONDecodeError:
            return

        frm = edge.get("from")
        to = edge.get("to")
        if not frm or not to:
            return

        entry = {
            "trip_id": edge.get("trip_id", ""),
            "travel_time": float(edge.get("travel_time", edge.get("weight", -1))),
            "delay": float(edge.get("delay", 0)),
            "eta_to_from": edge.get("eta_to_from"),
            "edge_status": edge.get("edge_status", edge.get("status", "static")),
        }

        state = ctx.get_broadcast_state(EDGE_STATE_DESCRIPTOR)

        # Lazy-init: on the first call after a checkpoint restore, rebuild the
        # in-memory mirror from broadcast state. entries() is available here
        # (writable context) but not in process_element (read-only context).
        if self._realtime_map is None:
            self._realtime_map = {
                k: json.loads(v)
                for k, v in state.items()
                if v
            }

        key = f"{frm}_{to}"
        existing: list = self._realtime_map.get(key, [])

        trip_id = entry["trip_id"]
        if trip_id:
            existing = [e for e in existing if e["trip_id"] != trip_id]
        existing.append(entry)

        self._realtime_map[key] = existing
        state.put(key, json.dumps(existing))

    # ------------------------------------------------------------------ #
    # Query side: incoming user route request                             #
    # ------------------------------------------------------------------ #

    def process_element(
        self,
        query_json: str,
        ctx: "KeyedBroadcastProcessFunction.ReadOnlyContext",
        out=None,
    ) -> None:
        """
        Retrieves live realtime state, merges with static data, runs
        state-based Dijkstra, and writes the result to Redis.
        """
        try:
            query = json.loads(query_json)
        except json.JSONDecodeError:
            return

        request_id = query.get("request_id", "unknown")
        start = query.get("start", "")
        end = query.get("end", "")

        try:
            realtime_map: dict = self._realtime_map if self._realtime_map is not None else {}

            path, cost = dijkstra_state(
                self._graph,
                self._base_time_map,
                realtime_map,
                self._transfer_map,
                start,
                end,
            )

            if cost == float("inf"):
                result = {
                    "request_id": request_id,
                    "path": [],
                    "cost": -1,
                    "error": f"No path found from '{start}' to '{end}'",
                }
            else:
                result = {
                    "request_id": request_id,
                    "path": path,
                    "cost": round(cost, 2),
                }

        except Exception as exc:
            result = {
                "request_id": request_id,
                "path": [],
                "cost": -1,
                "error": str(exc),
            }

        self._redis.setex(
            f"result:{request_id}",
            RESULT_TTL_S,
            json.dumps(result),
        )


# --------------------------------------------------------------------------- #
# Job assembly                                                                  #
# --------------------------------------------------------------------------- #

def build_kafka_source(topic: str, group_id: str) -> KafkaSource:
    return (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_topics(topic)
        .set_group_id(group_id)
        .set_starting_offsets(KafkaOffsetsInitializer.latest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )


def main() -> None:
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(PARALLELISM)
    env.enable_checkpointing(10_000)

    edge_source = build_kafka_source("mta_edges", "flink-edge-consumer")
    edge_stream = env.from_source(
        edge_source,
        WatermarkStrategy.no_watermarks(),
        "MTA Edge Source",
    )

    query_source = build_kafka_source("user_queries", "flink-query-consumer")
    query_stream = env.from_source(
        query_source,
        WatermarkStrategy.no_watermarks(),
        "User Query Source",
    )

    broadcast_stream = edge_stream.broadcast(EDGE_STATE_DESCRIPTOR)

    keyed_queries = query_stream.key_by(
        lambda raw: json.loads(raw).get("request_id", "__unknown__"),
        key_type=Types.STRING(),
    )

    result_stream = keyed_queries.connect(broadcast_stream).process(
        RoutingBroadcastFunction(),
        output_type=Types.STRING(),
    )

    result_sink = (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA_BROKERS)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic("route_results")
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )
    result_stream.sink_to(result_sink)

    env.execute("MTA Predictive Router")


if __name__ == "__main__":
    main()
