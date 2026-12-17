#!/usr/bin/env python3
"""
delay_editor.py — inject realistic delay profiles into edges_output.json for debugging.

Delay model (per trip):
  - Edges well before the incident:  0 s
  - Edges approaching (rise_width):  linear ramp  0 → peak
  - Incident edge:                   peak delay
  - Each edge after:                 peak × recovery_rate ^ k   (exponential decay)

This mimics a real MTA scenario: a train encounters an obstacle, the delay builds,
then MTA adjusts speed and the delay gradually burns off over subsequent stops.

Usage (from project root):
    uv run python scripts/delay_editor.py

Commands once running:
    routes    — list all routes with current delay status
    trips     — list every trip on a chosen route
    inject    — apply a delay wave to one specific trip
    incident  — simulate a station incident affecting ALL trips on a route
    reset     — clear injected delays (one route or all)
    save      — write changes to both output files
    help / quit
"""

import json
from collections import defaultdict
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
EDGES_FILE = ROOT / "data/output/edges_output.json"
DELAY_FILE = ROOT / "data/output/edges_output_delay.json"


# ─── File I/O ─────────────────────────────────────────────────────────────────

def load_edges() -> list[dict]:
    with open(EDGES_FILE) as f:
        return [json.loads(line) for line in f if line.strip()]


def save_edges(edges: list[dict]):
    with open(EDGES_FILE, "w") as f:
        for e in edges:
            f.write(json.dumps(e) + "\n")
    delayed = [e for e in edges if e["delay"] != 0]
    with open(DELAY_FILE, "w") as f:
        for e in delayed:
            f.write(json.dumps(e) + "\n")
    print(f"  Saved {len(edges):,} edges  →  {EDGES_FILE.name}")
    print(f"  Saved {len(delayed):,} delayed edges  →  {DELAY_FILE.name}")


def build_index(edges: list[dict]) -> dict:
    """Returns {route: {trip_id: [edge, ...]}} sorted by stop sequence."""
    idx: dict = defaultdict(lambda: defaultdict(list))
    for e in edges:
        idx[e["route"]][e["trip_id"]].append(e)
    for trips in idx.values():
        for trip_edges in trips.values():
            trip_edges.sort(key=lambda e: e["from_stop_sequence"])
    return idx


# ─── Delay model ──────────────────────────────────────────────────────────────

def delay_wave(
    n: int,
    incident_idx: int,
    peak: int,
    rise_width: int = 3,
    recovery_rate: float = 0.65,
) -> list[int]:
    """
    Produce a delay profile for n edges.

    Example with peak=300, rise_width=3, recovery_rate=0.65, incident_idx=5:

      edge:    0   1   2   3   4   5    6    7    8    9   10
      delay:   0   0  100 200 300 300  195  127   82   53   35
                        ←ramp→       ←──── exponential decay ────
    """
    delays = []
    rise_start = incident_idx - rise_width
    for i in range(n):
        if i < rise_start:
            d = 0
        elif i < incident_idx:
            steps_into_ramp = i - rise_start
            d = int(peak * steps_into_ramp / rise_width)
        elif i == incident_idx:
            d = peak
        else:
            k = i - incident_idx
            d = int(peak * (recovery_rate ** k))
        delays.append(d)
    return delays


def apply_delays(trip_edges: list[dict], delays: list[int]):
    for edge, d in zip(trip_edges, delays):
        edge["delay"] = d
        edge["status"] = "delayed" if d > 0 else "on_time"
        edge["weight"] = edge["travel_time"] + max(d, 0)


# ─── Display helpers ──────────────────────────────────────────────────────────

BAR_WIDTH = 28
BAR_SCALE = 10  # seconds per █


def delay_bar(d: int) -> str:
    filled = min(abs(d) // BAR_SCALE, BAR_WIDTH)
    char = "█" if d >= 0 else "▒"
    return char * filled


def show_preview(trip_edges: list[dict], delays: list[int]):
    print(f"\n  {'Edge':<15}  {'Seq':>4}  {'Old':>6}  {'New':>6}  Bar (each █={BAR_SCALE}s)")
    print(f"  {'-'*15}  {'----':>4}  {'------':>6}  {'------':>6}")
    for edge, d in zip(trip_edges, delays):
        label = f"{edge['from']}→{edge['to']}"
        old = edge["delay"]
        bar = delay_bar(d)
        print(f"  {label:<15}  {edge['from_stop_sequence']:>4}  {old:>5}s  {d:>5}s  {bar}")


# ─── Input helpers ────────────────────────────────────────────────────────────

def ask_int(prompt: str, default: int | None = None) -> int:
    suffix = f" [{default}]" if default is not None else ""
    while True:
        raw = input(f"  {prompt}{suffix}: ").strip()
        if not raw and default is not None:
            return default
        try:
            return int(raw)
        except ValueError:
            print("    Please enter a whole number.")


def ask_float(prompt: str, default: float) -> float:
    while True:
        raw = input(f"  {prompt} [{default}]: ").strip()
        if not raw:
            return default
        try:
            v = float(raw)
            if 0.0 < v < 1.0:
                return v
            print("    Please enter a value strictly between 0 and 1.")
        except ValueError:
            print("    Please enter a decimal number.")


# ─── Commands ─────────────────────────────────────────────────────────────────

def cmd_routes(idx: dict):
    print(f"\n  {'Route':<6}  {'Trips':>5}  {'Delayed':>7}")
    print(f"  {'-----':<6}  {'-----':>5}  {'-------':>7}")
    for route in sorted(idx):
        trips = idx[route]
        n_delayed = sum(
            1 for edges in trips.values() if any(e["delay"] > 0 for e in edges)
        )
        print(f"  {route:<6}  {len(trips):>5}  {n_delayed:>7}")


def cmd_trips(idx: dict):
    route = input("  Route: ").strip().upper()
    if route not in idx:
        print(f"  Route {route!r} not found.")
        return
    print(f"\n  Trips on {route}:")
    for i, (tid, edges) in enumerate(sorted(idx[route].items())):
        stops = [edges[0]["from"]] + [e["to"] for e in edges]
        stop_preview = " → ".join(stops[:4]) + ("…" if len(stops) > 4 else "")
        max_d = max(e["delay"] for e in edges)
        flag = f"  ⚠ max delay {max_d}s" if max_d > 0 else ""
        print(f"  [{i:>3}] {tid:<30} {stop_preview}{flag}")


def cmd_inject(idx: dict):
    """Interactive wizard: inject a wave into one trip."""
    route = input("  Route (e.g. L, A, 1): ").strip().upper()
    if route not in idx:
        print(f"  Route {route!r} not found.")
        return

    trip_list = sorted(idx[route].keys())
    print(f"\n  Trips on {route}:")
    for i, tid in enumerate(trip_list):
        edges = idx[route][tid]
        stops = [edges[0]["from"]] + [e["to"] for e in edges]
        print(f"  [{i:>3}] {tid}  {' → '.join(stops[:3])}{'…' if len(stops)>3 else ''}")

    t_idx = ask_int(f"Trip index (0–{len(trip_list)-1})")
    if not (0 <= t_idx < len(trip_list)):
        print("  Out of range.")
        return
    trip_id = trip_list[t_idx]
    edges = idx[route][trip_id]

    print(f"\n  Edges for {trip_id}:")
    for i, e in enumerate(edges):
        print(
            f"  [{i:>3}] {e['from']:6s} → {e['to']:6s}"
            f"  seq:{e['from_stop_sequence']:>3}"
            f"  delay:{e['delay']:>5}s"
            f"  eta:{e['eta_to_from']:>6}s"
            f"  {e['edge_status']}"
        )

    default_inc = max(1, len(edges) // 4)
    incident_idx = ask_int(f"Incident edge index (0–{len(edges)-1}, peak delay here)", default=default_inc)
    if not (0 <= incident_idx < len(edges)):
        print("  Out of range.")
        return

    peak = ask_int("Peak delay in seconds  (e.g. 120=2 min, 300=5 min)", default=180)
    rise_width = ask_int("Rise: edges before incident that ramp up to peak", default=min(3, incident_idx))
    rise_width = min(rise_width, incident_idx)
    recovery_rate = ask_float(
        "Recovery rate per stop after peak  (0.5=fast, 0.7=slow, <1 required)",
        default=0.65,
    )

    delays = delay_wave(len(edges), incident_idx, peak, rise_width, recovery_rate)
    show_preview(edges, delays)

    if input("\n  Apply? [y/N]: ").strip().lower() == "y":
        apply_delays(edges, delays)
        print("  Applied. Type 'save' to write to disk.")


def cmd_incident(idx: dict):
    """Simulate a station incident: apply a delay wave to EVERY trip on a route
    that passes through the incident station."""
    route = input("  Route: ").strip().upper()
    if route not in idx:
        print(f"  Route {route!r} not found.")
        return
    station = input("  Incident station stop_id (e.g. L20S): ").strip()
    peak = ask_int("Peak delay in seconds", default=240)
    recovery_rate = ask_float("Recovery rate per stop after peak", default=0.65)

    affected = []
    for tid, edges in idx[route].items():
        inc_idx = next((i for i, e in enumerate(edges) if e["from"] == station), None)
        if inc_idx is None:
            continue
        rise_width = min(3, inc_idx)
        delays = delay_wave(len(edges), inc_idx, peak, rise_width, recovery_rate)
        apply_delays(edges, delays)
        affected.append(tid)

    if not affected:
        print(f"  No trips on route {route} pass through {station}.")
    else:
        print(f"  Applied incident to {len(affected)} trips: {', '.join(affected[:5])}"
              + ("…" if len(affected) > 5 else ""))
        print("  Type 'save' to write to disk.")


def cmd_reset(idx: dict):
    scope = input("  Reset [r]oute or [a]ll? ").strip().lower()
    if scope.startswith("r"):
        route = input("  Route: ").strip().upper()
        if route not in idx:
            print(f"  Route {route!r} not found.")
            return
        targets = {route: idx[route]}
    else:
        targets = idx

    count = 0
    for trips in targets.values():
        for edges in trips.values():
            for e in edges:
                e["delay"] = 0
                e["status"] = "on_time"
                e["weight"] = e["travel_time"]
                count += 1
    print(f"  Reset {count:,} edges. Type 'save' to write to disk.")


# ─── Main loop ────────────────────────────────────────────────────────────────

HELP = """
  routes    — list routes and their current delay counts
  trips     — list all trips on a chosen route
  inject    — delay wave wizard for one specific trip
  incident  — simulate a station incident on all trips of a route
  reset     — clear injected delays (one route or all)
  save      — write changes to edges_output.json + edges_output_delay.json
  help      — show this message
  quit      — exit (unsaved changes are lost)
"""


def main():
    print("Loading edges…", end=" ", flush=True)
    edges = load_edges()
    idx = build_index(edges)
    n_routes = len(idx)
    n_trips = sum(len(v) for v in idx.values())
    print(f"{len(edges):,} edges  ·  {n_trips:,} trips  ·  {n_routes} routes")
    print(HELP)

    while True:
        try:
            raw = input("delay-editor> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break

        cmd = raw.lower().split()[0] if raw.strip() else ""

        if cmd in ("q", "quit", "exit"):
            break
        elif cmd in ("h", "help", "?"):
            print(HELP)
        elif cmd == "routes":
            cmd_routes(idx)
        elif cmd == "trips":
            cmd_trips(idx)
        elif cmd == "inject":
            cmd_inject(idx)
        elif cmd == "incident":
            cmd_incident(idx)
        elif cmd == "reset":
            cmd_reset(idx)
        elif cmd == "save":
            save_edges(edges)
        elif cmd:
            print(f"  Unknown command {raw!r}. Type 'help'.")


if __name__ == "__main__":
    main()
