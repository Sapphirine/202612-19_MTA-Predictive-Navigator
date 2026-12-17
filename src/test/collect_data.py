#!/usr/bin/env python3
"""
Latency sweep — runs stress_test.py across a concurrency ladder and
prints a summary table of P50 / P95 / P99 / P99.9 at the end.

Usage:
    uv run python src/test/collect_data.py [options]

    --n               Requests per level          (default: 200)
    --concurrencies   Comma-separated levels       (default: 1,10,50,100,200,300,400,500)
    --poll-timeout    Per-request poll timeout (s)  (default: 20)
    --url             Gateway base URL             (default: http://localhost:8000)
"""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
import threading
import time
from dataclasses import dataclass


# --------------------------------------------------------------------------- #
# Result dataclass                                                              #
# --------------------------------------------------------------------------- #

@dataclass
class LevelResult:
    concurrency: int
    p50:         float | None = None
    p95:         float | None = None
    p99:         float | None = None
    p999:        float | None = None
    throughput:  float | None = None
    successful:  int   | None = None
    errors:      int   | None = None
    timeouts:    int   | None = None
    elapsed_s:   float | None = None
    wall_s:      float        = 0.0
    status:      str          = "ok"   # ok | parse_error | timeout | crash

    @property
    def success_rate(self) -> str:
        total = (self.successful or 0) + (self.errors or 0) + (self.timeouts or 0)
        if total == 0 or self.successful is None:
            return "—"
        return f"{100 * self.successful / total:.0f}%"


# --------------------------------------------------------------------------- #
# Output parsing                                                                #
# --------------------------------------------------------------------------- #

def _f(m: re.Match | None) -> float | None:
    return float(m.group(1)) if m else None


def _i(m: re.Match | None) -> int | None:
    return int(m.group(1).replace(",", "")) if m else None


def parse_stress_output(text: str, concurrency: int) -> LevelResult:
    r = LevelResult(concurrency=concurrency)
    r.p50        = _f(re.search(r"P50 latency\s+([\d.]+)\s+ms",   text))
    r.p95        = _f(re.search(r"P95 latency\s+([\d.]+)\s+ms",   text))
    r.p99        = _f(re.search(r"P99 latency\s+([\d.]+)\s+ms",   text))
    r.p999       = _f(re.search(r"P99\.9 latency\s+([\d.]+)\s+ms", text))
    r.throughput = _f(re.search(r"Throughput\s+([\d.]+)\s+req",   text))
    r.successful = _i(re.search(r"Successful\s+([\d,]+)",         text))
    r.errors     = _i(re.search(r"Errors\s+([\d,]+)",             text))
    r.timeouts   = _i(re.search(r"Timeouts\s+([\d,]+)",           text))
    r.elapsed_s  = _f(re.search(r"Elapsed\s+([\d.]+)\s+s",        text))
    if r.p99 is None:
        r.status = "parse_error"
    return r


# --------------------------------------------------------------------------- #
# Run one concurrency level                                                     #
# --------------------------------------------------------------------------- #

def _ticker(stop: threading.Event, t0: float) -> None:
    """Background thread: prints elapsed seconds every 10 s until stop is set."""
    while not stop.wait(timeout=10):
        print(f"[{int(time.perf_counter() - t0)}s]", end=" ", flush=True)


def run_level(
    concurrency: int,
    n: int,
    poll_timeout: float,
    url: str,
    idx: int,
    total: int,
) -> LevelResult:
    # Rough estimate so the user knows how long to expect
    est_s = (n / max(concurrency, 1)) * 1.5 + 40
    print(
        f"  [{idx}/{total}]  concurrency={concurrency:<4}  "
        f"n={n}  poll-timeout={poll_timeout:.0f}s  (est. {est_s:.0f}s)  ",
        end="",
        flush=True,
    )
    t0 = time.perf_counter()

    stop_event = threading.Event()
    ticker = threading.Thread(target=_ticker, args=(stop_event, t0), daemon=True)
    ticker.start()

    cmd = (
        f"uv run python src/test/stress_test.py"
        f" --n {n}"
        f" --concurrency {concurrency}"
        f" --poll-timeout {poll_timeout}"
        f" --url {url}"
        f" --no-histogram"
    )
    wall_timeout = int(n * poll_timeout + 120)
    output = ""

    try:
        proc = subprocess.run(
            cmd, shell=True, capture_output=True, text=True, timeout=wall_timeout,
        )
        # stress_test.py exits 1 when SLO is missed — output is still valid
        output = proc.stdout + proc.stderr
        result = parse_stress_output(output, concurrency)
    except subprocess.TimeoutExpired:
        result = LevelResult(concurrency=concurrency, status="timeout")
    except Exception:
        result = LevelResult(concurrency=concurrency, status="crash")
    finally:
        stop_event.set()
        ticker.join(timeout=1)

    result.wall_s = time.perf_counter() - t0
    tag = f"p99={result.p99:.0f} ms" if result.p99 is not None else result.status
    print(f"→ {tag}  ({result.wall_s:.1f}s)", flush=True)
    return result


# --------------------------------------------------------------------------- #
# Summary table                                                                 #
# --------------------------------------------------------------------------- #

def _fmt(v: float | None, spec: str = ".1f") -> str:
    return f"{v:{spec}}" if v is not None else "—"


def print_summary_table(results: list[LevelResult], n: int, url: str) -> None:
    # (header, width, right-align)
    COLS = [
        ("Concur.",  7, True),
        ("P50 ms",   8, True),
        ("P95 ms",   8, True),
        ("P99 ms",   8, True),
        ("P99.9 ms", 9, True),
        ("r/s",      6, True),
        ("OK %",     5, True),
        ("Errors",   6, True),
        ("Timeout",  7, True),
        ("Wall s",   6, True),
    ]

    def sep(char: str = "─") -> str:
        return "+" + "+".join(char * (w + 2) for _, w, _ in COLS) + "+"

    def row_line(cells: list[str]) -> str:
        parts = []
        for cell, (_, w, right) in zip(cells, COLS):
            parts.append(f" {cell:>{w}} " if right else f" {cell:<{w}} ")
        return "|" + "|".join(parts) + "|"

    header_cells = [h for h, _, _ in COLS]

    print()
    print(f"  Latency sweep — {n} req / level   {url}")
    print(sep("─"))
    print(row_line(header_cells))
    print(sep("═"))

    for r in results:
        if r.status != "ok":
            # Fill first cell with concurrency, rest with status reason
            blank = "—"
            cells = [
                str(r.concurrency),
                blank, blank, blank, blank, blank,
                r.status[:COLS[6][1]],
                blank, blank,
                _fmt(r.wall_s),
            ]
        else:
            cells = [
                str(r.concurrency),
                _fmt(r.p50),
                _fmt(r.p95),
                _fmt(r.p99),
                _fmt(r.p999),
                _fmt(r.throughput, ".0f"),
                r.success_rate,
                str(r.errors   or 0),
                str(r.timeouts or 0),
                _fmt(r.wall_s),
            ]
        print(row_line(cells))

    print(sep("─"))
    print()


# --------------------------------------------------------------------------- #
# Entry point                                                                   #
# --------------------------------------------------------------------------- #

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Collect latency metrics across a concurrency ladder",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--n", type=int, default=200,
                   help="Total requests per concurrency level")
    p.add_argument("--concurrencies", default="1,10,50,100,200,300,400,500",
                   help="Comma-separated concurrency levels")
    p.add_argument("--poll-timeout", type=float, default=20.0,
                   help="Per-request poll timeout passed to stress_test (seconds)")
    p.add_argument("--url", default="http://localhost:8000",
                   help="Gateway base URL")
    return p.parse_args()


def main() -> None:
    args = parse_args()
    levels = [int(x.strip()) for x in args.concurrencies.split(",")]

    print(f"\nLatency sweep — {len(levels)} level(s), {args.n} req each")
    print(f"  URL:          {args.url}")
    print(f"  Poll timeout: {args.poll_timeout}s")
    print(f"  Levels:       {args.concurrencies}\n")

    results: list[LevelResult] = []
    sweep_start = time.perf_counter()

    for idx, c in enumerate(levels, 1):
        results.append(run_level(c, args.n, args.poll_timeout, args.url, idx, len(levels)))

    total_wall = time.perf_counter() - sweep_start
    print(f"\n  Sweep complete in {total_wall:.1f}s")

    print_summary_table(results, args.n, args.url)


if __name__ == "__main__":
    main()
