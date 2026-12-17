"""
Asyncio Stress Test — MTA Route Gateway
────────────────────────────────────────
Simulates concurrent route requests and reports P50/P95/P99/P99.9
end-to-end latency (gateway POST + Flink computation + Redis poll).

Usage:
    python src/test/stress_test.py [options]

    --url           Gateway base URL       (default: http://localhost:8000)
    --n             Total requests         (default: 10 000)
    --concurrency   Max parallel conns     (default: 500)
    --warmup        Pre-timing requests    (default: 20)
    --slo           P99 target ms          (default: 100)
    --poll-interval Seconds between polls  (default: 0.04)
    --poll-timeout  Seconds until timeout  (default: 5.0)
    --no-histogram  Skip latency histogram

Requirements:
    pip install aiohttp numpy

Exit code:
    0  P99 < --slo   (SLO met)
    1  P99 >= --slo  (SLO missed)
"""

from __future__ import annotations

import argparse
import asyncio
import json
import random
import sys
import time
from dataclasses import dataclass, field

import aiohttp
import numpy as np

# --------------------------------------------------------------------------- #
# Station pairs sampled uniformly at random for each request                   #
# --------------------------------------------------------------------------- #

STATION_PAIRS: list[tuple[str, str]] = [
    ("A12S", "A15S"),
    ("F03N", "F01N"),
    ("R06N", "R08N"),
    ("L10S", "L08S"),
    ("G31N", "G30N"),
    ("D09N", "D10N"),
    ("R34S", "R35S"),
    ("721S", "720S"),
    ("504N", "505N"),
    ("M05S", "M04S"),
    ("J16S", "J19S"),
    ("H09N", "H08N"),
    ("626S", "627S"),
    ("408N", "409N"),
    ("A27S", "A24S"),
    ("705N", "702N"),
    ("636S", "635S"),
    ("B17N", "B16N"),
    ("R40N", "R39N"),
    ("G08N", "G14N"),
]


# --------------------------------------------------------------------------- #
# CLI config                                                                    #
# --------------------------------------------------------------------------- #

@dataclass
class Config:
    url: str
    n: int
    concurrency: int
    warmup: int
    slo_ms: float
    poll_interval: float
    poll_timeout: float
    histogram: bool


def parse_args() -> Config:
    p = argparse.ArgumentParser(
        description="MTA Gateway stress test",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--url", default="http://localhost:8000", help="Gateway base URL")
    p.add_argument("--n", type=int, default=10_000, help="Total route requests")
    p.add_argument("--concurrency", type=int, default=500, help="Max simultaneous connections")
    p.add_argument("--warmup", type=int, default=20, help="Warm-up requests (not timed)")
    p.add_argument("--slo", type=float, default=100.0, dest="slo_ms", help="P99 SLO in ms")
    p.add_argument("--poll-interval", type=float, default=0.04, help="Seconds between result polls")
    p.add_argument("--poll-timeout", type=float, default=5.0, help="Seconds before marking as timed out")
    p.add_argument("--no-histogram", action="store_false", dest="histogram", help="Skip latency histogram")
    args = p.parse_args()
    return Config(
        url=args.url,
        n=args.n,
        concurrency=args.concurrency,
        warmup=args.warmup,
        slo_ms=args.slo_ms,
        poll_interval=args.poll_interval,
        poll_timeout=args.poll_timeout,
        histogram=args.histogram,
    )


# --------------------------------------------------------------------------- #
# Result tracking                                                               #
# --------------------------------------------------------------------------- #

@dataclass
class BenchResult:
    latencies_ms: list[float] = field(default_factory=list)
    errors: int = 0
    timeouts: int = 0
    total_requests: int = 0
    elapsed_s: float = 0.0

    def record(self, latency_ms: float, status: str) -> None:
        self.total_requests += 1
        if status == "error":
            self.errors += 1
        elif status == "timeout":
            self.timeouts += 1
        else:
            self.latencies_ms.append(latency_ms)

    def percentile(self, p: float) -> float:
        if not self.latencies_ms:
            return float("nan")
        return float(np.percentile(self.latencies_ms, p))

    def throughput(self) -> float:
        return self.total_requests / self.elapsed_s if self.elapsed_s else 0.0

    def print_report(self, slo_ms: float) -> bool:
        """Print the summary table. Returns True when the P99 SLO is met."""
        p50  = self.percentile(50)
        p95  = self.percentile(95)
        p99  = self.percentile(99)
        p999 = self.percentile(99.9)
        passed = p99 < slo_ms

        print("\n" + "═" * 52)
        print(f"  MTA Gateway Benchmark  ({self.total_requests:,} requests)")
        print("═" * 52)
        print(f"  Elapsed         {self.elapsed_s:>8.2f} s")
        print(f"  Throughput      {self.throughput():>8.0f} req/s")
        print(f"  Successful      {len(self.latencies_ms):>8,}")
        print(f"  Errors          {self.errors:>8,}")
        print(f"  Timeouts        {self.timeouts:>8,}")
        print("─" * 52)
        print(f"  P50 latency     {p50:>8.1f} ms")
        print(f"  P95 latency     {p95:>8.1f} ms")
        print(f"  P99 latency     {p99:>8.1f} ms  {'✓ PASS' if passed else '✗ FAIL'} (<{slo_ms:.0f} ms)")
        print(f"  P99.9 latency   {p999:>8.1f} ms")
        print("═" * 52 + "\n")
        return passed


# --------------------------------------------------------------------------- #
# Single request coroutine                                                      #
# --------------------------------------------------------------------------- #

async def single_request(
    session: aiohttp.ClientSession,
    cfg: Config,
    start: str,
    end: str,
    result: BenchResult,
) -> None:
    t0 = time.perf_counter()
    status = "error"

    try:
        async with session.post(
            f"{cfg.url}/find-path",
            json={"start": start, "end": end},
            timeout=aiohttp.ClientTimeout(total=5),
        ) as resp:
            if resp.status != 202:
                result.record((time.perf_counter() - t0) * 1000, "error")
                return
            data = await resp.json()

        request_id: str = data["request_id"]

        deadline = time.perf_counter() + cfg.poll_timeout
        while time.perf_counter() < deadline:
            async with session.get(
                f"{cfg.url}/result/{request_id}",
                timeout=aiohttp.ClientTimeout(total=2),
            ) as resp:
                if resp.status == 200:
                    body = await resp.json()
                    status = body.get("status", "error")
                    if status != "pending":
                        break
            await asyncio.sleep(cfg.poll_interval)
        else:
            status = "timeout"

    except Exception:
        status = "error"

    result.record((time.perf_counter() - t0) * 1000, status)


# --------------------------------------------------------------------------- #
# Warm-up & benchmark runner                                                    #
# --------------------------------------------------------------------------- #

async def warmup(session: aiohttp.ClientSession, cfg: Config) -> None:
    print(f"  Warming up with {cfg.warmup} requests...")
    dummy = BenchResult()
    tasks = [
        single_request(session, cfg, *random.choice(STATION_PAIRS), dummy)
        for _ in range(cfg.warmup)
    ]
    await asyncio.gather(*tasks, return_exceptions=True)


async def run_benchmark(cfg: Config) -> BenchResult:
    result = BenchResult()
    semaphore = asyncio.Semaphore(cfg.concurrency)
    progress_step = max(cfg.n // 20, 1)   # print at every 5 %

    connector = aiohttp.TCPConnector(
        limit=cfg.concurrency,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        await warmup(session, cfg)

        async def bounded(start: str, end: str) -> None:
            async with semaphore:
                await single_request(session, cfg, start, end, result)
            done = result.total_requests
            if done % progress_step == 0 or done == cfg.n:
                pct = done * 100 // cfg.n
                print(f"  {pct:>3}%  ({done:,}/{cfg.n:,})", end="\r", flush=True)

        pairs = [random.choice(STATION_PAIRS) for _ in range(cfg.n)]
        tasks = [bounded(s, e) for s, e in pairs]

        print(f"  Firing {cfg.n:,} requests (concurrency={cfg.concurrency})...")
        t_start = time.perf_counter()
        await asyncio.gather(*tasks, return_exceptions=True)
        result.elapsed_s = time.perf_counter() - t_start
        print()   # clear the progress line

    return result


# --------------------------------------------------------------------------- #
# Latency histogram (ASCII)                                                     #
# --------------------------------------------------------------------------- #

def print_histogram(latencies_ms: list[float], buckets: int = 10) -> None:
    if not latencies_ms:
        return
    lo, hi = min(latencies_ms), max(latencies_ms)
    width = (hi - lo) / buckets or 1.0
    counts = [0] * buckets
    for v in latencies_ms:
        counts[min(int((v - lo) / width), buckets - 1)] += 1
    max_count = max(counts) or 1
    bar_width = 30

    print("  Latency histogram (ms):")
    for i, count in enumerate(counts):
        lo_b = lo + i * width
        hi_b = lo_b + width
        bar = "█" * int(count / max_count * bar_width)
        print(f"  {lo_b:6.1f}–{hi_b:6.1f}  {bar:<{bar_width}}  {count:>5,}")
    print()


# --------------------------------------------------------------------------- #
# Entry point                                                                   #
# --------------------------------------------------------------------------- #

async def main() -> int:
    cfg = parse_args()

    print(f"\nMTA Route Gateway — stress test")
    print(f"  Target:        {cfg.url}")
    print(f"  Requests:      {cfg.n:,}")
    print(f"  Concurrency:   {cfg.concurrency}")
    print(f"  Warm-up:       {cfg.warmup}")
    print(f"  P99 SLO:       <{cfg.slo_ms:.0f} ms")
    print(f"  Poll interval: {cfg.poll_interval * 1000:.0f} ms")
    print(f"  Poll timeout:  {cfg.poll_timeout:.1f} s\n")

    result = await run_benchmark(cfg)

    if cfg.histogram:
        print_histogram(result.latencies_ms)

    passed = result.print_report(cfg.slo_ms)
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
