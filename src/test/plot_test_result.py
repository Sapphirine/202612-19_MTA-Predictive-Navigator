import matplotlib
matplotlib.use("Agg")   # headless-safe; remove if running in a notebook
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import numpy as np

# ── Data from the sweep (n=10 000 req/level, poll-timeout=30 s) ───────────── #
concurrency = [100,    500,    1000,   2000,   3000,   5000,    8000,    10000]
p50         = [1955.4, 1909.2, 2295.5, 3235.2, 4292.4, 5912.4,  7680.1,  6270.5]
p95         = [2094.2, 3035.3, 3625.9, 4894.1, 6333.4, 9426.1, 10943.0,  6270.9]
p99         = [2140.0, 3237.6, 4381.3, 5674.9, 6765.4,10078.5, 11619.3,  6270.9]
rps         = [   60,    269,    411,    541,    567,    690,     691,     1385]
ok_pct      = [  100,    100,    100,    100,     99,     90,      35,        0]

# c=10000 is a total-failure point (0% OK, 9994/10000 errors).
# Its "latency" (6270 ms) comes from only 6 surviving requests — not meaningful.
# Its "1385 r/s" is error throughput, not useful work — excluded from the line.
COLLAPSE_IDX = ok_pct.index(0)   # index of the first 0%-OK point

x = np.array(concurrency)

# ── Canvas ─────────────────────────────────────────────────────────────────── #
fig, ax1 = plt.subplots(figsize=(13, 6))
ax2 = ax1.twinx()

# ── Background zones: stable / degrading / collapsed ─────────────────────── #
ax1.axvspan(x[0] * 0.8, 3000,  alpha=0.04, color="#27ae60")  # green:  stable
ax1.axvspan(3000,        8000,  alpha=0.05, color="#f39c12")  # orange: degrading
ax1.axvspan(8000,        12000, alpha=0.09, color="#e74c3c")  # red:    collapsed
for xv, label, ypos in [
    (3000, "Errors begin\nc = 3 000",  12200),
    (8000, "65 % errors\nc = 8 000",   12200),
]:
    ax1.axvline(xv, color="#888", linestyle=":", linewidth=1.2, zorder=3)
    ax1.text(xv * 1.04, ypos, label, color="#555", fontsize=7.5,
             fontweight="bold", va="top")

# ── Latency lines (left axis) ─────────────────────────────────────────────── #
COLORS = {"p50": "#3498db", "p95": "#e67e22", "p99": "#c0392b"}

l_p50, = ax1.plot(x, p50, "o--", color=COLORS["p50"], lw=2,   ms=6, label="P50 latency")
l_p95, = ax1.plot(x, p95, "s--", color=COLORS["p95"], lw=2,   ms=6, label="P95 latency")
l_p99, = ax1.plot(x, p99, "D-",  color=COLORS["p99"], lw=2.2, ms=6, label="P99 latency", zorder=4)

ax1.set_xlabel("Concurrency", fontsize=12)
ax1.set_ylabel("Latency (ms)", fontsize=12, color="#2c3e50")
ax1.set_xscale("log")
ax1.set_xlim(x[0] * 0.8, 12000)
ax1.set_ylim(0, 14000)
ax1.tick_params(axis="y", labelcolor="#2c3e50")
ax1.xaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
ax1.yaxis.set_major_formatter(ticker.FuncFormatter(lambda v, _: f"{int(v):,}"))
ax1.grid(True, which="both", linestyle="--", alpha=0.25)

# ── Throughput line (right axis) — exclude the collapse point ─────────────── #
x_rps   = np.array([c for i, c in enumerate(concurrency) if i != COLLAPSE_IDX])
y_rps   = [r for i, r in enumerate(rps)    if i != COLLAPSE_IDX]
l_rps, = ax2.plot(x_rps, y_rps, "^-", color="#27ae60", lw=2.5, ms=8,
                  label="Throughput (r/s)", zorder=5)
# Collapsed point: hollow marker + annotation
ax2.plot(concurrency[COLLAPSE_IDX], rps[COLLAPSE_IDX],
         "^", mfc="none", mec="#e74c3c", mew=2, ms=9, zorder=6)
ax2.annotate("all errors\n(meaningless)", color="#e74c3c",
             xy=(concurrency[COLLAPSE_IDX], rps[COLLAPSE_IDX]),
             xytext=(concurrency[COLLAPSE_IDX] * 0.38, rps[COLLAPSE_IDX] - 120),
             fontsize=7.5, fontweight="bold",
             arrowprops=dict(arrowstyle="->", color="#e74c3c", lw=1.1))

ax2.set_ylabel("Throughput (r/s)", fontsize=12, color="#27ae60")
ax2.tick_params(axis="y", labelcolor="#27ae60")
ax2.set_ylim(0, max(y_rps) * 1.6)

# Mark peak throughput (excluding collapse point)
peak_idx = int(np.argmax(y_rps))
ax2.annotate(
    f"peak {y_rps[peak_idx]} r/s",
    xy=(x_rps[peak_idx], y_rps[peak_idx]),
    xytext=(x_rps[peak_idx] * 0.42, y_rps[peak_idx] + 50),
    fontsize=8.5, color="#27ae60", fontweight="bold",
    arrowprops=dict(arrowstyle="->", color="#27ae60", lw=1.2),
)

# ── Success-rate labels at degraded points ────────────────────────────────── #
for c, ok in zip(concurrency, ok_pct):
    if ok < 100:
        label = f"{ok}% OK" if ok > 0 else "COLLAPSED\n0% OK"
        color = "#c0392b" if ok == 0 else "#e67e22" if ok < 50 else "#e67e22"
        ax1.text(c, 400, label, ha="center", va="bottom",
                 fontsize=7.5, color=color, fontweight="bold")

# ── Legend ────────────────────────────────────────────────────────────────── #
lines  = [l_p50, l_p95, l_p99, l_rps]
labels = [l.get_label() for l in lines]
ax1.legend(lines, labels, loc="upper left", fontsize=10, framealpha=0.85)

# ── Title & layout ────────────────────────────────────────────────────────── #
plt.title(
    "MTA Router — Latency & Throughput vs. Concurrency",
    fontsize=14, fontweight="bold", pad=14,
)
fig.tight_layout()
out = "performance_curve.png"
plt.savefig(out, dpi=300, bbox_inches="tight")
print(f"Saved → {out}")
