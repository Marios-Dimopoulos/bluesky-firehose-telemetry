import numpy as np
import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec

# ─────────────────────────────────────────────
# Load data
# ─────────────────────────────────────────────
# CSV format: timestamp_sec, timestamp_nsec, commits, identity, account, info, buf_pct, cpu_pct
data = np.loadtxt("metrics_log.txt", delimiter=",")

ts_sec = data[:, 0]
ts_nsec = data[:, 1]
commits = data[:, 2]
identity = data[:, 3]
account = data[:, 4]
info = data[:, 5]
buf_pct = data[:, 6]
cpu_pct = data[:, 7]

# Total messages per second (Hz)
total_hz = commits + identity + account + info

# ─────────────────────────────────────────────
# Jitter calculation
# The monitor thread fires every second using TIMER_ABSTIME.
# Ideal period = exactly 1,000,000,000 ns.
# Jitter = actual elapsed ns - ideal ns, converted to ms.
# ─────────────────────────────────────────────
IDEAL_NS = 1_000_000_000

# Reconstruct full nanosecond timestamps
ts_full_ns = ts_sec * 1_000_000_000 + ts_nsec

# Delta between consecutive samples (should be ~1s)
deltas_ns = np.diff(ts_full_ns)

# Jitter in milliseconds (positive = late, negative = early)
jitter_ms = (deltas_ns - IDEAL_NS) / 1_000_000

# Time axis for jitter plot (starts from second sample)
t_jitter = ts_sec[1:] - ts_sec[0]

# Time axis for the rest
t = ts_sec - ts_sec[0]

# ─────────────────────────────────────────────
# Figure layout
# ─────────────────────────────────────────────
fig = plt.figure(figsize=(14, 11))
fig.suptitle(
    "Bluesky Firehose — Real-Time Telemetry Analysis\n(Raspberry Pi Zero 2W)",
    fontsize=14,
    fontweight="bold",
    y=0.98,
)

gs = gridspec.GridSpec(3, 1, hspace=0.55)

# ─────────────────────────────────────────────
# Plot 1 — Jitter
# ─────────────────────────────────────────────
ax1 = fig.add_subplot(gs[0])

ax1.plot(t_jitter, jitter_ms, color="steelblue", linewidth=1.2, label="Jitter (ms)")
ax1.axhline(0, color="black", linewidth=0.8, linestyle="--", label="Ideal (0 ms)")
ax1.axhline(
    np.mean(jitter_ms),
    color="tomato",
    linewidth=1.0,
    linestyle="--",
    label=f"Mean: {np.mean(jitter_ms):.3f} ms",
)

ax1.fill_between(
    t_jitter,
    jitter_ms,
    0,
    where=(jitter_ms > 0),
    alpha=0.15,
    color="tomato",
    label="Late",
)
ax1.fill_between(
    t_jitter,
    jitter_ms,
    0,
    where=(jitter_ms < 0),
    alpha=0.15,
    color="green",
    label="Early",
)

ax1.set_title("Diagram 1 — Jitter of Periodic Monitor Thread", fontweight="bold")
ax1.set_xlabel("Time (s)")
ax1.set_ylabel("Jitter (ms)")
ax1.legend(fontsize=8, loc="upper right")
ax1.grid(True, alpha=0.3)

stats = (
    f"min={np.min(jitter_ms):.2f}  "
    f"max={np.max(jitter_ms):.2f}  "
    f"σ={np.std(jitter_ms):.3f} ms"
)
ax1.set_title(
    f"Diagram 1 — Jitter of Periodic Monitor Thread\n{stats}", fontweight="bold"
)

# ─────────────────────────────────────────────
# Plot 2 — Load (Hz) + Buffer occupancy (dual axis)
# ─────────────────────────────────────────────
ax2 = fig.add_subplot(gs[1])
ax2b = ax2.twinx()

ax2.bar(t, total_hz, color="steelblue", alpha=0.6, width=0.8, label="Messages/sec (Hz)")
ax2b.plot(
    t,
    buf_pct,
    color="darkorange",
    linewidth=1.5,
    linestyle="-",
    marker=".",
    markersize=3,
    label="Buffer occupancy (%)",
)

ax2.set_title("Diagram 2 — Network Load & Circular Buffer Occupancy", fontweight="bold")
ax2.set_xlabel("Time (s)")
ax2.set_ylabel("Messages / sec (Hz)", color="steelblue")
ax2b.set_ylabel("Buffer occupancy (%)", color="darkorange")
ax2.tick_params(axis="y", labelcolor="steelblue")
ax2b.tick_params(axis="y", labelcolor="darkorange")
ax2b.set_ylim(0, 100)

lines1, labels1 = ax2.get_legend_handles_labels()
lines2, labels2 = ax2b.get_legend_handles_labels()
ax2.legend(lines1 + lines2, labels1 + labels2, fontsize=8, loc="upper right")
ax2.grid(True, alpha=0.3)

# ─────────────────────────────────────────────
# Plot 3 — CPU vs Message rate
# ─────────────────────────────────────────────
ax3 = fig.add_subplot(gs[2])
ax3b = ax3.twinx()

ax3.plot(
    t, total_hz, color="steelblue", linewidth=1.2, alpha=0.7, label="Messages/sec (Hz)"
)
ax3b.plot(t, cpu_pct, color="crimson", linewidth=1.2, alpha=0.9, label="CPU usage (%)")

ax3.set_title("Diagram 3 — CPU Usage vs Incoming Message Rate", fontweight="bold")
ax3.set_xlabel("Time (s)")
ax3.set_ylabel("Messages / sec (Hz)", color="steelblue")
ax3b.set_ylabel("CPU usage (%)", color="crimson")
ax3.tick_params(axis="y", labelcolor="steelblue")
ax3b.tick_params(axis="y", labelcolor="crimson")

lines1, labels1 = ax3.get_legend_handles_labels()
lines2, labels2 = ax3b.get_legend_handles_labels()
ax3.legend(lines1 + lines2, labels1 + labels2, fontsize=8, loc="upper right")
ax3.grid(True, alpha=0.3)

# Correlation annotation
corr = np.corrcoef(total_hz, cpu_pct)[0, 1]
ax3.annotate(
    f"Pearson r = {corr:.3f}",
    xy=(0.02, 0.90),
    xycoords="axes fraction",
    fontsize=9,
    color="black",
    bbox=dict(boxstyle="round,pad=0.3", facecolor="lightyellow", alpha=0.8),
)

# ─────────────────────────────────────────────
# Save
# ─────────────────────────────────────────────
plt.savefig("telemetry_plots.png", dpi=150, bbox_inches="tight")
print("Saved: telemetry_plots.png")
plt.show()
