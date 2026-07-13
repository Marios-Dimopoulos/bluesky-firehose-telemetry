# Real-Time Telemetry System — Bluesky Firehose (Raspberry Pi Zero 2W)

A multi-threaded C application that connects to the [Bluesky Jetstream](https://docs.bsky.app/) firehose over a secure WebSocket, ingests a continuous stream of JSON events in real time, and logs system-level telemetry (message throughput, CPU usage, buffer occupancy, and scheduling jitter) to disk for later analysis.

The project was developed as part of a university course on Real-Time and Embedded Systems, and was deployed on a **Raspberry Pi Zero 2W** running **Raspberry Pi OS Lite (64-bit)**. It was run continuously for 24 hours as a stress test, and the collected metrics were analyzed to evaluate the system's stability, timing precision, and resource usage under sustained real-time load.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Features](#features)
- [Requirements](#requirements)
- [Building](#building)
- [Usage](#usage)
- [Data Format](#data-format)
- [Results — 24-Hour Experiment](#results--24-hour-experiment)
- [Project Structure](#project-structure)
- [Known Limitations / Future Improvements](#known-limitations--future-improvements)

## Architecture

The application follows a classic **producer–consumer** design, extended with a third thread dedicated to periodic system monitoring. Three POSIX threads run concurrently for the entire lifetime of the program:

```
┌───────────────────┐      JSON strings      ┌──────────────────┐
│  producer_thread  │ ─────────────────────► │  Circular Queue  │
│  (WebSocket I/O)  │                        │   (100 slots)    │
└───────────────────┘                        └────────┬─────────┘
                                                      │
                                                      ▼
                                             ┌──────────────────┐
                                             │  consumer_thread │
                                             │  (JSON parsing)  │
                                             └────────┬─────────┘
                                                      │
                                               atomic counters
                                                      │
                                                      ▼
                                             ┌──────────────────┐
                                             │  monitor_thread  │
                                             │ (1 Hz sampling,  │
                                             │  CSV logging)    │
                                             └──────────────────┘
```

- **`producer_thread`** establishes and maintains a secure WebSocket (`wss://`) connection to the Bluesky Jetstream endpoint via [libwebsockets](https://libwebsockets.org/). Incoming JSON messages are pushed onto a shared, bounded circular buffer. Connection loss is handled with automatic, rate-limited reconnection.
- **`consumer_thread`** pops messages from the queue, parses them as JSON using [cJSON](https://github.com/DaveGamble/cJSON), and increments per-event-type counters (`commit`, `identity`, `account`, `info`).
- **`monitor_thread`** wakes up every second (using `clock_nanosleep` with `TIMER_ABSTIME` for drift-free timing), samples the event counters, queue occupancy, and CPU usage, and appends a row to a CSV log file.

Access to shared state (the queue and the event counters) is protected by mutexes and condition variables, following standard POSIX threading practices to prevent race conditions and busy-waiting.

The program also implements a **graceful shutdown** mechanism: `SIGINT`/`SIGTERM` set an atomic flag that all three threads check, allowing them to exit their loops cleanly, release resources (mutexes, condition variables, the libwebsockets context), and print a final summary before the process terminates.

## Features

- Real-time ingestion of a live, public WebSocket data stream (Bluesky Jetstream)
- Thread-safe producer–consumer pipeline using POSIX mutexes and condition variables
- Bounded circular buffer with backpressure (producer blocks when full, consumer blocks when empty)
- Drift-free periodic sampling via `clock_nanosleep(TIMER_ABSTIME, ...)`
- Direct CPU usage measurement from `/proc/stat` (no external tooling)
- Automatic WebSocket reconnection on network failure
- Graceful shutdown on `SIGINT`/`SIGTERM`, with clean resource teardown
- CSV telemetry logging for offline analysis
- Python-based visualization script (`plot_metrics.py`) producing jitter, throughput, buffer occupancy, and CPU correlation plots

## Requirements

### Hardware

- Raspberry Pi Zero 2W 
- Network connectivity (Wi-Fi or Ethernet)

### Software Dependencies

- A C cross-compiler such as `aarch64-linux-gnu-gcc`
- [libwebsockets](https://libwebsockets.org/) (built with SSL support)
- OpenSSL (`libssl`, `libcrypto`)
- POSIX threads (`pthread`, part of glibc on Linux)
- Python 3 with `numpy` and `matplotlib`, for `plot_metrics.py`

`cJSON.c` / `cJSON.h` are vendored directly in this repository, so no separate cJSON installation is required.

## Building 

If compiling directly on the target device is impractical (e.g. due to limited CPU resources), the project can be cross-compiled from a more powerful x86-64 machine using an ARM64 toolchain (e.g. `gcc-aarch64-linux-gnu` on Ubuntu/WSL) together with a sysroot containing the target's headers and shared libraries. The resulting binary, along with any missing shared libraries (notably `libwebsockets.so`), must then be copied to the target device before execution. 

By default, the Makefile expects the sysroot at `$HOME/sysroot`. If yours is located elsewhere, override it at build time:

```bash
make SYSROOT=/path/to/your/sysroot
```

## Usage

Run the compiled binary from the directory where it should write its log file:

```bash
./telemetry
```

The program prints live status updates to standard output, e.g.:

```
[SYSTEM] Telemetry system initializing. Starting threads...
[NETWORK] Connection to Bluesky Firehose established successfully.
TS: 1783579647 | CPU: 00.75% | C: 38, I: 0, A: 0, Err: 0 | Buf: 0.00%
```

Stop the program with `Ctrl+C` (or `kill <pid>`) to trigger a graceful shutdown. A final text is printed before the process exits, and all threads and resources are cleanly released.

## Data Format

Telemetry samples are appended once per second to `metrics_log.txt`, in CSV format, with the following columns (no header row):

| Column | Description |
|---|---|
| `timestamp_sec` | Unix timestamp (seconds) at sample time |
| `timestamp_nsec` | Nanosecond component of the timestamp |
| `commit_count` | Number of `commit` events observed in the last second |
| `identity_count` | Number of `identity` events observed in the last second |
| `account_count` | Number of `account` events observed in the last second |
| `info_count` | Number of other/info events observed in the last second |
| `buffer_occupancy_pct` | Circular buffer occupancy at sample time, as a percentage |
| `cpu_usage_pct` | Instantaneous CPU usage, as a percentage |

Samples are skipped (not written) for any second in which the WebSocket connection was down **and** all event counters were zero, to avoid polluting the dataset with meaningless empty rows.

## Results — 24-Hour Experiment

The system was run continuously for 24 hours (86,400 seconds). The resulting `metrics_log.txt` (86,382 rows) was analyzed with `plot_metrics.py`, producing the following:

![Telemetry plots](telemetry_plots.png)

**Summary of findings:**

- **Jitter**: The `monitor_thread`'s actual wake-up jitter is on the order of a few hundred microseconds — negligible, confirming the effectiveness of absolute-time (`TIMER_ABSTIME`) periodic sleeping. Two large apparent "jitter spikes" in the raw plot are not scheduling jitter at all, but gaps in the log caused by brief network disconnections (during which no rows are written).
- **Network load & buffer occupancy**: Average message throughput was on the order of 20–40 messages/second, with occasional bursts exceeding 600 messages/second. Circular buffer occupancy remained close to 0% throughout, including during bursts, indicating that the 100-slot buffer is significantly oversized for this workload.
- **CPU usage vs. message rate**: A weak-to-moderate positive correlation was observed (Pearson r ≈ 0.38) between incoming message rate and CPU usage, consistent with the added JSON-parsing workload during high-throughput periods. Additional, uncorrelated CPU spikes were also observed, likely attributable to background OS processes on the general-purpose Raspberry Pi OS Lite.

The system ran for the full 24-hour duration without crashing, with no observable growth in memory usage (RSS remained stable at ~10MB throughout), confirming the absence of memory leaks under sustained operation.

## Project Structure

```
.
├── main.c              # Application entry point and all three thread routines
├── cJSON.c             # Vendored cJSON library (implementation)
├── cJSON.h             # Vendored cJSON library (header)
├── Makefile            # Build configuration
├── plot_metrics.py      # Generates analysis plots from metrics_log.txt
├── metrics_log.txt      # Raw telemetry data from the 24-hour experiment
├── telemetry_plots.png  # Generated plots (jitter, throughput, CPU correlation)
└── README.md
```

## Known Limitations / Future Improvements

- **Circular buffer sizing**: The buffer is statically sized at 100 slots; the experiment shows this is significantly larger than necessary (occupancy never rose meaningfully above 0%). A smaller size (~10–15 slots) would reduce the memory footprint without affecting throughput.
- **Minor shutdown-path memory leak**: If the program is terminated while the queue still holds unprocessed messages, those messages are not freed before `queueDelete()` releases the queue's own resources. This is a bounded, one-time leak (at most a few dozen bytes) that occurs only at shutdown, and has no effect during normal operation, but would need to be addressed for a fully leak-free teardown (e.g. by draining the queue in `queueDelete()`, or having `consumer_thread` fully drain the queue before exiting).
- **IPv6 connectivity**: On networks without functional IPv6 routing, the underlying DNS resolution may briefly attempt an unreachable IPv6 address before falling back to IPv4, adding minor connection latency. Disabling IPv6 at the OS level, or restricting `libwebsockets`/DNS resolution to IPv4 only, would eliminate this.
- **Error handling granularity**: The `ws_callback` function's `default` case in the `switch` statement silently ignores all callback reasons not explicitly handled. Adding debug-level logging there would improve visibility into unexpected library events during troubleshooting.
