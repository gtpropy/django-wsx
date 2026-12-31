# Benchmarks

**Reproduce:** `cargo build --release -p wsx-gateway -p wsx-bench && python bench/run.py` (about 10 minutes).
Source: `bench/run.py`, `bench/apps/`, `crates/wsx-bench`.

## Read this first

* **One laptop.** Apple M2, 8 logical CPUs (4 performance + 4 efficiency), macOS, Python 3.14, uvloop. The load
  generator, the gateway and all workers share those 8 cores, so absolute numbers are *lower bounds* and scaling
  is sublinear. Linux/server numbers will differ. They are not in this document because they were not measured.
* **Median of 3 runs**, with the min-max range shown where it is wide. Several wsx rows vary by ±30% between
  runs on this machine; differences smaller than the range are not meaningful.
* **The same workload on every server** (`bench/apps`): `echo` (request/response), `join` + `announce` (pub/sub),
  `work` (a pure-Python loop of 20,000 iterations). The comparison server is **Django Channels 4 with the
  `InMemoryChannelLayer`** under uvicorn (one process); it is a plain consumer, not tuned. A Redis channel layer
  would allow several processes but adds a network hop per message.
* The first benchmark run during development showed the Rust configurations *slower* than the pure-Python
  gateway. That was real for that code (too many event-loop hops in the worker) plus a noisy machine; the hops were
  removed (direct send path, synchronous frame feed, eager tasks) and the harness now caps connect rate and
  repeats runs. The numbers below are from after those changes.

## Request/response (`echo`, 64-byte payload)

| Server | 64 conns, depth 1 | p50 | p99 | 256 conns, depth 4 | p50 | p99 |
|---|---|---|---|---|---|---|
| Django Channels, 1 process | 17,781 /s | 4.9 ms | 8.1 ms | 22,566 /s | 79 ms | 113 ms |
| wsx, Python reference gateway, 1 process | 48,837 /s | 1.8 ms | 2.6 ms | 55,508 /s | 26 ms | 140 ms |
| wsx, Rust gateway + 1 worker, Unix socket | 65,493 /s | 1.3 ms | 2.9 ms | 73,941 /s | 25 ms | 44 ms |
| wsx, Rust gateway + 1 worker, **ring** | 70,254 /s | 1.2 ms | 2.8 ms | 109,263 /s | 17 ms | 31 ms |
| wsx, Rust gateway + 4 workers, ring | 65,460 /s | 1.2 ms | 5.1 ms | 131,466 /s | 12 ms | 51 ms |

* wsx on a single Python process is already ~2.7x Channels here; the Rust gateway adds another ~1.3-2x.
* **Ring vs Unix socket**: no significant difference at 64 connections (ranges overlap: 47-94k vs 53-79k);
  at 256 connections with pipelining the ring is ~48% faster (ranges 69-77k vs 93-112k).
* Four workers do not help a trivial handler at low concurrency (the single worker is not the bottleneck; the
  shared cores are). See the CPU-bound table for where workers matter.

## Fan-out (one topic, events delivered to every subscriber)

| Server | 200 subs x 500 events: delivered | p50 | p99 | 1000 subs x 200 events: delivered | p50 | p99 |
|---|---|---|---|---|---|---|
| Django Channels (InMemory layer) | **57.6%** | - | - | **5.4%** | - | - |
| wsx, Python reference gateway | 100% | 1.4 ms | 2.7 ms | 100% | **180 ms** | 352 ms |
| wsx, Rust gateway, 1 worker, Unix socket | 100% | 0.9 ms | 2.5 ms | 100% | 5.0 ms | 15.7 ms |
| wsx, Rust gateway, 1 worker, ring | 100% | 0.9 ms | 1.7 ms | 100% | 6.3 ms | 16.7 ms |
| wsx, Rust gateway, 4 workers, ring | 100% | 0.9 ms | 1.7 ms | 100% | 11 ms | 80 ms |

* Channels' in-memory layer **drops messages** when a per-channel buffer overflows (default capacity 100), which is
  why it delivered 57.6% and 5.4%; latency is not reported because the dropped tail is missing.
* At 1000 subscribers the Python gateway delivers everything but queues: 180 ms median versus ~5-6 ms for the
  Rust gateway (about 30x). That gap is the point of the Rust gateway: one encoded frame, shared by reference.
* Delivery rate is bounded by the load generator reading ~150k messages/s on the same machine, so these rows
  show latency and completeness, not the gateway's ceiling.

## CPU-bound handlers (`work`: 20,000-iteration Python loop; 64 conns, depth 2)

| Server | requests/s | p50 | p99 |
|---|---|---|---|
| Django Channels, 1 process | 1,198 | 141 ms | 260 ms |
| wsx, Python reference gateway, 1 process | 1,336 | 130 ms | 146 ms |
| wsx, Rust gateway + 1 worker | 1,091 (range 1,027-1,392) | 132 ms | 626 ms |
| wsx, Rust gateway + **4 workers** | **2,651** (range 2,425-3,068) | 61 ms | 148 ms |

Four worker processes give **2.2x** one worker on this machine (and halve the median latency). It is not 4x
because the load generator and gateway occupy cores too and half the cores are efficiency cores. This is the
GIL workaround working as designed; with more physical cores, expect closer to linear.

## Binary streams (`python bench/binary.py 512`)

One connection, Rust gateway + 1 Python worker over the ring, Python client on both ends, 512 MB moved as 48 KiB
blocks either as raw binary stream frames or as base64 strings in JSON calls (32 in flight). Median of 3 runs:

| Transfer | binary frames | base64 in JSON | speedup |
|---|---|---|---|
| upload (client -> handler) | ~1,020 MB/s | ~235 MB/s | 4.0x |
| download (handler -> client) | ~1,700 MB/s | ~650 MB/s | 2.6x |

The Python `websockets` client is the ceiling on both sides, so absolute numbers understate what the gateway can do;
the ratio is what base64 plus JSON parsing costs. Loopback only: real links are bandwidth-bound, where the 33%
base64 overhead is the main difference. Not measured: many concurrent transfers, TLS, disk-bound handlers.

## What this does *not* show

* Cross-host scaling (not implemented), Redis-backed Channels, database-bound workloads, TLS cost, memory per
  connection, or behavior at 100k+ connections.
* Linux. The ring's wake-up path (pipe + kqueue here, pipe + epoll there) is the platform-sensitive part.
