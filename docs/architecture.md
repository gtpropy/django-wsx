# Architecture

```
 clients ─ws─▶ ┌──────────────────────────┐  Unix socket (handshake, liveness)
 (behind your  │  wsx-gateway  (Rust)     │◀───────────────────────────────┐
  TLS proxy)   │  sockets, framing,       │  shared-memory rings (records) │
               │  limits, auth timeout,   │◀──────────────┐                │
               │  topic registry, seq,    │               │                │
               │  replay, fan-out         │               │                │
               └──────────────────────────┘        ┌──────┴──────┐  ┌──────┴──────┐
                    ▲  wsx.publish() from          │ worker 1    │  │ worker N    │
                    │  Django views / Celery       │ Python app  │  │ Python app  │
                    └──────────────────────────────│ asyncio     │  │ asyncio     │
                                                   │ DB lanes ───┼──┼─▶ database  │
                                                   └─────────────┘  └─────────────┘
```

## Who does what

| Concern | Owner |
|---|---|
| TCP/WebSocket framing, Origin check, size and rate limits, auth timeout, ping/pong, idle and slow-consumer handling | gateway |
| Topic subscriptions, event sequence numbers, replay log (`sys.resume`), fan-out, presence counts | gateway |
| Handlers, `Resource`/`APIView`, serializers, permissions, scopes, DB access, idempotency, per-route rates | worker |
| TLS | the gateway (rustls, optional) or your reverse proxy |

A connection is **pinned to one worker** for its lifetime, so per-connection state in handlers works. If the
worker dies, the gateway closes its connections with `1012` and clients reconnect to another.

## Why this shape

* The GIL limits one Python process to one core of Python code. Workers are separate processes, so handlers
  scale with cores; the gateway is the one place that must see every connection, and it is Rust, so it does not
  share the GIL and does not copy a broadcast per subscriber (one encoded `Bytes`, N reference-counted sends).
* Fan-out is independent of the number of workers: a handler publishes **one** record; the gateway delivers it.
* Python never touches a raw socket, so a parser bug in the network path cannot be a Python-level vulnerability.

## Transports between gateway and worker

The record format is the same on both (docs/protocol.md, section 2).

* **Unix socket** — portable, simple, one syscall pair per batch.
* **Shared-memory rings** (`transport="ring"`, default under `wsx run`) — two SPSC rings per worker
  (`crates/wsx-ring`): a release-store publishes a whole batch, and a doorbell pipe is rung only if the consumer
  is parked. Measured on this project's micro-benchmark: ~0.2 µs round trip while hot versus ~5 µs for a socket,
  and 10–15x the unbatched message rate. When a consumer must park, the cost is the scheduler wake-up and is about
  the same as a socket. The end-to-end effect is workload dependent: see `docs/benchmarks.md`.

## Concurrency model

* **Gateway**: tokio multi-thread runtime; HTTP upgrade by `hyper`, WebSocket framing (incl. optional permessage-deflate) by `yawc`; one task per connection; sharded locks; no lock is held across an await.
* **Worker**: one asyncio loop (uvloop if installed, eager task factory on 3.12+). Calls on the same method prefix
  run in order per connection; different prefixes run concurrently.
* **Database (Django)**: blocking ORM calls run on `DB_LANES` single-thread executors. One lane is one thread is one
  connection. A transaction pins a lane for its whole life; events are published only after commit.
* **Threaded workers** (`wsx run --workers 2 --threads 4`): each worker process hosts T workers as threads, each with
  its own event loop, app instance and gateway link (so no shared mutable state). On free-threaded Python (3.13t/3.14t)
  they run Python in parallel and share memory: measured 3.0x on a CPU-bound handler with 4 threads in one process.
  On a normal build they take turns on the GIL (the worker warns) -- use processes there. Threads need an app
  *factory* (`module:create_app`, or Django's `wsx.contrib.django:build`) so every thread builds its own app; a
  module-level app object is refused with an explanation. DB connections multiply: processes x threads x `DB_LANES`.
  `wsx._core` is built `gil_used = false`. SQLAlchemy's asyncio layer (greenlet) currently segfaults on free-threaded
  CPython, so use the Django or memory backend there.

## Several gateways (multi-host)

```
 node 0 gateway ◀──────── events (sequenced by the topic's home node) ────────▶ node 1 gateway
      │ workers + clients                                                           │ workers + clients
```

`wsx-gateway --node 0 --cluster hostA:7000,hostB:7000,hostC:7000 --cluster-token ...` (one process per host, same
list everywhere) forms a full mesh and the gateways behave as one:

* Each topic has a **home node** (FNV-1a hash of the topic name modulo the node count). The home assigns every
  sequence number, so ordering and `seq` are consistent cluster-wide. A publish on another node is forwarded to the
  home; the home delivers locally and broadcasts the finished frame.
* Every node delivers to its own subscribers and records the frame, so `sys.resume` works on whichever node a client
  reconnects to. Live-query listeners on every node are notified too.
* A peer can only broadcast events for topics it is the home of; peers authenticate with a shared token, and links can
  be encrypted and verified with `--cluster-cert/--cluster-key/--cluster-ca`.
* If a topic's home node is unreachable, `--cluster-degrade local` (default) still delivers to local subscribers but
  as unsequenced `seq: 0` events that are not recorded; `drop` discards them. Peers re-dial with backoff and the
  mesh heals when the node returns. Clients on a node that missed events see a gap on `sys.resume` and refetch.

Limits: events are sent to every peer (fine for small clusters, not for hundreds of nodes); presence counts
(`online`) are per node; the node list is static, so adding a node means restarting the gateways with the new list.

## Failure behavior

| Failure | Result |
|---|---|
| worker process dies | its clients get close `1012`; `wsx run` restarts it (crash-loops stop the supervisor) |
| gateway dies | `wsx run` shuts everything down and exits non-zero |
| client stops reading | its outbound queue fills; it is closed with `1008`; nobody else is affected |
| worker corrupts its ring or sends malformed records | the link is dropped, its clients get `1012`, the gateway keeps running |
| database slow | calls queue for a lane (bounded by lane count); the event loop stays responsive |
