# CLI and gateway configuration

## Commands

| Command | Purpose |
|---|---|
| `python -m wsx run mod:app` | Run the server |
| `python -m wsx inspect mod:app` | Show routes |
| `python -m wsx schema mod:app --format asyncapi\|wsx -o file` | Export the schema |
| `python -m wsx client py\|ts mod:app -o file` | Generate a client |
| `python -m wsx playground --url ws://... --port 8765` | Browser console |

## `run` flags

| Flag | Meaning |
|---|---|
| `--host`, `--port` | Listen address, default `127.0.0.1:8000` |
| `--workers` | Python worker processes (0 = one per CPU) |
| `--threads` | Threads per worker |
| `--transport ring\|uds` | Shared memory or Unix socket between gateway and workers |
| `--reference` | Pure Python server, no gateway |
| `--gateway`, `--gateway-arg`, `--socket` | Gateway binary, extra arguments, worker socket |
| `--tls-cert`, `--tls-key`, `--tls-min-13` | TLS |
| `--compress`, `--compress-level`, `--compress-context-takeover` | Compression |
| `--node`, `--cluster`, `--cluster-token` | Clustering (token also via `WSX_CLUSTER_TOKEN`) |
| `--cluster-cert`, `--cluster-key`, `--cluster-ca`, `--cluster-name` | Cluster TLS |

## Gateway flags

| Flag | Default / meaning |
|---|---|
| `--listen`, `--path` | Address and URL path |
| `--worker-socket`, `--link-token` | Link to the workers |
| `--origins`, `--require-origin` | Origin allow-list |
| `--max-frame` | Largest message |
| `--auth-timeout` | 20 s |
| `--conn-rate` | 100/sec per connection |
| `--queue` | 1024 outgoing messages |
| `--replay` | 256 events kept for resume |
| `--write-timeout`, `--idle-timeout`, `--handshake-timeout` | 10 s, 90 s, 10 s |
| `--max-conns` | 100000 |
| `--max-conns-per-ip` | 0 (unlimited) |
| `--tls-*`, `--compress*` | TLS and compression |
| `--cluster-listen`, `--cluster-degrade local\|drop` | Cluster listener and behaviour when the cluster is unavailable |

## Application settings

| `WSX(...)` argument | Default | Meaning |
|---|---|---|
| `db` | `None` | Database backend |
| `auth` | `[]` | Authenticators |
| `origins`, `require_origin` | `None`, `False` | Origin checks |
| `max_frame` | 65536 | Largest message in bytes |
| `secret` | `None` | Signs cursors; set it to keep them valid across restarts |
| `inflight` | 64 | Concurrent calls per connection |
| `auth_timeout`, `max_auth_attempts` | 20, 3 | Handshake limits |
| `pubsub` | `None` | Event distribution backend |
| `conn_rate` | `Rate("100/sec", key="conn")` | Per-connection rate |
| `queue_size` | 1024 | Outgoing queue |
| `idempotency_ttl` | 300 | Seconds |
| `max_result` | 512 KiB | Largest result |
| `binary_window`, `binary_chunk`, `binary_stall` | 1 MiB, 64 KiB, 30 s | [Binary](binary.md) flow control |

Django projects set these through the `WSX` setting; see [Django](django.md).
