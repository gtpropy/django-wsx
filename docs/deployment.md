# Deployment

## A production command

```bash
python -m wsx run main:app --host 0.0.0.0 --port 8000 --workers 0 \
  --tls-cert cert.pem --tls-key key.pem
```

`--workers 0` starts one worker per CPU. Run the command under a process supervisor (systemd, a container
orchestrator) so it restarts on failure.

## TLS

Serve `wss://`. Either give the gateway a certificate, or terminate TLS at a reverse proxy. A proxy must
forward the WebSocket upgrade and allow long-lived connections; its idle timeout should be coordinated with the
gateway's `--idle-timeout`.

## Checklist

- Set a fixed `secret`, the same on every worker and node.
- Set `origins` if browsers connect.
- Use real authentication, not `StaticTokenAuth`.
- Bound `--max-conns` and `--max-conns-per-ip` for your capacity. Behind a proxy, all clients may share one IP.
- Raise the file descriptor limit (`ulimit -n`) above the number of connections.
- Set `WSX_CLUSTER_TOKEN` and cluster TLS if nodes communicate over an untrusted network.

## Scaling

- **One machine**: add workers.
- **Several machines**: cluster the gateways with `--node`, `--cluster` and `--cluster-token`.

Remember what is per worker: rate limits and idempotency keys. If you need them exact across workers, enforce
them in your database or a shared store.

Database connections scale with workers. With Django this is about `workers * DB_LANES`; keep it below your
database's limit.

## Restarts and clients

When a worker dies, affected connections close with 1012. Clients should reconnect with backoff, resume their
topics and restart live queries; the Python client does.

## Performance

Measured results are in [Benchmarks](benchmarks.md). Benchmark your own workload: database queries usually
dominate.

## Platform notes

Linux shared-memory sealing has not been tested yet. If `--transport ring` fails on your system, use
`--transport uds`.
