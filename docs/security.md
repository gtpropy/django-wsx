# Security

## Trust boundaries

```
 internet ──▶ [TLS proxy] ──▶ gateway (Rust) ──▶ worker (Python) ──▶ database
   hostile          trusted         parses untrusted     treats gateway   trusts nothing
                    transport       bytes; enforces      bytes as         it did not validate
                                    limits               untrusted too
```

* **Clients are hostile.** Everything from a socket is bounded and validated before use.
* **Workers are not trusted by the gateway, and the gateway is not trusted by workers.** Each side validates
  lengths, kinds and JSON read from the link. A worker can only act on connections pinned to it.
* **TLS** can be terminated by the gateway itself (`wss://`) or by your proxy (nginx, Caddy, Envoy). Without
  `--tls-cert` the gateway speaks plain `ws://`: keep it on a private interface.

## What was wrong in 0.1, and the test that now guards it

| # | 0.1 defect | Fix | Regression test |
|---|---|---|---|
| 1 | One malformed frame raised outside the `try` and ended the consumer | Parse errors are replies; the connection survives | `test_1_one_malformed_frame_does_not_kill_the_consumer`, `test_random_frames_never_break_a_connection` |
| 2 | Every anonymous user shared one throttle bucket (`"anon"`) | Buckets keyed by user, else connection | `test_2_anonymous_clients_have_separate_throttle_buckets` |
| 3 | Throttle store grew without bound; per-process class-level dict | LRU-bounded buckets; per-connection buckets live in the connection | `test_3_throttle_state_is_bounded`, `test_rate_limiter_never_grants_more_than_the_bucket_allows` |
| 4 | Token accepted from the URL (leaks into logs) | Tokens only via `sys.auth` | `test_4_tokens_in_the_url_are_ignored`, `test_4b_...rust_gateway` |
| 5 | No Origin check (cross-site WebSocket hijacking) | Origin allowlist in both gateways; cookie auth refuses to start without one | `test_5_...`, `test_origin_allowlist_rejects_foreign_sites`, `test_cookie_clients_from_other_origins_are_refused` |
| 6 | No frame size, rate or backpressure limits | Max frame, per-connection call rate, bounded queues, slow consumers dropped (1008) | `test_6_...`, `test_oversized_frame_closes_with_1009`, `test_gateway_rate_limits_without_waking_the_worker` |
| 7 | `except Exception` swallowed errors silently | Logged with a trace id; clients get `server_error` only | `test_7_unexpected_errors_are_logged_with_a_trace_id` |
| 8 | Validation ran before throttling | Rate limit first | `test_8_rate_limit_applies_before_validation_work` |
| 9 | `dict(headers)` dropped repeated headers | Header list preserved | `test_9_duplicate_headers_reach_the_worker` |
| 10 | Deadlines used `time.time()` | Monotonic clocks everywhere except JWT claims | `test_10_deadlines_use_monotonic_clocks` |
| 11 | Settings fields referenced that no longer existed (AttributeError at runtime) | Single typed config | import and E2E suites |

## Hardening added in v2

* **Handshake**: upgrade must finish within `--handshake-timeout`; the HTTP request is capped at 16 KiB
  (slowloris, endless headers). Tests: `test_client_that_never_finishes_the_upgrade_is_dropped`,
  `test_endless_header_block_is_cut_off_after_a_few_kib`.
* **Admission**: `--max-conns`, `--max-conns-per-ip`. Test: `test_connection_limits_total_and_per_ip`.
* **Auth**: tokens never in URLs; JWT algorithms pinned, `alg=none` rejected, constant-time signature check,
  `exp`/`nbf`/`aud`/`iss`; limited `sys.auth` attempts; auth timeout; binary frames refused before auth.
* **Pagination cursors** are HMAC-signed and opaque; tampering is rejected. Query parameters (filters, search,
  ordering) are allowlisted per resource, so `owner__password__startswith` style probing is impossible.
* **Mass assignment**: only fields listed in `write` are accepted; unknown fields are an error.
* **Row-level scope** is applied to every query a `Resource` builds, including subscriptions and parent lookups.
* **Link integrity**: shared-secret handshake (constant time); Unix socket mode 0600; ring regions are sealed
  against resizing (Linux) and size-checked; every record header is copied once and validated; JSON a worker asks
  the gateway to broadcast is validated first.
* **Django**: no lazy ORM access on the event loop (a `SynchronousOnlyOperation` would be a bug, and the
  resource layer compares foreign-key ids instead of loading rows); transactions publish events only after commit.

## Verification

| Tool | Scope | Result |
|---|---|---|
| `cargo miri test` | `wsx-core` (pure logic) | clean (17 tests) |
| ThreadSanitizer | `wsx-ring` incl. 300k-message concurrent stress | no data races |
| libFuzzer (+ASan) | record decoder, client-frame peek, payload decoders, event-frame construction, ring consumer (hostile producer), ring producer (hostile consumer) | millions of executions, no findings |
| Hypothesis | protocol parse, JWT verify, cursors, link decoder, rate limiter, serializers, permission algebra, random frames vs. a live connection | passing |
| Hostile-peer tests | worker injecting invalid JSON, acting on foreign connections, malformed link records, a worker scribbling on its ring | gateway drops the link, clients get 1012 |

Reproduce: `cargo +nightly miri test -p wsx-core`;
`RUSTFLAGS="-Zsanitizer=thread" cargo +nightly test -Zbuild-std --target <triple> -p wsx-ring --lib`;
`cargo +nightly fuzz run <target>` (targets in `fuzz/fuzz_targets`).

## Known limitations (read before production)

* **TLS is optional in the gateway** (`--tls-cert/--tls-key`, rustls, TLS 1.2+, `--tls-min-13` for 1.3 only, SIGHUP reloads the certificate
  and keeps the old one if the new files are bad). It does not do client certificates, OCSP stapling or SNI-based
  multi-certificate selection; use a proxy for those.
* **Linux ring sealing is untested here.** The memfd sealing / size checks are implemented but were developed on
  macOS, where sealing does not exist. Run the cross-process and hostile-ring tests on Linux CI before relying on it.
  On macOS a hostile worker that truncates its shared region could crash the gateway with SIGBUS.
* **Rate limits and idempotency keys are per worker process.** The gateway enforces the per-connection call rate
  globally; per-route `rate=` and `key` deduplication live in each worker. Use sticky routing or an external store
  if you need cluster-wide limits.
* **Workers share a host with their gateway** (Unix socket plus shared memory). Several gateways can form a cluster
  (docs/architecture.md); their peer links are authenticated by a shared token and **plaintext unless you pass
  `--cluster-cert/--cluster-key/--cluster-ca`**, so run an unencrypted mesh only on a private network.
* **Signal-forwarded live events** omit `@computed` fields and `online`.
* **Binary streams.** Frames are bounded by `max_frame` and refused before authentication (4400) or when malformed
  (1003). Uploads are capped per call (`Upload(max=...)`, default 16 MiB), must follow the flow-control window
  (2x overrun fails the call), and time out when the sender goes quiet (`Upload(idle=...)`, 30 s). Frames for
  unknown calls are dropped without allocation. Binary frames are *not* charged to the per-connection call-rate
  limit (a transfer is many frames), so a client can use its full bandwidth up to the gateway; bound that with
  `--max-conns-per-ip` and your network. Enabling `--compress` also deflates binary frames, which wastes CPU on
  already-compressed data. A handler that saves uploads must choose its own file names: never use a
  client-supplied name as a path.
* **Cookie authentication** is only as safe as your Origin allowlist. Keep it exact.
* The pure-Python reference gateway is for development and tests, not for load.
* **`permessage-deflate` is opt-in (`--compress`).** Compressing attacker-influenced text next to secrets leaks
  through size (CRIME/BREACH style). The defaults limit that: every message is compressed independently (no
  context takeover), so a message cannot be probed against earlier traffic. Still avoid echoing secrets next to
  user-controlled text on a compressed connection. `--max-frame` is enforced on the inflated payload, so
  decompression bombs close the connection with 1009 (regression-tested). The WebSocket layer is `hyper` + `yawc`
  (MPL-2.0, compatible with linking from Apache-2.0).
* Free-threaded Python (3.14t): `wsx._core` declares `gil_used = false`; the suite passes there (345 passed; the 45
  SQLAlchemy-backed tests are skipped because greenlet segfaults on that interpreter). Threaded workers each own
  their app, so application state is not shared; module-level singletons (codecs, current backend, DB executor) are
  per-thread. User code that shares objects between handlers must still be thread-safe under real parallelism.
