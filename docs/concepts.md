# Concepts

## Connection

A client opens one WebSocket and keeps it. The server greets it with `sys.hello`, the client authenticates
with `sys.auth`, and from then on both sides exchange messages in any order. The user is established once per
connection, not once per request.

## Messages

| Message | Shape | Meaning |
|---|---|---|
| Call | `{"id", "method", "params"}` | Expects exactly one reply with the same `id` |
| Notification | `{"method", "params"}` | No `id`, no reply |
| Result | `{"id", "result"}` | Success |
| Error | `{"id", "error"}` | Failure, see [Errors](errors.md) |
| Event | `{"event", "data", ...}` | Pushed by the server |
| Cancel | `{"cancel": id}` | Stop a call in progress |

Because replies are matched by `id`, a slow call does not hold back a fast one. Messages can be batched (up to
100) and encoded as JSON or MessagePack. The full format is in [Protocol](protocol.md).

## Methods

Everything a client can do is a **method** with a dotted name such as `rooms.create`. A method comes from a
function (`@app.on`), from a [resource](resources.md), or from a view class. Names beginning with `sys.` are
reserved for the protocol.

## Injection

You do not parse requests. You declare parameters and wsx fills them: scalars from `params` (strictly typed),
the user, the request, model instances looked up by primary key, payload objects, uploads and dependencies.

## Resources and scope

A resource describes how a model is exposed: which fields are visible, which are writable, how it can be
filtered, and who may do what. Its `scope` decides **which rows exist** for a user. A row outside the scope is
reported as *not found* everywhere: in lists, lookups, events and live queries.

## Permissions

Permissions answer "may this user do this?". Scope answers "which rows can this user see?". Use both: scope for
visibility, permissions for actions.

## Events, topics and live queries

The server publishes **events** on **topics**. A connection receives the topics it subscribed to. A **live
query** is a list whose changes keep arriving: you get a snapshot, then what was added, updated or removed.
See [Live data](live-data.md).

## Processes

With the gateway, one Rust process holds the sockets and several Python workers run your code. State kept in a
worker's memory (rate limit counters, idempotency keys) is therefore **per worker**. Use the database for
anything that must be shared. See [Architecture](architecture.md).

## Secure defaults

- Resource methods require an authenticated user unless you say otherwise.
- Tokens are sent in a message, never in the URL, so they do not end up in access logs.
- Unexpected exceptions reach the client as a generic `server_error`.
- Frame sizes, queues, connection counts and rates are bounded.

Details are in [Security](security.md).
