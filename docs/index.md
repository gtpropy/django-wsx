# wsx documentation

wsx is a Python framework for building APIs that speak **only WebSocket**. You declare resources, functions
and permissions; wsx gives you typed methods, live data, authentication, file streaming and generated clients
over a single connection.

> Status: 0.2 alpha (`0.2.0.dev0`). APIs may still change.

## Why one WebSocket instead of HTTP plus WebSocket

A typical real-time application has two APIs: a REST API for reads and writes, and a WebSocket layer that
pushes changes. That means two places to authenticate, two places to check permissions, and hand-written code
that keeps them consistent. wsx has one of each:

- **One connection** carries requests, replies, events and binary data.
- **One permission model** applies to reads, writes, events and live queries.
- **One schema** produces AsyncAPI documents and Python and TypeScript clients.

It fits applications where clients stay connected and data changes under them: chat, collaboration tools,
dashboards, internal consoles, games, and service-to-service links. If your consumers are mainly third parties
making occasional requests, or you rely on HTTP caching and CDNs, a plain HTTP API is the better choice.

## What you get

| Feature | What it does | Page |
|---|---|---|
| Resources | A model becomes `list/get/create/update/delete/watch/query` methods | [Resources](resources.md) |
| Functions and views | Your own methods, as functions or DRF-style classes | [Functions and views](functions-and-views.md) |
| Serializers | Strict validation of input, controlled output | [Serializers and validation](serializers-validation.md) |
| Permissions | Composable rules and row-level scoping | [Permissions and authentication](permissions-auth.md) |
| Live data | Events, live queries, channels, resume | [Live data](live-data.md) |
| Binary | Uploads and downloads with flow control | [Binary streams](binary.md) |
| Clients | Python and TypeScript, generated or dynamic | [Clients](clients.md) |
| Gateway | A Rust front end that terminates sockets | [CLI and gateway](cli-and-gateway-config.md) |

## How it runs

Your application is ordinary async Python. It can run in two ways:

- **Reference server** (`--reference`): pure Python on uvicorn. Simple, good for development.
- **Gateway**: the Rust process `wsx-gateway` owns the client sockets (TLS, compression, limits, fan-out) and
  talks to Python workers over shared memory or a Unix socket.

Your code is the same in both. See [Architecture](architecture.md).

## Where to start

1. [Installation](installation.md)
2. [Quickstart](quickstart.md)
3. [Concepts](concepts.md)

Coming from an earlier version? See [Migrating from 0.1](migration-from-0.1.md).
