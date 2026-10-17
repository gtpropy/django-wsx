"""Generate typed clients and a method table from ``app.schema()``."""

from __future__ import annotations

import json
import keyword
import re
from typing import Any

_IDENT = re.compile(r"^[A-Za-z_$][A-Za-z0-9_$]*$")


# --------------------------------------------------------------------------- TypeScript
def _key(name: str) -> str:
    return name if _IDENT.match(name) else json.dumps(name)


def ts_type(s: dict[str, Any] | bool | None) -> str:
    """JSON Schema -> TypeScript type expression."""
    if not s or s is True:
        return "unknown"
    if "$ref" in s:
        return re.sub(r"[^A-Za-z0-9_]", "_", s["$ref"].split("/")[-1])
    if "const" in s:
        return json.dumps(s["const"])
    if "enum" in s:
        return " | ".join(json.dumps(v) for v in s["enum"]) or "never"
    for k in ("anyOf", "oneOf"):
        if k in s:
            parts = [ts_type(x) for x in s[k]]
            return " | ".join(dict.fromkeys(parts)) or "unknown"
    t = s.get("type")
    if isinstance(t, list):
        return " | ".join(dict.fromkeys(ts_type({**s, "type": x}) for x in t))
    if t == "string":
        return "string"
    if t in ("integer", "number"):
        return "number"
    if t == "boolean":
        return "boolean"
    if t == "null":
        return "null"
    if t == "array":
        inner = ts_type(s.get("items"))
        return f"({inner})[]" if "|" in inner else f"{inner}[]"
    if t == "object" or "properties" in s:
        props = s.get("properties", {})
        req = set(s.get("required", []))
        ap = s.get("additionalProperties")
        if not props:
            return f"Record<string, {ts_type(ap) if isinstance(ap, dict) else 'unknown'}>"
        body = "; ".join(f"{_key(k)}{'' if k in req else '?'}: {ts_type(v)}" for k, v in props.items())
        extra = f"; [k: string]: {ts_type(ap)}" if isinstance(ap, dict) else ""
        return "{ " + body + extra + " }"
    return "unknown"


TS_RUNTIME = r'''
export class RpcError extends Error {
  code: string; status: number; data: unknown; retryAfter: number | null;
  constructor(err: { code?: string; status?: number; message?: string; data?: unknown; retry_after?: number | null }) {
    super(`${err.code}: ${err.message}`);
    this.name = "RpcError";
    this.code = err.code ?? "";
    this.status = err.status ?? 0;
    this.data = err.data;
    this.retryAfter = err.retry_after ?? null;
  }
}

export interface WsxEvent<D = unknown> { event: string; topic: string; seq: number; data: D }
export interface ClientOptions {
  token?: string;
  reconnect?: boolean;
  maxBackoffMs?: number;
  callTimeoutMs?: number;
  /** a WebSocket constructor (defaults to the global one; pass `ws` on older Node) */
  WebSocket?: any;
  /** extra constructor arguments (e.g. headers/origin for the `ws` package) */
  wsOptions?: unknown;
}

type Pending = { resolve: (v: any) => void; reject: (e: unknown) => void; timer: any; chunks: unknown[] };

export class LiveQuery {
  client: WsxClient; resource: string; params: Record<string, unknown>; onChange: (items: any[], kind: string) => void;
  qid = ""; topic = ""; closedError: unknown = null;
  _map = new Map<unknown, any>(); _order: unknown[] = [];
  constructor(client: WsxClient, resource: string, params: Record<string, unknown>, onChange: (items: any[], kind: string) => void) {
    this.client = client; this.resource = resource; this.params = params; this.onChange = onChange;
  }
  get items(): any[] { return this._order.filter((pk) => this._map.has(pk)).map((pk) => this._map.get(pk)); }
  async _start(): Promise<void> {
    const res = await this.client._send(`${this.resource}.query`, this.params);
    this.qid = res.query; this.topic = res.topic;
    this._order = res.order;
    this._map = new Map(res.order.map((pk: unknown, i: number) => [pk, res.items[i]]));
    this.onChange(this.items, "snapshot");
  }
  _offer(f: any): void {
    if (f.topic !== this.topic) return;
    if (String(f.event).endsWith(".closed")) { this.closedError = f.data.error; this.onChange([], "closed"); return; }
    for (const pk of f.data.removed) this._map.delete(pk);
    for (const u of [...f.data.updated, ...f.data.added]) this._map.set(u.pk, u.item);
    this._order = f.data.order;
    this.onChange(this.items, "diff");
  }
  async close(): Promise<void> {
    this.client._live.delete(this);
    try { await this.client._send(`${this.resource}.unquery`, { query: this.qid }); } catch { /* connection gone */ }
  }
}

export class WsxClient {
  url: string;
  opts: ClientOptions;
  hello: any = null;
  reconnects = 0;
  _ws: any = null;
  _id = 0;
  _pending = new Map<number, Pending>();
  _listeners = new Map<string, Set<(e: WsxEvent) => void>>();
  _subs = new Map<string, { method: string; params: unknown }>();
  _seq = new Map<string, number>();
  _closed = false;
  _backoff = 200;
  _live = new Set<LiveQuery>();

  constructor(url: string, opts: ClientOptions = {}) {
    this.url = url;
    this.opts = opts;
  }

  /** Connect, read `sys.hello`, authenticate if a token was given. */
  async connect(): Promise<void> {
    this._closed = false;
    await this._dial();
  }

  close(): void {
    this._closed = true;
    this._failAll(new Error("client closed"));
    try { this._ws?.close(); } catch { /* already closed */ }
  }

  _dial(): Promise<void> {
    const Impl = this.opts.WebSocket ?? (globalThis as any).WebSocket;
    if (!Impl) throw new Error("no WebSocket implementation: pass opts.WebSocket");
    return new Promise<void>((resolve, reject) => {
      const ws = new Impl(this.url, this.opts.wsOptions);
      this._ws = ws;
      let opened = false;
      let authId = -1;
      ws.onmessage = (m: { data: unknown }) => {
        const f = JSON.parse(String(m.data));
        if (!opened) {
          if (f.event === "sys.hello") {
            this.hello = f.data;
            if (!this.opts.token) { opened = true; resolve(); return; }
            authId = --this._id; // negative ids never clash with calls
            ws.send(JSON.stringify({ id: authId, method: "sys.auth", params: { token: this.opts.token } }));
          } else if (f.id === authId) {
            if (f.error) { reject(new RpcError(f.error)); ws.close(); return; }
            opened = true;
            resolve();
          }
          return;
        }
        this._onFrame(f);
      };
      ws.onerror = () => { if (!opened) reject(new Error("connection failed")); };
      ws.onclose = () => {
        if (!opened) { reject(new Error("connection closed before ready")); return; }
        this._failAll(new Error("connection lost"));
        if (!this._closed && this.opts.reconnect !== false) void this._redial();
      };
    });
  }

  async _redial(): Promise<void> {
    while (!this._closed) {
      await new Promise((r) => setTimeout(r, this._backoff));
      try {
        await this._dial();
        this._backoff = 200;
        this.reconnects++;
        await this._restore();
        return;
      } catch {
        this._backoff = Math.min(this._backoff * 2, this.opts.maxBackoffMs ?? 10000);
      }
    }
  }

  /** After a reconnect: join the same topics again, then replay what was missed. */
  async _restore(): Promise<void> {
    try {
      for (const { method, params } of this._subs.values()) await this._send(method, params);
      const topics: Record<string, number> = {};
      for (const [t, s] of this._seq) if (this._subs.has(t)) topics[t] = s;
      if (Object.keys(topics).length) await this._send("sys.resume", { topics });
      for (const lq of this._live) await lq._start(); // live queries restart from a fresh snapshot
    } catch { /* the next disconnect retries */ }
  }

  _onFrame(f: any): void {
    if (f.event !== undefined) {
      for (const lq of this._live) lq._offer(f);
      if (f.seq && f.topic) this._seq.set(f.topic, Math.max(this._seq.get(f.topic) ?? 0, f.seq));
      for (const key of [f.event, "*"]) this._listeners.get(key)?.forEach((cb) => cb(f));
      return;
    }
    const p = this._pending.get(f.id);
    if (!p) return;
    if (f.error) { this._settle(f.id); p.reject(new RpcError(f.error)); }
    else if (f.chunk !== undefined) p.chunks.push(f.chunk);
    else if (f.done) { this._settle(f.id); p.resolve(p.chunks); }
    else if ("result" in f) { this._settle(f.id); p.resolve(f.result); }
  }

  _settle(id: number): void {
    const p = this._pending.get(id);
    if (p) { clearTimeout(p.timer); this._pending.delete(id); }
  }

  _failAll(err: Error): void {
    for (const [id, p] of this._pending) { clearTimeout(p.timer); p.reject(err); this._pending.delete(id); }
  }

  _send(method: string, params: unknown, key?: string): Promise<any> {
    return new Promise((resolve, reject) => {
      const id = ++this._id;
      const timer = setTimeout(() => {
        this._pending.delete(id);
        reject(new Error(`call ${method} timed out`));
      }, this.opts.callTimeoutMs ?? 15000);
      this._pending.set(id, { resolve, reject, timer, chunks: [] });
      const frame: any = { id, method, params };
      if (key) frame.key = key;
      try { this._ws.send(JSON.stringify(frame)); } catch (e) { this._settle(id); reject(e); }
    });
  }

  /** Typed call: `client.call("rooms.create", { name: "x" })`. */
  call<M extends keyof Methods>(method: M, params: Methods[M]["params"], opts: { key?: string } = {}): Promise<Methods[M]["result"]> {
    return this._send(method as string, params, opts.key);
  }

  /** Listen for an event name (or "*"). Returns an unsubscribe function. */
  on<E extends keyof Events | "*">(event: E, cb: (e: WsxEvent<E extends keyof Events ? Events[E]["data"] : unknown>) => void): () => void {
    const set = this._listeners.get(event as string) ?? new Set();
    set.add(cb as any);
    this._listeners.set(event as string, set);
    return () => set.delete(cb as any);
  }

  /** Subscribe to a live resource (`<resource>.watch`) and remember it for reconnects. */
  async watch(resource: string, params: Record<string, unknown> = {}): Promise<{ topic: string; seq: number }> {
    const method = `${resource}.watch`;
    const res = await this._send(method, params);
    this._subs.set(res.topic, { method, params });
    if (!this._seq.has(res.topic)) this._seq.set(res.topic, res.seq ?? 0);
    return res;
  }

  /** Join a declared channel. */
  async subscribe(topic: string): Promise<{ topic: string; seq: number }> {
    const res = await this._send("sys.subscribe", { topic });
    this._subs.set(topic, { method: "sys.subscribe", params: { topic } });
    if (!this._seq.has(topic)) this._seq.set(topic, res.seq ?? 0);
    return res;
  }

  /** Keep a server-side query mirrored locally; `onChange` fires after the snapshot and after every diff. */
  async liveQuery(resource: string, params: Record<string, unknown> = {}, onChange: (items: any[], kind: string) => void = () => {}): Promise<LiveQuery> {
    const lq = new LiveQuery(this, resource, params, onChange);
    await lq._start();
    this._live.add(lq);
    return lq;
  }

  /** `client.api.rooms.create({...})` -- the same calls, grouped by resource. */
  api: Api = new Proxy({}, {
    get: (_t, group: string) => new Proxy({}, {
      get: (_g, name: string) => (params: unknown = {}) => this._send(`${group}.${name}`, params),
    }),
  }) as Api;
}
'''


def _title(name: str) -> str:
    return "".join(p.capitalize() for p in re.split(r"[._]", name))


def generate_ts(schema: dict[str, Any]) -> str:
    out = [
        "// Generated by `wsx client ts`. Do not edit: regenerate when the server changes.",
        f"// {schema['info'].get('title', 'wsx app')} (wsx protocol v{schema['wsx']})",
        "",
    ]
    for name, d in sorted(schema.get("$defs", {}).items()):
        ident = re.sub(r"[^A-Za-z0-9_]", "_", name)
        out.append(f"export type {ident} = {ts_type(d)};")
    if schema.get("$defs"):
        out.append("")

    out.append("export interface Methods {")
    for name, m in schema["methods"].items():
        out.append(f"  {json.dumps(name)}: {{ params: {ts_type(m['params'])}; result: {ts_type(m['result'])} }};")
    out.append("}\n")

    out.append("export interface Events {")
    for name, e in schema.get("events", {}).items():
        out.append(f"  {json.dumps(name)}: {{ topic: string; data: {ts_type(e.get('data'))} }};")
    out.append("}\n")

    groups: dict[str, dict[str, str]] = {}
    for name in schema["methods"]:
        if name.startswith("sys."):
            continue
        group, _, action = name.partition(".")
        if action:
            groups.setdefault(group, {})[action] = name
    out.append("export interface Api {")
    for group, actions in sorted(groups.items()):
        out.append(f"  {_key(group)}: {{")
        for action, full in sorted(actions.items()):
            out.append(f"    {_key(action)}(params: Methods[{json.dumps(full)}][\"params\"]): Promise<Methods[{json.dumps(full)}][\"result\"]>;")
        out.append("  };")
    out.append("}")
    out.append(TS_RUNTIME)
    return "\n".join(out)


# ----------------------------------------------------------------------------- Python
def _py_type(s: dict[str, Any] | None, defs: dict[str, Any]) -> str:
    if not s:
        return "Any"
    if "$ref" in s:
        return "dict[str, Any]"
    if "const" in s or "enum" in s:
        return "Any"
    for k in ("anyOf", "oneOf"):
        if k in s:
            parts = list(dict.fromkeys(_py_type(x, defs) for x in s[k]))
            return " | ".join(parts)
    t = s.get("type")
    if isinstance(t, list):
        return " | ".join(dict.fromkeys(_py_type({**s, "type": x}, defs) for x in t))
    return {
        "string": "str", "integer": "int", "number": "float", "boolean": "bool", "null": "None",
        "array": f"list[{_py_type(s.get('items'), defs)}]" if s.get("items") else "list[Any]",
        "object": "dict[str, Any]",
    }.get(t or "", "Any")


def _py_ident(name: str) -> str:
    n = re.sub(r"\W", "_", name)
    return n + "_" if keyword.iskeyword(n) else n


def generate_py(schema: dict[str, Any]) -> str:
    defs = schema.get("$defs", {})
    header = [
        '"""Generated by `wsx client py`. Do not edit: regenerate when the server changes."""',
        "",
        "from __future__ import annotations",
        "",
        "from typing import Any, TypedDict",
        "",
        "from wsx.client import Client",
        "",
        "",
        "class _Unset:",
        "    def __repr__(self) -> str:",
        '        return "UNSET"',
        "",
        "",
        "UNSET: Any = _Unset()",
        "",
    ]
    groups: dict[str, list[tuple[str, str, dict[str, Any]]]] = {}
    for name, m in schema["methods"].items():
        if name.startswith("sys."):
            continue
        group, _, action = name.partition(".")
        if action:
            groups.setdefault(group, []).append((action, name, m))

    typed: list[str] = []
    classes: list[str] = []
    for group, items in sorted(groups.items()):
        cls = _title(group)
        body = [f"class {cls}Api:", "    def __init__(self, client: Client) -> None:", "        self._c = client", ""]
        for action, full, m in sorted(items):
            props = m["params"].get("properties", {})
            req = set(m["params"].get("required", []))
            args = [f"{_py_ident(k)}: {_py_type(v, defs)}" for k, v in props.items() if k in req]
            args += [f"{_py_ident(k)}: {_py_type(v, defs)} = UNSET" for k, v in props.items() if k not in req]
            sig = ", ".join(["self", "*", *args]) if args else "self"
            result = m["result"]
            rtype = "Any"
            if result.get("type") == "object" and result.get("properties"):
                tname = f"{cls}{_title(action)}Result"
                fields = ", ".join(f"{json.dumps(k)}: {_py_type(v, defs)}" for k, v in result["properties"].items())
                typed.append(f"{tname} = TypedDict({json.dumps(tname)}, {{{fields}}}, total=False)")
                rtype = tname
            elif result.get("type") == "array":
                rtype = _py_type(result, defs)
            doc = (m.get("description") or "").strip().splitlines()
            body.append(f"    async def {_py_ident(action)}({sig}) -> {rtype}:")
            if doc:
                body.append(f'        """{doc[0]}"""')
            sent = ", ".join(f"{json.dumps(k)}: {_py_ident(k)}" for k in props)
            body.append(f"        params: dict[str, Any] = {{{sent}}}")
            body.append("        params = {k: v for k, v in params.items() if v is not UNSET}")
            body.append(f"        return await self._c.call({json.dumps(full)}, **params)  # type: ignore[no-any-return]")
            body.append("")
        classes.append("\n".join(body))
    api = [
        "class Api:",
        '    """Typed wrapper: `api = Api(client); await api.rooms.create(name="x")`."""',
        "",
        "    def __init__(self, client: Client) -> None:",
        "        self.client = client",
        *[f"        self.{_py_ident(g)} = {_title(g)}Api(client)" for g in sorted(groups)],
        "",
    ]
    return "\n".join([*header, *typed, "", *classes, *api])


# ------------------------------------------------------------------------------ inspect
def inspect_table(app: Any) -> str:
    """Human-readable method table, including where each rule is enforced."""
    rows = [("METHOD", "AUTH", "PERMS", "RATE", "PARAMS", "RESULT")]
    for name, route in sorted(app.routes.items()):
        s = route.schema() if route.schema else {"params": {}, "result": {}}
        props = s["params"].get("properties", {})
        req = set(s["params"].get("required", []))
        params = ", ".join(f"{k}{'' if k in req else '?'}" for k in props) or "-"
        r = s.get("result") or {}
        result = ", ".join(r.get("properties", {})) if r.get("properties") else (r.get("type") or "-")
        rows.append((
            name, "yes" if route.auth else "no", route.meta.get("perms", "-"), route.rate.spec if route.rate else "-",
            params[:48], str(result)[:40],
        ))
    widths = [max(len(r[i]) for r in rows) for i in range(len(rows[0]))]
    lines = ["  ".join(c.ljust(w) for c, w in zip(r, widths, strict=True)).rstrip() for r in rows]
    lines.insert(1, "  ".join("-" * w for w in widths))
    ev = app.schema()["events"]
    lines += ["", "EVENTS: " + (", ".join(ev) if ev else "-")]
    lines += ["CHANNELS: " + (", ".join(c.pattern for c in app.channels) or "-")]
    lines += [
        "",
        "Enforced by the gateway before any Python runs: Origin allowlist, frame size "
        f"({app.max_frame} B), per-connection call rate ({app.conn_rate.spec if app.conn_rate else 'off'}), "
        f"auth timeout ({app.auth_timeout}s), sys.ping, sys.resume, topic fan-out.",
        "Enforced in the worker: authentication, permissions and scope, validation, per-route rate, idempotency.",
    ]
    return "\n".join(lines)
