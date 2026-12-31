"""A dependency-free web playground: browse methods, edit params, send calls, watch events.

    python -m wsx playground myapp:app --url ws://127.0.0.1:8000/

Serves one HTML page plus ``/schema.json`` (from ``app.schema()``). The page talks to the gateway
directly over WebSocket, so it works against any running deployment of the same app.
"""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

JS = r"""
function resolveRef(schema, defs) {
  while (schema && schema.$ref) schema = defs[schema.$ref.split("/").pop()] || {};
  return schema || {};
}

// A plausible example value for a JSON Schema, used to prefill the params editor.
function exampleFor(schema, defs, depth) {
  depth = depth || 0;
  schema = resolveRef(schema, defs || {});
  if (depth > 4) return null;
  if (schema.const !== undefined) return schema.const;
  if (schema.enum) return schema.enum[0];
  if (schema.anyOf || schema.oneOf) {
    const opts = (schema.anyOf || schema.oneOf).filter((s) => s.type !== "null");
    return exampleFor(opts[0] || {}, defs, depth + 1);
  }
  let t = schema.type;
  if (Array.isArray(t)) t = t.find((x) => x !== "null") || t[0];
  switch (t) {
    case "string":
      if (schema.format === "date-time") return "2026-01-01T00:00:00Z";
      if (schema.format === "uuid") return "00000000-0000-0000-0000-000000000000";
      return "text";
    case "integer": return schema.minimum !== undefined ? schema.minimum : 1;
    case "number": return 1.5;
    case "boolean": return false;
    case "array": return [exampleFor(schema.items || {}, defs, depth + 1)];
    case "object": {
      const out = {};
      const required = schema.required || [];
      for (const [k, v] of Object.entries(schema.properties || {})) {
        if (required.includes(k)) out[k] = exampleFor(v, defs, depth + 1);
      }
      return out;
    }
    default: return null;
  }
}

function groupMethods(methods) {
  const groups = {};
  for (const name of Object.keys(methods).sort()) {
    const g = name.includes(".") ? name.split(".")[0] : "other";
    (groups[g] = groups[g] || []).push(name);
  }
  return groups;
}

if (typeof document !== "undefined") {
  const $ = (id) => document.getElementById(id);
  let schema = null, ws = null, nextId = 1, selected = null;
  const sent = new Map();

  function log(kind, text, extra) {
    const row = document.createElement("div");
    row.className = "row " + kind;
    const t = new Date().toLocaleTimeString([], { hour12: false });
    row.innerHTML = `<span class="t">${t}</span><span class="k">${kind}</span><pre></pre>`;
    row.querySelector("pre").textContent = text + (extra ? "   (" + extra + ")" : "");
    row.dataset.kind = kind;
    $("log").prepend(row);
    applyFilter();
  }
  function applyFilter() {
    const only = $("eventsOnly").checked;
    for (const r of $("log").children) r.style.display = only && r.dataset.kind !== "event" ? "none" : "";
  }
  function status(s, ok) { $("status").textContent = s; $("status").className = ok ? "ok" : ""; }

  function connect() {
    if (ws) ws.close();
    ws = new WebSocket($("url").value);
    ws.onopen = () => status("connected", true);
    ws.onclose = (e) => { status("closed " + e.code + " " + (e.reason || ""), false); };
    ws.onerror = () => status("error", false);
    ws.onmessage = (m) => {
      let f; try { f = JSON.parse(m.data); } catch { log("raw", String(m.data)); return; }
      if (f.event !== undefined) {
        log("event", JSON.stringify(f, null, 1));
        if (f.event === "sys.hello" && $("token").value) send("sys.auth", { token: $("token").value });
      } else if (f.id !== undefined && sent.has(f.id)) {
        const s = sent.get(f.id); sent.delete(f.id);
        log(f.error ? "error" : "result", JSON.stringify(f.error || f.result, null, 1), (performance.now() - s).toFixed(1) + " ms");
      } else log("raw", JSON.stringify(f, null, 1));
    };
  }
  function send(method, params, key) {
    if (!ws || ws.readyState !== 1) { log("error", "not connected"); return; }
    const id = nextId++;
    const frame = { id, method, params };
    if (key) frame.key = key;
    sent.set(id, performance.now());
    ws.send(JSON.stringify(frame));
    log("call", JSON.stringify(frame));
  }
  function select(name) {
    selected = name;
    const m = schema.methods[name];
    for (const el of document.querySelectorAll(".m")) el.classList.toggle("sel", el.dataset.name === name);
    $("title").textContent = name;
    $("meta").textContent = [m.auth ? "auth required" : "public", m.rate ? "rate " + m.rate : null,
      m.idempotent ? "idempotent" : null, m.description || null].filter(Boolean).join("  |  ");
    $("params").value = JSON.stringify(exampleFor(m.params, schema.$defs), null, 2);
    $("schema").textContent = JSON.stringify({ params: m.params, result: m.result }, null, 1);
  }
  function render() {
    const q = $("search").value.toLowerCase();
    const root = $("methods"); root.innerHTML = "";
    for (const [g, names] of Object.entries(groupMethods(schema.methods))) {
      const shown = names.filter((n) => n.toLowerCase().includes(q));
      if (!shown.length) continue;
      const h = document.createElement("h4"); h.textContent = g; root.appendChild(h);
      for (const n of shown) {
        const d = document.createElement("div"); d.className = "m"; d.dataset.name = n;
        d.textContent = n.includes(".") ? n.split(".").slice(1).join(".") : n;
        d.onclick = () => select(n); root.appendChild(d);
      }
    }
  }
  $("connect").onclick = connect;
  $("search").oninput = render;
  $("eventsOnly").onchange = applyFilter;
  $("clear").onclick = () => { $("log").innerHTML = ""; };
  $("send").onclick = () => {
    if (!selected) return;
    let p; try { p = JSON.parse($("params").value || "{}"); } catch (e) { log("error", "params are not valid JSON: " + e.message); return; }
    send(selected, p, $("key").value || undefined);
  };
  $("params").onkeydown = (e) => { if ((e.metaKey || e.ctrlKey) && e.key === "Enter") $("send").click(); };
  fetch("schema.json").then((r) => r.json()).then((s) => {
    schema = s; $("app").textContent = (s.info && s.info.title) || "wsx";
    $("url").value = (window.WSX_CONFIG && window.WSX_CONFIG.url) || ("ws://" + location.hostname + ":8000/");
    $("events").textContent = Object.keys(s.events || {}).join(", ") || "none";
    render();
  });
}
"""

HTML = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>wsx playground</title>
<style>
:root { --bg:#0f1115; --pane:#171a21; --line:#272c37; --fg:#e6e8ee; --mut:#8b93a7; --acc:#6ea8fe; --ok:#5ad18a; --err:#ff7b7b; }
@media (prefers-color-scheme: light) { :root { --bg:#f6f7f9; --pane:#fff; --line:#dfe3ea; --fg:#1b1f29; --mut:#667085; --acc:#2f6fed; --ok:#16a34a; --err:#d92d20; } }
* { box-sizing: border-box } body { margin:0; background:var(--bg); color:var(--fg); font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,monospace; }
header { display:flex; gap:8px; align-items:center; padding:8px 12px; border-bottom:1px solid var(--line); flex-wrap:wrap }
header b { color:var(--acc) } input,textarea,button { background:var(--pane); color:var(--fg); border:1px solid var(--line); border-radius:6px; padding:6px 8px; font:inherit }
button { cursor:pointer; background:var(--acc); color:#fff; border:0 } button.ghost { background:transparent; color:var(--fg); border:1px solid var(--line) }
#status { color:var(--err) } #status.ok { color:var(--ok) }
main { display:grid; grid-template-columns:220px 1fr 1fr; height:calc(100vh - 49px) } section { border-right:1px solid var(--line); overflow:auto; padding:10px }
h4 { margin:12px 0 4px; color:var(--mut); text-transform:uppercase; font-size:11px; letter-spacing:.06em }
.m { padding:3px 8px; border-radius:5px; cursor:pointer } .m:hover { background:var(--pane) } .m.sel { background:var(--acc); color:#fff }
textarea { width:100%; height:200px; resize:vertical } pre { margin:0; white-space:pre-wrap; word-break:break-word }
#meta,#events { color:var(--mut) } .row { display:flex; gap:8px; padding:5px 0; border-bottom:1px solid var(--line) } .t { color:var(--mut) }
.k { width:52px; flex:none; font-weight:600 } .call .k { color:var(--acc) } .result .k,.event .k { color:var(--ok) } .error .k { color:var(--err) }
details { margin-top:10px; color:var(--mut) }
@media (max-width: 800px) { main { grid-template-columns:1fr; height:auto } section { border-right:0; border-bottom:1px solid var(--line) } }
</style></head><body>
<header><b id="app">wsx</b>
<input id="url" size="28" placeholder="ws://host:port/"><input id="token" size="20" placeholder="token (sent as sys.auth)">
<button id="connect">Connect</button><span id="status">disconnected</span></header>
<main>
<section><input id="search" placeholder="filter methods" style="width:100%"><div id="methods"></div>
<h4>events</h4><div id="events"></div></section>
<section><h3 id="title" style="margin:0">select a method</h3><div id="meta"></div><p>params (JSON)</p>
<textarea id="params" spellcheck="false">{}</textarea>
<p><input id="key" placeholder="idempotency key (optional)" size="26"> <button id="send">Send (Ctrl/Cmd+Enter)</button></p>
<details><summary>schema</summary><pre id="schema"></pre></details></section>
<section><div><label><input type="checkbox" id="eventsOnly"> events only</label> <button class="ghost" id="clear">clear</button></div><div id="log"></div></section>
</main>
<script>window.WSX_CONFIG = __CONFIG__;</script>
<script>__JS__</script></body></html>
"""


def page(ws_url: str | None = None) -> str:
    cfg = json.dumps({"url": ws_url}).replace("</", "<\\/")
    return HTML.replace("__CONFIG__", cfg).replace("__JS__", JS)


def serve(app: Any, ws_url: str | None, host: str = "127.0.0.1", port: int = 8765) -> ThreadingHTTPServer:
    """Start the playground HTTP server (returns the server; call ``serve_forever``)."""
    schema_json = json.dumps(app.schema()).encode()
    html = page(ws_url).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?")[0]
            if path in ("/", "/index.html"):
                body, ctype = html, "text/html; charset=utf-8"
            elif path == "/schema.json":
                body, ctype = schema_json, "application/json"
            else:
                self.send_error(404)
                return
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Security-Policy", "default-src 'self' 'unsafe-inline'; connect-src ws: wss:")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            pass

    return ThreadingHTTPServer((host, port), Handler)
