"""Schema, AsyncAPI, inspect, generated clients (TypeScript run in Node, Python stubs), playground."""

import asyncio
import importlib.util
import json
import shutil
import subprocess
import sys
import urllib.request
from pathlib import Path

import pytest
import wsx
from chat_memory import ALICE, BOB, make_app
from wsx import StaticTokenAuth, codegen, playground

ROOT = Path(__file__).resolve().parent.parent
NODE = shutil.which("node")


def app_with_tokens():
    app = make_app()
    app.auth_backends = [StaticTokenAuth({"ta": ALICE, "tb": BOB})]
    return app


def test_schema_covers_methods_events_errors_and_system_methods():
    sc = app_with_tokens().schema()
    assert sc["wsx"] == "2" and {"sys.auth", "sys.resume", "rooms.create", "messages.typing"} <= set(sc["methods"])
    create = sc["methods"]["messages.create"]
    assert create["params"]["required"] == ["text", "room"] and create["idempotent"] is True
    assert sc["methods"]["messages.list"]["result"]["properties"]["items"]["type"] == "array"
    assert {"rooms.created", "messages.deleted"} <= set(sc["events"])
    assert sc["errors"]["rate_limited"] == 429
    json.dumps(sc)  # fully serialisable


def test_function_and_struct_params_are_described():
    import msgspec

    app = wsx.WSX()

    class Say(msgspec.Struct):
        room: str
        text: str = "hi"

    @app.on("say", auth=False)
    async def say(msg: Say, n: int = 3) -> str:
        """Say something."""
        return msg.text

    m = app.schema()["methods"]["say"]
    assert m["description"] == "Say something." and m["auth"] is False
    assert set(m["params"]["properties"]) == {"room", "text", "n"} and m["params"]["required"] == ["room"]
    assert m["result"] == {"type": "string"}


def test_asyncapi_document_is_self_consistent():
    doc = app_with_tokens().asyncapi()
    assert doc["asyncapi"] == "3.0.0"
    refs = []

    def walk(o):
        if isinstance(o, dict):
            if "$ref" in o and o["$ref"].startswith("#/"):
                refs.append(o["$ref"])
            for v in o.values():
                walk(v)
        elif isinstance(o, list):
            for v in o:
                walk(v)

    walk(doc)
    assert refs
    for ref in refs:  # every reference resolves
        node = doc
        for part in ref[2:].split("/"):
            node = node[part]
    assert "rooms.create" in doc["operations"] and "event:messages.created" in doc["operations"]


def test_inspect_table_lists_enforcement_and_permissions():
    t = codegen.inspect_table(app_with_tokens())
    assert "messages.create" in t and "authed & member" in t and "(owner | staff)" in t
    assert "Enforced by the gateway" in t and "Enforced in the worker" in t


async def test_generated_python_client_runs_against_a_live_gateway(serve, tmp_path):
    app = app_with_tokens()
    src = codegen.generate_py(app.schema())
    mod_path = tmp_path / "gen_api.py"
    mod_path.write_text(src)
    spec = importlib.util.spec_from_file_location("gen_api", mod_path)
    gen = importlib.util.module_from_spec(spec)
    sys.modules["gen_api"] = gen
    spec.loader.exec_module(gen)
    async with serve(app) as srv, wsx.connect(srv.url, token="ta") as c:
        api = gen.Api(c)
        room = await api.rooms.create(name="typed")  # `private` left UNSET: not sent
        assert room["name"] == "typed" and room["private"] is False
        page = await api.rooms.list()
        assert [r["name"] for r in page["items"]] == ["typed"]
        with pytest.raises(wsx.RemoteError) as e:
            await api.rooms.get(pk=987654)
        assert e.value.code == "not_found"


def test_playground_serves_page_and_schema():
    app = app_with_tokens()
    srv = playground.serve(app, "ws://127.0.0.1:9/", port=0)
    import threading

    threading.Thread(target=srv.serve_forever, daemon=True).start()
    base = f"http://127.0.0.1:{srv.server_address[1]}"
    try:
        html = urllib.request.urlopen(base + "/").read().decode()
        assert "wsx playground" in html and "ws://127.0.0.1:9/" in html and "exampleFor" in html
        sc = json.loads(urllib.request.urlopen(base + "/schema.json").read())
        assert "rooms.create" in sc["methods"]
        with pytest.raises(urllib.error.HTTPError):
            urllib.request.urlopen(base + "/nope")
    finally:
        srv.shutdown()


@pytest.mark.skipif(NODE is None, reason="node not installed")
def test_playground_example_generator_in_node():
    js = playground.JS
    script = f"""
    const vm = require('vm'); const ctx = {{}}; vm.createContext(ctx); vm.runInContext({json.dumps(js)}, ctx);
    const sc = {json.dumps(app_with_tokens().schema())};
    const out = {{
      create: ctx.exampleFor(sc.methods['messages.create'].params, sc.$defs),
      groups: Object.keys(ctx.groupMethods(sc.methods)),
      nested: ctx.exampleFor({{type:'object',required:['a'],properties:{{a:{{type:'array',items:{{type:'integer'}}}},b:{{type:'string'}}}}}}, {{}}),
      nullable: ctx.exampleFor({{anyOf:[{{type:'null'}},{{type:'boolean'}}]}}, {{}}),
    }};
    console.log(JSON.stringify(out));
    """
    out = json.loads(subprocess.run([NODE, "-e", script], capture_output=True, text=True, check=True).stdout)
    assert out["create"] == {"text": "text", "room": 1}
    assert {"rooms", "messages", "sys"} <= set(out["groups"])
    assert out["nested"] == {"a": [1]} and out["nullable"] is False


async def test_reference_gateway_serves_the_playground_in_dev(tmp_path):
    from gateways import PythonGateway

    app = app_with_tokens()
    app.playground = True
    async with PythonGateway(app) as srv:
        base = srv.url.replace("ws://", "http://")
        html = (await asyncio.to_thread(urllib.request.urlopen, base + "_wsx/")).read().decode()
        assert "wsx playground" in html
        sc = json.loads((await asyncio.to_thread(urllib.request.urlopen, base + "_wsx/schema.json")).read())
        assert "messages.create" in sc["methods"]
    app2 = app_with_tokens()  # off by default
    async with PythonGateway(app2) as srv:
        with pytest.raises(urllib.error.HTTPError) as e:
            await asyncio.to_thread(urllib.request.urlopen, srv.url.replace("ws://", "http://") + "_wsx/")
        assert e.value.code == 404


def test_cli_schema_and_client_commands(tmp_path):
    env = {"PYTHONPATH": f"{ROOT / 'python'}:{ROOT / 'tests'}", "PATH": "/usr/bin:/bin"}
    out = tmp_path / "schema.json"
    subprocess.run([sys.executable, "-m", "wsx", "schema", "chat_memory:make_app", "--format", "asyncapi", "-o", str(out)],
                   check=True, env=env, cwd=ROOT)
    assert json.loads(out.read_text())["asyncapi"] == "3.0.0"
    ts = tmp_path / "client.ts"
    subprocess.run([sys.executable, "-m", "wsx", "client", "ts", "chat_memory:make_app", "-o", str(ts)], check=True, env=env, cwd=ROOT)
    assert "export class WsxClient" in ts.read_text()


NODE_SCRIPT = """
import { WsxClient, RpcError } from "./client.ts";
const url = process.argv[2];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(cond: () => boolean, ms = 10000) {
  const end = Date.now() + ms;
  while (!cond()) { if (Date.now() > end) throw new Error("timeout waiting"); await sleep(20); }
}
const a = new WsxClient(url, { token: "ta" });
const b = new WsxClient(url, { token: "tb" });
await a.connect(); await b.connect();
const out: any = { hello: a.hello.v };
const room = await a.api.rooms.create({ name: "general" });
out.room = room.name; out.owner = room.owner.name;
await b.api.rooms.join({ room: room.id });
const got: string[] = [];
a.on("messages.created", (e) => got.push(e.data.text));
await a.watch("messages", { room: room.id });
const m1 = await b.call("messages.create", { room: room.id, text: "one" }, { key: "k1" });
const m1b = await b.call("messages.create", { room: room.id, text: "one" }, { key: "k1" });
out.idempotent = m1.id === m1b.id;
await until(() => got.length >= 1);
try { await a.call("rooms.create", {} as any); } catch (e) {
  out.errCode = (e as RpcError).code; out.errFields = Object.keys((e as any).data.fields);
}
try { await a.api.rooms.get({ pk: 424242 }); } catch (e) { out.notFound = (e as RpcError).code; }
a._ws.close();                      // the connection drops...
await sleep(50);
await b.call("messages.create", { room: room.id, text: "two" });    // ...events happen meanwhile
await b.call("messages.create", { room: room.id, text: "three" });
await until(() => got.length >= 3);
out.got = got; out.reconnects = a.reconnects;
a.close(); b.close();
console.log(JSON.stringify(out));
"""


@pytest.mark.skipif(NODE is None, reason="node not installed")
async def test_generated_typescript_client_end_to_end_in_node(rust, tmp_path):
    app = app_with_tokens()
    (tmp_path / "client.ts").write_text(codegen.generate_ts(app.schema()))
    (tmp_path / "run.ts").write_text(NODE_SCRIPT)
    async with rust(app) as srv:
        r = await asyncio.to_thread(
            subprocess.run, [NODE, "run.ts", srv.url], cwd=tmp_path, capture_output=True, text=True, timeout=60
        )
    assert r.returncode == 0, r.stderr[-1500:]
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["hello"] == 2 and out["room"] == "general" and out["owner"] == "alice"
    assert out["idempotent"] is True
    assert out["errCode"] == "validation_failed" and out["errFields"] == ["name"] and out["notFound"] == "not_found"
    assert out["got"] == ["one", "two", "three"]  # "two"/"three" arrived through reconnect + resume, in order
    assert out["reconnects"] == 1


LIVE_NODE_SCRIPT = """
import { WsxClient } from "./client.ts";
const url = process.argv[2];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
async function until(cond: () => boolean, ms = 10000) {
  const end = Date.now() + ms;
  while (!cond()) { if (Date.now() > end) throw new Error("timeout waiting"); await sleep(20); }
}
const a = new WsxClient(url, { token: "ta" });
const b = new WsxClient(url, { token: "tb" });
await a.connect(); await b.connect();
await b.api.rooms.create({ name: "first" });
const kinds: string[] = [];
const lq = await a.liveQuery("rooms", { limit: 5 }, (_items, kind) => kinds.push(kind));
const out: any = { snapshot: lq.items.map((r: any) => r.name) };
const made = await b.api.rooms.create({ name: "second" });
await until(() => lq.items.length === 2);
out.afterCreate = lq.items.map((r: any) => r.name);
await b.call("rooms.update", { pk: made.id, name: "second!" });
await until(() => lq.items[0].name === "second!");
await b.call("rooms.delete", { pk: made.id });
await until(() => lq.items.length === 1);
out.afterDelete = lq.items.map((r: any) => r.name);
a._ws.close();                                  // drop the connection
await sleep(50);
await b.api.rooms.create({ name: "missed while offline" });
await until(() => lq.items.some((r: any) => r.name === "missed while offline"));
out.afterReconnect = lq.items.map((r: any) => r.name);
out.reconnects = a.reconnects; out.kinds = kinds;
await lq.close(); a.close(); b.close();
console.log(JSON.stringify(out));
"""


@pytest.mark.skipif(NODE is None, reason="node not installed")
async def test_typescript_live_query_end_to_end_in_node(rust, tmp_path):
    app = app_with_tokens()
    (tmp_path / "client.ts").write_text(codegen.generate_ts(app.schema()))
    (tmp_path / "live.ts").write_text(LIVE_NODE_SCRIPT)
    async with rust(app) as srv:
        r = await asyncio.to_thread(
            subprocess.run, [NODE, "live.ts", srv.url], cwd=tmp_path, capture_output=True, text=True, timeout=60
        )
    assert r.returncode == 0, r.stderr[-1500:]
    out = json.loads(r.stdout.strip().splitlines()[-1])
    assert out["snapshot"] == ["first"] and out["afterCreate"] == ["second", "first"]
    assert out["afterDelete"] == ["first"]
    assert out["afterReconnect"] == ["missed while offline", "first"]  # resynced from a fresh snapshot
    assert out["reconnects"] == 1 and out["kinds"][0] == "snapshot" and "diff" in out["kinds"]


@pytest.mark.skipif(NODE is None or shutil.which("npx") is None, reason="node/npx not installed")
def test_generated_typescript_passes_tsc_strict(tmp_path):
    (tmp_path / "client.ts").write_text(codegen.generate_ts(app_with_tokens().schema()))
    r = subprocess.run(
        ["npx", "-y", "-p", "typescript", "tsc", "--noEmit", "--strict", "--target", "es2022", "--module", "esnext",
         "--moduleResolution", "bundler", "--lib", "es2022,dom", "client.ts"],
        cwd=tmp_path, capture_output=True, text=True, timeout=180,
    )
    if "ENOTFOUND" in r.stderr or "network" in r.stderr.lower():
        pytest.skip("npm registry unreachable")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-500:]
