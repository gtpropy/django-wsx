"""The same behaviour on Django Channels (InMemoryChannelLayer, one process) for comparison."""

import django
from django.conf import settings

settings.configure(
    DEBUG=False, SECRET_KEY="x" * 50, INSTALLED_APPS=["channels"],
    CHANNEL_LAYERS={"default": {"BACKEND": "channels.layers.InMemoryChannelLayer"}},
)
django.setup()

from channels.generic.websocket import AsyncJsonWebsocketConsumer  # noqa: E402
from channels.routing import ProtocolTypeRouter, URLRouter  # noqa: E402
from django.urls import path  # noqa: E402


class Bench(AsyncJsonWebsocketConsumer):
    async def connect(self):
        await self.accept()
        await self.send_json({"event": "sys.hello"})

    async def receive_json(self, content, **kwargs):
        method, cid, params = content["method"], content.get("id"), content.get("params", {})
        if method == "echo":
            await self.send_json({"id": cid, "result": params["text"]})
        elif method == "work":
            total = 0
            for i in range(params["n"]):
                total += i * i
            await self.send_json({"id": cid, "result": total})
        elif method == "join":
            await self.channel_layer.group_add("bench", self.channel_name)
            await self.send_json({"id": cid, "result": "ok"})
        elif method == "announce":
            await self.channel_layer.group_send("bench", {"type": "bench.tick", "data": {"t": params["t"], "pad": params.get("pad", "")}})
            await self.send_json({"id": cid, "result": "sent"})

    async def bench_tick(self, event):
        await self.send_json({"event": "bench.tick", "data": event["data"]})


application = ProtocolTypeRouter({"websocket": URLRouter([path("", Bench.as_asgi())])})
