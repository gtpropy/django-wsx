# Live data

wsx pushes changes to clients. There are three tools, from most automatic to most manual.

## Resource events

With `live` set, writes publish `<res>.created`, `<res>.updated` and `<res>.deleted`. A client calls
`<res>.watch` to receive them and `<res>.unwatch` to stop.

```python
class Messages(Resource[Message], parent=Rooms):
    live = Live(topic="room:{room}")
```

`Live(only=(...))` limits which events are published.

Use events when the client wants to know **what happened**.

## Live queries

`<res>.query` returns a snapshot, then keeps it current. Events arrive on `query:<id>`:

```json
{"query": "...", "added": [{"pk": 1, "item": {...}}], "updated": [...], "removed": [...], "order": [...]}
```

The `order` list tells you how to arrange the result. A `<res>.closed` event ends the query, for example when
the user loses permission. Call `<res>.unquery` when you no longer need it.

Queries are rechecked against permissions and scope, and work across workers. They are not replayed: after a
reconnect, start again from a new snapshot (the Python client does this for you).

Use live queries when the client wants to **show a list that stays correct**.

```python
q = await c.query("rooms", order="-id", limit=20)
print(q.items)
async for change in q.changes():
    print(change, q.items)
await q.close()
```

## Channels and publishing

For anything that is not a model change, declare a channel and publish to it.

```python
app.channel("room:{id}", subscribe=authed)

await app.publish("room:3", "notice", {"text": "maintenance at noon"})
```

`subscribe` may be `True`, `False`, a permission, or a callable `(request, vars)`. Clients call
`sys.subscribe {"topic": "room:3"}` and `sys.unsubscribe`.

Inside a resource, `self.emit(obj, "typing")` sends an **ephemeral** event: it has sequence 0, is not replayed
and does not go back to the sender.

## Resume after a reconnect

Events on a topic carry a sequence number assigned by the gateway. After reconnecting, send the last one seen:

```json
{"id": 9, "method": "sys.resume", "params": {"topics": {"room:3": 1042}}}
```

Missed events are replayed. Topics that can no longer be replayed are listed in `gaps`; reload that data. The
replay buffer is bounded (`--replay`, 256), so resume covers short interruptions, not long offline periods.
It is not a durable message queue.

## Writes made outside wsx

In Django, `install_live_signals()` publishes events for ordinary ORM saves, and `wsx.publisher` publishes from
other processes. Events are sent after the transaction commits. See [Django](django.md).

## Slow consumers

A client that cannot keep up is disconnected with code 1008 and should reconnect and resume.
