"""The realtime API: live room list, live messages, typing and presence. Loaded by `manage.py wsx run`."""

from django.db.models import Count
from wsx import Cursor, Invalid, Live, Rate, Resource, User, action, authed, owner, perm, staff, validate
from wsx.contrib.django import default_executor

from .models import Message, Room
from .rules import clean_text, visible_rooms


async def db(fn, *args):
    """Run blocking ORM code on a database lane (never on the event loop)."""
    return await default_executor().run(fn, *args)


@perm
async def member(request, room: Room) -> bool:
    return await db(room.members.filter(pk=request.user.pk).exists)


class Rooms(Resource[Room]):
    fields = ["id", "name", "private", "owner.name", "member_count", "online"]
    write = ["name", "private"]
    search = ["name"]
    filters = {"private": "exact"}
    order = "-id"
    page = Cursor(50, max=100)
    stamp = {"owner": "user"}
    perms = authed
    perms_for = {"update": owner | staff, "delete": owner | staff}
    annotate = {"member_count": Count("members", distinct=True)}
    presence = True
    live = True  # `rooms.query` pushes diffs: the sidebar updates itself

    def scope(self, user):
        return visible_rooms(user)

    async def created(self, obj):
        await db(obj.members.add, obj.owner)

    async def join(self, room: Room, user: User):
        await db(room.members.add, user)
        await self.subscribe(room)
        return {"joined": room.pk}

    async def leave(self, room: Room, user: User):
        await db(room.members.remove, user)
        await self.unsubscribe(room)
        return {"left": room.pk}


class Messages(Resource[Message], parent=Rooms):
    fields = ["id", "author.name", "text", "created", "edited"]
    write = ["text"]
    order = "-id"
    page = Cursor(50, max=100)
    stamp = {"author": "user"}
    owner_field = "author"
    perms = authed
    perms_for = {"create": authed & member, "update": owner, "delete": owner | staff}
    rate = Rate("120/min")
    idempotent = ["create"]
    live = Live(topic="room:{room}")

    @validate("text")
    def clean(self, value: str) -> str:
        try:
            return clean_text(value)
        except ValueError as e:
            raise Invalid(str(e)) from e

    def updating(self, obj):
        obj.edited = True

    @action(rate=Rate("5/sec"), changes=False)
    async def typing(self, room: Room, user: User):
        await self.emit(room, "typing", user=user.pk, name=user.name)
