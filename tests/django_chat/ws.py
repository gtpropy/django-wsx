"""The chat example, written for Django exactly as in the design."""

from django.db.models import Count, Q
from wsx import (
    Cursor,
    Invalid,
    Live,
    Rate,
    Resource,
    User,
    action,
    authed,
    owner,
    perm,
    staff,
    validate,
)
from wsx.contrib.django import default_executor

from .models import Message, Room


async def run(fn, *args):
    """Run blocking ORM code on a database lane (never on the event loop)."""
    return await default_executor().run(fn, *args)


@perm
async def member(request, room: Room) -> bool:
    return await run(room.members.filter(pk=request.user.pk).exists)


class Rooms(Resource[Room]):
    fields = ["id", "name", "private", "owner.name", "member_count", "online"]
    write = ["name", "private"]
    search = ["name"]
    filters = {"private": "exact"}
    order = "-id"
    page = Cursor(2, max=5)
    stamp = {"owner": "user"}
    perms = authed
    perms_for = {"update": owner | staff, "delete": owner | staff}
    annotate = {"member_count": Count("members", distinct=True)}
    presence = True
    live = True

    def scope(self, user):
        member_of = Room.members.through.objects.filter(user_id=user.pk).values("room_id")
        return Q(private=False) | Q(owner_id=user.pk) | Q(pk__in=member_of)

    async def created(self, obj):
        await run(obj.members.add, obj.owner)

    async def join(self, room: Room, user: User):
        await run(room.members.add, user)
        await self.subscribe(room)
        return {"joined": room.pk}

    async def leave(self, room: Room, user: User):
        await run(room.members.remove, user)
        await self.unsubscribe(room)
        return {"left": room.pk}


class Messages(Resource[Message], parent=Rooms):
    fields = ["id", "author.name", "text", "created", "edited"]
    write = ["text"]
    order = "-id"
    page = Cursor(50)
    stamp = {"author": "user"}
    owner_field = "author"
    perms = authed
    perms_for = {"create": authed & member, "update": owner, "delete": owner | staff}
    rate = Rate("120/min")
    idempotent = ["create"]
    live = Live(topic="room:{room}")

    @validate("text")
    def clean(self, value: str) -> str:
        value = value.strip()
        if not 1 <= len(value) <= 2000:
            raise Invalid("1-2000 characters")
        return value

    def updating(self, obj):
        obj.edited = True

    @action(rate=Rate("5/sec"), changes=False)
    async def typing(self, room: Room, user: User):
        await self.emit(room, "typing", user=user.pk)
