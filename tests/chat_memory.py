"""The chat example on the in-memory backend (the Django version lives in tests/test_chat_django.py)."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field

from wsx import (
    WSX,
    Cursor,
    Invalid,
    Live,
    Rate,
    Resource,
    StaticTokenAuth,
    User,
    action,
    authed,
    owner,
    perm,
    staff,
    validate,
)
from wsx.db import MemoryBackend


@dataclass
class Account:
    id: int = 0
    name: str = field(kw_only=True, default="")
    is_staff: bool = False
    is_authenticated: bool = True

    @property
    def pk(self) -> int:  # same attribute Django users have
        return self.id


@dataclass
class Room:
    id: int = 0
    name: str = field(kw_only=True)
    private: bool = False
    owner: Account | None = None
    members: list[int] = field(default_factory=list)
    created: dt.datetime = field(default_factory=lambda: dt.datetime(2026, 1, 1))


@dataclass
class Message:
    id: int = 0
    room: Room | None = None
    author: Account | None = None
    text: str = field(kw_only=True)
    created: dt.datetime = field(default_factory=lambda: dt.datetime(2026, 1, 1))
    edited: bool = False


@perm
async def member(request, room: Room) -> bool:
    return request.user.id in room.members


class Rooms(Resource[Room]):
    fields = ["id", "name", "private", "owner.name", "online"]
    write = ["name", "private"]
    search = ["name"]
    filters = {"private": "exact"}
    order = "-id"
    page = Cursor(2, max=5)
    stamp = {"owner": "user"}
    perms = authed
    perms_for = {"update": owner | staff, "delete": owner | staff}
    presence = True
    live = True

    def scope(self, user):
        uid = user.id
        return lambda r: (not r.private) or uid in r.members or (r.owner and r.owner.id == uid)

    def created(self, obj: Room):
        obj.members.append(obj.owner.id)

    async def join(self, room: Room, user: User):
        if user.id not in room.members:
            room.members.append(user.id)
        await self.subscribe(room)
        return {"joined": room.id}

    async def leave(self, room: Room, user: User):
        if user.id in room.members:
            room.members.remove(user.id)
        await self.unsubscribe(room)
        return {"left": room.id}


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

    def updating(self, obj: Message):
        obj.edited = True

    @action(rate=Rate("5/sec"), changes=False)
    async def typing(self, room: Room, user: User):
        await self.emit(room, "typing", user=user.id)


ALICE = Account(id=1, name="alice")
BOB = Account(id=2, name="bob")
ROOT = Account(id=3, name="root", is_staff=True)


def make_app(**kw) -> WSX:
    app = WSX(db=MemoryBackend(), secret="test-secret", auth=[StaticTokenAuth({"t-alice": ALICE})], **kw)
    app.include(Rooms, Messages)
    return app
