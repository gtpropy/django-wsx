"""The chat example on SQLAlchemy 2.0 (async)."""

from __future__ import annotations

import datetime as dt

from sqlalchemy import Boolean, DateTime, ForeignKey, Integer, String, Text, func, or_, select
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship
from wsx import Cursor, Invalid, Live, Rate, Resource, User, action, authed, owner, perm, staff, validate


def now() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


class Base(DeclarativeBase):
    pass


class Account(Base):
    __tablename__ = "account"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    username: Mapped[str] = mapped_column(String(50))
    is_staff: Mapped[bool] = mapped_column(Boolean, default=False)

    @property
    def pk(self) -> int:
        return self.id

    @property
    def name(self) -> str:
        return self.username

    is_authenticated = True


class Membership(Base):
    __tablename__ = "membership"
    room_id: Mapped[int] = mapped_column(ForeignKey("room.id"), primary_key=True)
    user_id: Mapped[int] = mapped_column(ForeignKey("account.id"), primary_key=True)


class Room(Base):
    __tablename__ = "room"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    name: Mapped[str] = mapped_column(String(50))
    private: Mapped[bool] = mapped_column(Boolean, default=False)
    owner_id: Mapped[int] = mapped_column(ForeignKey("account.id"))
    created: Mapped[dt.datetime] = mapped_column(DateTime, default=now)
    owner: Mapped[Account] = relationship(Account, lazy="raise")


class Message(Base):
    __tablename__ = "message"
    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    room_id: Mapped[int] = mapped_column(ForeignKey("room.id"))
    author_id: Mapped[int] = mapped_column(ForeignKey("account.id"))
    text: Mapped[str] = mapped_column(Text)
    created: Mapped[dt.datetime] = mapped_column(DateTime, default=now)
    edited: Mapped[bool] = mapped_column(Boolean, default=False)
    room: Mapped[Room] = relationship(Room, lazy="raise")
    author: Mapped[Account] = relationship(Account, lazy="raise")


@perm
async def member(request, room: Room) -> bool:
    async def q(s):
        stmt = select(Membership).where(Membership.room_id == room.id, Membership.user_id == request.user.pk)
        return (await s.execute(stmt)).first() is not None

    return await request.app.backend.run(q)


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
    annotate = {
        "member_count": select(func.count()).select_from(Membership).where(Membership.room_id == Room.id).scalar_subquery()
    }
    presence = True
    live = True

    def scope(self, user):
        member_of = select(Membership.room_id).where(Membership.user_id == user.pk)
        return or_(Room.private.is_(False), Room.owner_id == user.pk, Room.id.in_(member_of))

    async def created(self, obj):
        async def add(s):
            s.add(Membership(room_id=obj.id, user_id=obj.owner_id))

        await self.app.backend.run(add)

    async def join(self, room: Room, user: User):
        async def add(s):
            exists = (await s.execute(select(Membership).where(Membership.room_id == room.id, Membership.user_id == user.pk))).first()
            if not exists:
                s.add(Membership(room_id=room.id, user_id=user.pk))

        await self.app.backend.run(add)
        await self.subscribe(room)
        return {"joined": room.id}

    async def leave(self, room: Room, user: User):
        async def rm(s):
            row = await s.get(Membership, (room.id, user.pk))
            if row:
                await s.delete(row)

        await self.app.backend.run(rm)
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

    def updating(self, obj):
        obj.edited = True

    @action(rate=Rate("5/sec"), changes=False)
    async def typing(self, room: Room, user: User):
        await self.emit(room, "typing", user=user.pk)
