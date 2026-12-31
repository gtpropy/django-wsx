"""Business rules written once and used by both halves: the DRF views and the wsx resources."""

from django.db.models import Q

from .models import Room


def visible_rooms(user) -> Q:
    """Public rooms, plus private ones the user owns or belongs to."""
    member_of = Room.members.through.objects.filter(user_id=user.pk).values("room_id")
    return Q(private=False) | Q(owner_id=user.pk) | Q(pk__in=member_of)


def clean_text(value: str) -> str:
    value = value.strip()
    if not 1 <= len(value) <= 2000:
        raise ValueError("1-2000 characters")
    return value
