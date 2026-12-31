from django.contrib import admin

from .models import Message, Room


@admin.register(Room)
class RoomAdmin(admin.ModelAdmin):
    list_display = ["name", "private", "owner", "created"]
    search_fields = ["name"]
    filter_horizontal = ["members"]


@admin.register(Message)
class MessageAdmin(admin.ModelAdmin):
    # Edits made here reach open chat sockets live (signal forwarder in apps.py).
    list_display = ["room", "author", "text", "created", "edited"]
    list_select_related = ["room", "author"]
