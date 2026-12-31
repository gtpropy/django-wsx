from django.conf import settings
from django.contrib.auth import get_user_model
from django.db import models

# wsx and DRF both show `author.name`; give the stock User a read-only `name` (swap in a custom user if you like).
_User = get_user_model()
if not hasattr(_User, "name"):
    _User.name = property(lambda self: self.username)


class Room(models.Model):
    name = models.CharField(max_length=50)
    private = models.BooleanField(default=False)
    owner = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE, related_name="+")
    members = models.ManyToManyField(settings.AUTH_USER_MODEL, related_name="rooms")
    created = models.DateTimeField(auto_now_add=True)

    def __str__(self) -> str:
        return self.name


class Message(models.Model):
    room = models.ForeignKey(Room, models.CASCADE, related_name="messages")
    author = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE, related_name="+")
    text = models.TextField()
    created = models.DateTimeField(auto_now_add=True)
    edited = models.BooleanField(default=False)

    class Meta:
        ordering = ["-id"]
