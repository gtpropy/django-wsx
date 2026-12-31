from django.conf import settings
from django.contrib.auth import get_user_model
from django.db import models

# The chat example reads `user.name`; give the stock auth.User that read-only property.
_User = get_user_model()
if not hasattr(_User, "name"):
    _User.name = property(lambda self: self.username)


class Room(models.Model):
    name = models.CharField(max_length=50)
    private = models.BooleanField(default=False)
    owner = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE, related_name="+")
    members = models.ManyToManyField(settings.AUTH_USER_MODEL, related_name="rooms")
    created = models.DateTimeField(auto_now_add=True)

    class Meta:
        app_label = "django_chat"


class Message(models.Model):
    room = models.ForeignKey(Room, models.CASCADE, related_name="messages")
    author = models.ForeignKey(settings.AUTH_USER_MODEL, models.CASCADE, related_name="+")
    text = models.TextField()
    created = models.DateTimeField(auto_now_add=True)
    edited = models.BooleanField(default=False)

    class Meta:
        app_label = "django_chat"
