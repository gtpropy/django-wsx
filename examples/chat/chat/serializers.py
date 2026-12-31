from django.contrib.auth import get_user_model
from rest_framework import serializers

from .models import Message, Room
from .rules import clean_text

User = get_user_model()


class RoomSerializer(serializers.ModelSerializer):
    owner = serializers.CharField(source="owner.name", read_only=True)
    member_count = serializers.IntegerField(read_only=True)

    class Meta:
        model = Room
        fields = ["id", "name", "private", "owner", "member_count", "created"]


class MessageSerializer(serializers.ModelSerializer):
    author = serializers.CharField(source="author.name", read_only=True)

    class Meta:
        model = Message
        fields = ["id", "author", "text", "created", "edited"]
        read_only_fields = ["edited"]

    def validate_text(self, value: str) -> str:
        try:
            return clean_text(value)
        except ValueError as e:
            raise serializers.ValidationError(str(e)) from e


class CredentialsSerializer(serializers.Serializer):
    username = serializers.CharField(max_length=150)
    password = serializers.CharField(write_only=True, trim_whitespace=False)

    def validate_password(self, value: str) -> str:
        from django.contrib.auth.password_validation import validate_password

        validate_password(value)
        return value


class LoginSerializer(CredentialsSerializer):
    def validate_password(self, value: str) -> str:  # do not apply strength rules when logging in
        return value


class RegisterSerializer(CredentialsSerializer):
    def validate_username(self, value: str) -> str:
        if User.objects.filter(username__iexact=value).exists():
            raise serializers.ValidationError("That name is taken.")
        return value

    def create(self, data):
        return User.objects.create_user(data["username"], password=data["password"])
