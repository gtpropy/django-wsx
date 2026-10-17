"""The HTTP API (Django REST Framework). Realtime lives in ws.py; both share rules.py and the models."""

from django.contrib.auth import authenticate, login, logout
from django.db.models import Count
from django.middleware.csrf import get_token
from django.shortcuts import get_object_or_404
from django.utils.decorators import method_decorator
from django.views.decorators.csrf import csrf_protect, ensure_csrf_cookie
from django.views.generic import TemplateView
from rest_framework import generics, permissions, status, viewsets
from rest_framework.decorators import action
from rest_framework.response import Response
from rest_framework.views import APIView

from .models import Message, Room
from .rules import visible_rooms
from .serializers import LoginSerializer, MessageSerializer, RegisterSerializer, RoomSerializer


@method_decorator(ensure_csrf_cookie, name="dispatch")
class Index(TemplateView):
    template_name = "chat/index.html"

    def get_context_data(self, **kw):
        from django.conf import settings

        return super().get_context_data(wsx_url=settings.WSX_PUBLIC_URL, **kw)


def websocket_info(request):
    """`/ws/` is the WebSocket endpoint. The wsx gateway serves it (a reverse proxy routes this path there in
    production, so Django never sees it); a plain HTTP hit that reaches Django gets an explanation."""
    from django.conf import settings
    from django.http import JsonResponse

    return JsonResponse(
        {"detail": "This URL speaks WebSocket (wsx), served by the gateway.", "connect": settings.WSX_PUBLIC_URL},
        status=426,  # (WSGI forbids the Upgrade header RFC 9110 asks for here)
    )


class RoomViewSet(viewsets.ModelViewSet):
    serializer_class = RoomSerializer

    def get_queryset(self):
        return (
            Room.objects.filter(visible_rooms(self.request.user))
            .select_related("owner")
            .annotate(member_count=Count("members", distinct=True))
            .order_by("-id")
        )

    def perform_create(self, serializer):
        room = serializer.save(owner=self.request.user)
        room.members.add(self.request.user)
        room.member_count = 1  # the serializer reads the annotation a queryset would have added

    def _only_owner(self, room):
        if room.owner_id != self.request.user.pk and not self.request.user.is_staff:
            self.permission_denied(self.request, message="Only the owner can change a room.")

    def perform_update(self, serializer):
        self._only_owner(serializer.instance)
        serializer.save()

    def perform_destroy(self, room):
        self._only_owner(room)
        room.delete()

    @action(detail=True, methods=["post"])
    def join(self, request, pk=None):
        room = self.get_object()
        room.members.add(request.user)
        return Response({"joined": room.pk})

    @action(detail=True, methods=["post"])
    def leave(self, request, pk=None):
        room = self.get_object()
        room.members.remove(request.user)
        return Response({"left": room.pk})


class RoomMessages(generics.ListCreateAPIView):
    """`GET/POST /api/rooms/<id>/messages/`. A POST here reaches every open socket in the room live."""

    serializer_class = MessageSerializer

    def get_room(self) -> Room:
        return get_object_or_404(Room.objects.filter(visible_rooms(self.request.user)), pk=self.kwargs["room_pk"])

    def get_queryset(self):
        return Message.objects.filter(room=self.get_room()).select_related("author").order_by("-id")

    def perform_create(self, serializer):
        room = self.get_room()
        if not room.members.filter(pk=self.request.user.pk).exists():
            self.permission_denied(self.request, message="Join the room first.")
        serializer.save(room=room, author=self.request.user)


@method_decorator(csrf_protect, name="dispatch")  # DRF skips CSRF for anonymous callers; login CSRF still matters
class _Session(APIView):
    authentication_classes: list = []
    permission_classes = [permissions.AllowAny]


class Register(_Session):
    def post(self, request):
        s = RegisterSerializer(data=request.data)
        s.is_valid(raise_exception=True)
        user = s.save()
        login(request, user)
        return Response({"username": user.name}, status=status.HTTP_201_CREATED)


class Login(_Session):
    def post(self, request):
        s = LoginSerializer(data=request.data)
        s.is_valid(raise_exception=True)
        user = authenticate(request, **s.validated_data)
        if user is None:
            return Response({"detail": "Wrong name or password."}, status=status.HTTP_400_BAD_REQUEST)
        login(request, user)
        return Response({"username": user.name})


class Logout(APIView):
    def post(self, request):
        logout(request)
        return Response(status=status.HTTP_204_NO_CONTENT)


class Me(APIView):
    """Who am I? Also sets the CSRF cookie the page needs for its first POST."""

    permission_classes = [permissions.AllowAny]

    def get(self, request):
        get_token(request)
        user = request.user if request.user.is_authenticated else None
        return Response({"username": user.name if user else None})
