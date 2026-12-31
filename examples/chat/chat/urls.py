from django.urls import include, path
from rest_framework.routers import DefaultRouter

from . import views

router = DefaultRouter()
router.register("rooms", views.RoomViewSet, basename="room")

urlpatterns = [
    path("", views.Index.as_view()),
    path("ws/", views.websocket_info, name="websocket"),  # the realtime endpoint; see views.websocket_info
    path("api/", include(router.urls)),
    path("api/rooms/<int:room_pk>/messages/", views.RoomMessages.as_view(), name="room-messages"),
    path("api/register/", views.Register.as_view()),
    path("api/login/", views.Login.as_view()),
    path("api/logout/", views.Logout.as_view()),
    path("api/me/", views.Me.as_view()),
]
