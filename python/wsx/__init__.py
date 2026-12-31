"""wsx: DRF-style realtime for Python (standalone or Django)."""

from __future__ import annotations

from .app import WSX, Group
from .authentication import JWTAuth, StaticTokenAuth, encode_jwt
from .binary import MB, Binary, Upload
from .client import Client, connect
from .conn import Conn
from .errors import (
    APIError,
    Conflict,
    Forbidden,
    Invalid,
    InvalidRequest,
    MethodNotFound,
    NotFound,
    PayloadTooLarge,
    RateLimited,
    ServerError,
    Unauthenticated,
    ValidationError,
    ValidationFailed,
)
from .generics import (
    CreateAPIView,
    DestroyAPIView,
    GenericAPIView,
    ListAPIView,
    ListCreateAPIView,
    RetrieveAPIView,
    RetrieveDestroyAPIView,
    RetrieveUpdateAPIView,
    RetrieveUpdateDestroyAPIView,
    UpdateAPIView,
)
from .inject import Depends, User
from .listing import Cursor
from .mixins import (
    CreateModelMixin,
    DestroyModelMixin,
    ListModelMixin,
    RetrieveModelMixin,
    UpdateModelMixin,
)
from .permissions import Owner, Permission, anyone, authed, owner, perm, staff
from .protocol import Raw, Response
from .remote import RemoteError
from .request import Request
from .resource import Live, Resource, action, computed, validate
from .routers import DefaultRouter, Router, SimpleRouter
from .serializers import ModelSerializer, Serializer
from .throttling import Rate
from .views import APIView
from .viewsets import GenericViewSet, ModelViewSet, ReadOnlyModelViewSet, ViewSet

__version__ = "0.2.0.dev0"

__all__ = [
    "GenericAPIView", "CreateAPIView", "ListAPIView", "RetrieveAPIView", "DestroyAPIView", "UpdateAPIView",
    "ListCreateAPIView", "RetrieveUpdateAPIView", "RetrieveDestroyAPIView", "RetrieveUpdateDestroyAPIView",
    "CreateModelMixin", "ListModelMixin", "RetrieveModelMixin", "UpdateModelMixin", "DestroyModelMixin",
    "GenericViewSet", "ModelViewSet", "ReadOnlyModelViewSet", "ViewSet", "Router", "SimpleRouter", "DefaultRouter",
    "ModelSerializer", "Serializer", "RemoteError", "Client", "connect",
    "WSX", "Group", "Resource", "APIView", "Cursor", "Live", "action", "computed", "validate",
    "Conn", "Request", "Response", "Raw", "Depends", "User", "Upload", "Binary", "MB",
    "Permission", "Owner", "anyone", "authed", "staff", "owner", "perm", "Rate",
    "JWTAuth", "StaticTokenAuth", "encode_jwt",
    "APIError", "Conflict", "Forbidden", "Invalid", "InvalidRequest", "MethodNotFound", "NotFound",
    "PayloadTooLarge", "RateLimited", "ServerError", "Unauthenticated", "ValidationError",
    "ValidationFailed",
]
