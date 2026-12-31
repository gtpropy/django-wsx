"""Error types. Every error has a stable string ``code`` and an HTTP-like ``status``."""

from __future__ import annotations

from typing import Any


class APIError(Exception):
    """Base class for errors that are safe to show to clients."""

    code = "server_error"
    status = 500
    default_message = "Server error"

    def __init__(
        self,
        message: str | None = None,
        *,
        data: Any = None,
        code: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        self.message = message or self.default_message
        super().__init__(self.message)
        self.data = data
        if code is not None:
            self.code = code
        if status is not None:
            self.status = status
        self.retry_after = retry_after

    def to_dict(self) -> dict[str, Any]:
        out: dict[str, Any] = {"code": self.code, "status": self.status, "message": self.message}
        if self.data is not None:
            out["data"] = self.data
        if self.retry_after is not None:
            out["retry_after"] = round(self.retry_after, 3)
        return out


class ParseError(APIError):
    code, status, default_message = "parse_error", 400, "Invalid JSON"


class InvalidRequest(APIError):
    code, status, default_message = "invalid_request", 400, "Invalid request"


class MethodNotFound(APIError):
    code, status, default_message = "method_not_found", 404, "Unknown method"


class Unauthenticated(APIError):
    code, status, default_message = "unauthenticated", 401, "Authentication required"


class Forbidden(APIError):
    code, status, default_message = "forbidden", 403, "Permission denied"


class NotFound(APIError):
    code, status, default_message = "not_found", 404, "Not found"


class Conflict(APIError):
    code, status, default_message = "conflict", 409, "Conflict"


class PayloadTooLarge(APIError):
    code, status, default_message = "payload_too_large", 413, "Payload too large"


class RateLimited(APIError):
    code, status, default_message = "rate_limited", 429, "Too many requests"


class ServerError(APIError):
    code, status, default_message = "server_error", 500, "Server error"


class ValidationFailed(APIError):
    """Carries per-field messages: ``{"fields": {"name": ["too short"]}}``."""

    code, status, default_message = "validation_failed", 422, "Invalid input"

    def __init__(self, fields: dict[str, list[str]] | None = None, message: str | None = None):
        super().__init__(message, data={"fields": fields or {}})
        self.fields = fields or {}


class Invalid(ValueError):
    """Raised inside validators; the serializer turns it into a field error."""


ValidationError = Invalid


class StreamStalled(APIError):
    code, status, default_message = "stream_stalled", 408, "The binary stream stalled"
