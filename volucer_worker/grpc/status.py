"""The gRPC status codes, and the exception that carries one out of a handler.

A gRPC outcome is not an HTTP status: it travels in the trailer section, after the body, because
a streaming reply has to be able to send headers before its outcome exists. So a handler says what
happened by naming a status, and the server moves it to where a client reads it.

The numbers are gRPC's, and they are constants rather than an ``enum`` because they are wire
values: a handler passes one to :class:`~volucer_worker.grpc.GrpcResponse` and a client compares
it against the number it received.
"""

from __future__ import annotations

OK = 0
CANCELLED = 1
UNKNOWN = 2
INVALID_ARGUMENT = 3
DEADLINE_EXCEEDED = 4
NOT_FOUND = 5
ALREADY_EXISTS = 6
PERMISSION_DENIED = 7
RESOURCE_EXHAUSTED = 8
FAILED_PRECONDITION = 9
ABORTED = 10
OUT_OF_RANGE = 11
UNIMPLEMENTED = 12
INTERNAL = 13
UNAVAILABLE = 14
DATA_LOSS = 15
UNAUTHENTICATED = 16

NAMES = {
    OK: "OK",
    CANCELLED: "CANCELLED",
    UNKNOWN: "UNKNOWN",
    INVALID_ARGUMENT: "INVALID_ARGUMENT",
    DEADLINE_EXCEEDED: "DEADLINE_EXCEEDED",
    NOT_FOUND: "NOT_FOUND",
    ALREADY_EXISTS: "ALREADY_EXISTS",
    PERMISSION_DENIED: "PERMISSION_DENIED",
    RESOURCE_EXHAUSTED: "RESOURCE_EXHAUSTED",
    FAILED_PRECONDITION: "FAILED_PRECONDITION",
    ABORTED: "ABORTED",
    OUT_OF_RANGE: "OUT_OF_RANGE",
    UNIMPLEMENTED: "UNIMPLEMENTED",
    INTERNAL: "INTERNAL",
    UNAVAILABLE: "UNAVAILABLE",
    DATA_LOSS: "DATA_LOSS",
    UNAUTHENTICATED: "UNAUTHENTICATED",
}


class GrpcStatusException(Exception):
    """Raise from a gRPC method to choose the status code the client receives.

    The whole point of the exception is the status code: Volucer carries the outcome out of the
    application as a ``grpc-status`` header and moves it into the response trailers, so an
    exception is how a handler says "this call failed, and here is the code the client should
    see". Any other exception is reported as :data:`INTERNAL`, because a failure the application
    could not describe is exactly what that code means.

    ::

        from volucer_worker import grpc

        class Greeter:
            def hello(self, ctx, request):
                if request.name == "":
                    raise grpc.GrpcStatusException.invalid_argument("a name is required")
                return HelloReply(message=f"Hello {request.name}")
    """

    __slots__ = ("status",)

    def __init__(self, message: str = "", status: int = INTERNAL) -> None:
        super().__init__(message)
        self.status = status

    @property
    def status_name(self) -> str:
        return NAMES.get(self.status, "")

    @classmethod
    def cancelled(cls, message: str = "Cancelled") -> "GrpcStatusException":
        return cls(message, CANCELLED)

    @classmethod
    def unknown(cls, message: str = "Unknown") -> "GrpcStatusException":
        return cls(message, UNKNOWN)

    @classmethod
    def invalid_argument(cls, message: str = "Invalid Argument") -> "GrpcStatusException":
        return cls(message, INVALID_ARGUMENT)

    @classmethod
    def deadline_exceeded(cls, message: str = "Deadline Exceeded") -> "GrpcStatusException":
        return cls(message, DEADLINE_EXCEEDED)

    @classmethod
    def not_found(cls, message: str = "Not Found") -> "GrpcStatusException":
        return cls(message, NOT_FOUND)

    @classmethod
    def already_exists(cls, message: str = "Already Exists") -> "GrpcStatusException":
        return cls(message, ALREADY_EXISTS)

    @classmethod
    def permission_denied(cls, message: str = "Permission Denied") -> "GrpcStatusException":
        return cls(message, PERMISSION_DENIED)

    @classmethod
    def resource_exhausted(cls, message: str = "Resource Exhausted") -> "GrpcStatusException":
        return cls(message, RESOURCE_EXHAUSTED)

    @classmethod
    def failed_precondition(cls, message: str = "Failed Precondition") -> "GrpcStatusException":
        return cls(message, FAILED_PRECONDITION)

    @classmethod
    def aborted(cls, message: str = "Aborted") -> "GrpcStatusException":
        return cls(message, ABORTED)

    @classmethod
    def out_of_range(cls, message: str = "Out of Range") -> "GrpcStatusException":
        return cls(message, OUT_OF_RANGE)

    @classmethod
    def unimplemented(cls, message: str = "Unimplemented") -> "GrpcStatusException":
        return cls(message, UNIMPLEMENTED)

    @classmethod
    def internal(cls, message: str = "Internal") -> "GrpcStatusException":
        return cls(message, INTERNAL)

    @classmethod
    def unavailable(cls, message: str = "Unavailable") -> "GrpcStatusException":
        return cls(message, UNAVAILABLE)

    @classmethod
    def data_loss(cls, message: str = "Data Loss") -> "GrpcStatusException":
        return cls(message, DATA_LOSS)

    @classmethod
    def unauthenticated(cls, message: str = "Unauthenticated") -> "GrpcStatusException":
        return cls(message, UNAUTHENTICATED)
