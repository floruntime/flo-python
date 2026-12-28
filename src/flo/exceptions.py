"""Flo SDK Exceptions

Exception classes for Flo client errors.
"""

import asyncio
import contextlib
from collections.abc import Callable

from .types import TABLE_HASH, VERSION, Ran, Reason, StatusCode


class FloError(Exception):
    """Base exception for all Flo errors."""

    pass


class NonRetryableError(FloError):
    """Marks an action error as non-retryable.

    When raised from an action handler, the task will be failed with
    retry=False, so the server will not re-queue it.

    Example:
        raise NonRetryableError("invalid input, will never succeed")
    """

    pass


# =============================================================================
# Connection Errors
# =============================================================================


class NotConnectedError(FloError):
    """Client is not connected to the server."""

    pass


class ConnectionFailedError(FloError):
    """Failed to establish connection to the server."""

    pass


class InvalidEndpointError(FloError):
    """Invalid endpoint format."""

    pass


class InvalidApiKeyError(FloError):
    """``api_key`` or ``FLO_API_KEY`` isn't a Flo key. Nothing was sent, and
    the error doesn't hold the text."""

    def __init__(self) -> None:
        super().__init__(
            "not a Flo key: it is flo_key_ and 80 more letters and digits, "
            "as `flo auth key create` prints it"
        )


class KeyOffLoopbackError(FloError):
    """The client has a key and the server isn't on this machine. The
    connection isn't encrypted, so nothing was sent."""

    def __init__(self, address: str) -> None:
        super().__init__(
            f"the connection to {address} isn't encrypted, so the key would cross the network in "
            "clear; if only trusted hosts can reach that network, pass trusted_network=True or "
            "set FLO_PLAINTEXT_CLIENTS=trusted-network"
        )


class UnexpectedEofError(FloError):
    """Unexpected end of stream while reading from server."""

    pass


class RequestTimeoutError(FloError, asyncio.TimeoutError):
    """The server did not answer a request in time; the connection was dropped."""

    pass


# =============================================================================
# Protocol Errors
# =============================================================================


class ProtocolError(FloError):
    """Base class for protocol-related errors."""

    pass


class InvalidMagicError(ProtocolError):
    """Invalid protocol magic number."""

    pass


class TableMismatchError(ProtocolError):
    """The server was built from another protocol version or op table, so
    neither can read the other. Upgrade the SDK and the server together."""

    def __init__(self, server_version: int, server_table: int) -> None:
        self.server_version = server_version
        self.server_table = server_table
        if server_version != VERSION:
            message = (
                f"server protocol {server_version}, client protocol {VERSION}: upgrade the client"
            )
        else:
            message = (
                f"server table 0x{server_table:016x}, client table 0x{TABLE_HASH:016x}: "
                "upgrade the client"
            )
        super().__init__(message)


class InvalidChecksumError(ProtocolError):
    """A frame's CRC32C checksum didn't match."""

    pass


class PayloadTooLargeError(ProtocolError):
    """Payload exceeds maximum allowed size."""

    pass


class IncompleteResponseError(ProtocolError):
    """Response data is incomplete."""

    pass


# =============================================================================
# Validation Errors
# =============================================================================


class ValidationError(FloError):
    """Base class for validation errors."""

    pass


class NamespaceTooLargeError(ValidationError):
    """Namespace exceeds maximum size (255 bytes)."""

    pass


class KeyTooLargeError(ValidationError):
    """Key exceeds maximum size (64 KB)."""

    pass


class ValueTooLargeError(ValidationError):
    """Value exceeds maximum size (16 MB)."""

    pass


class BlockTooLongError(ValidationError):
    """A blocking wait (block_ms) exceeds 300000 ms (5 minutes)."""

    pass


# =============================================================================
# Server Response Errors
# =============================================================================


class ServerError(FloError):
    """Base class for server-returned errors."""

    status_code: StatusCode
    # Why; Reason.UNCLASSIFIED when the server didn't say.
    reason: Reason = Reason.UNCLASSIFIED
    # Whether the request took effect; unknown unless the server said.
    ran: Ran = Ran.UNKNOWN
    # A shard halted or blocked reading from disk answered, from its state
    # just before the entry it couldn't apply.
    stale: bool = False

    def __init__(self, message: str, status_code: StatusCode):
        super().__init__(message)
        self.status_code = status_code


class NotFoundError(ServerError):
    """Resource not found."""

    def __init__(self, message: str = "Not found"):
        super().__init__(message, StatusCode.NOT_FOUND)


class StaleNotFoundError(NotFoundError):
    """A node answered not found from state it knows may be behind (``stale``
    is True): a halted or read-blocked shard, as of the entry it couldn't
    apply, or a follower that couldn't reach the leader. It may exist: read
    again rather than treat it as gone. kv.get and kv.json_get raise it
    rather than report the key absent; stream.read, ts.read and
    ts.iter_points raise it for the stream or series."""

    stale = True


class NoNamespaceError(ServerError):
    """The namespace the request names doesn't exist. Not a NotFoundError,
    which means a missing key, so a missing namespace never reads as an
    absent key. Also raised for any request whose key has no role on the
    namespace. Never sent again."""

    def __init__(self, message: str = StatusCode.NO_NAMESPACE.message()):
        super().__init__(message, StatusCode.NO_NAMESPACE)


class BadRequestError(ServerError):
    """Invalid request parameters."""

    def __init__(self, message: str = "Bad request"):
        super().__init__(message, StatusCode.BAD_REQUEST)


class ConflictError(ServerError):
    """Conflict (e.g., CAS version mismatch)."""

    def __init__(self, message: str = "Conflict"):
        super().__init__(message, StatusCode.CONFLICT)


class StaleReportError(ConflictError):
    """An action complete, fail or touch for a delivery the run has moved on
    from (reason STALE_REPORT): its lease expired, it was delivered again,
    another worker holds it, or it finished. The message says which. It ran
    nothing, and sending it again is refused the same way."""

    def __init__(self, message: str = "stale report"):
        super().__init__(message)


class UnauthorizedError(ServerError):
    """The request was refused for its key: the server asks for one and the
    client has none (reason NO_KEY), or its key doesn't work there (reason
    BAD_KEY). Never sent again."""

    def __init__(self, message: str = "Unauthorized"):
        super().__init__(message, StatusCode.UNAUTHORIZED)


class ForbiddenError(ServerError):
    """The key's role on the namespace is too low for the request (reason
    ROLE_TOO_LOW). Never sent again."""

    def __init__(self, message: str = StatusCode.FORBIDDEN.message()):
        super().__init__(message, StatusCode.FORBIDDEN)


class OverloadedError(ServerError):
    """Server is overloaded."""

    def __init__(self, message: str = "Server overloaded"):
        super().__init__(message, StatusCode.OVERLOADED)


class QueueFullError(OverloadedError):
    """An enqueue found the queue, or the shard's queues and groups together,
    at their caps (reason QUEUE_FULL); the message names which. It drains as
    messages are completed, so the client retries it like any overloaded refusal
    and raises this once its retries run out."""


class GroupHeldFullError(OverloadedError):
    """A group read took nothing new (reason GROUP_HELD_FULL); the message
    names which cap. At the group's cap (records ready, leased and dead
    together), acks and nacks make room, but dead records stay until the
    group is deleted or a trim of the stream cuts them. At the shard's cap
    (its queues and groups together), this group's own acks free room, as do
    other groups and queues on the shard draining. Reading again won't help
    until then, so the client never retries it; a stream worker logs it and
    backs off."""


class RateLimitedError(ServerError):
    """Request rate limit exceeded."""

    def __init__(self, message: str = "Request rate limit exceeded"):
        super().__init__(message, StatusCode.RATE_LIMITED)


class UnavailableError(ServerError):
    """No leader, or the shard isn't taking writes or is offline. Retryable.

    The message says why; an offline shard stays unavailable until an
    operator acts, so whether and when to retry is the caller's call. With
    reason SHARD_HALTED the shard halted and takes no writes until an
    operator repairs it; the client doesn't retry that one.
    """

    def __init__(self, message: str = StatusCode.UNAVAILABLE.message()):
        super().__init__(message, StatusCode.UNAVAILABLE)


class OutcomePendingError(ServerError):
    """The write committed but hasn't applied: its shard halted at or before
    it (reason SHARD_HALTED, ran UNKNOWN). The message says whether it
    applies when the shard resumes. Never retried: resending it would write
    it twice, or halt again."""

    def __init__(self, message: str = StatusCode.OUTCOME_PENDING.message()):
        super().__init__(message, StatusCode.OUTCOME_PENDING)


class LimitError(ServerError):
    """The node or shard is at one of its limits; ``reason`` names which
    and the message says more. It never ran.

    Sending it again at once won't clear it, so the client doesn't; deleting
    something, or the operator raising the limit, does. Only reasons
    START_RATE and STARTS_BUSY pass in moments: the client retries them, and
    raises this once its retries ran out. For a worker, start() fails with the
    limit error; a limit hit while running is logged and backed off.
    """

    def __init__(self, message: str = StatusCode.LIMIT.message()):
        super().__init__(message, StatusCode.LIMIT)


class InternalServerError(ServerError):
    """Internal server error. Not retryable: the server uses it for a write
    that committed but wasn't applied, which must not be resent."""

    def __init__(self, message: str = "Internal server error"):
        super().__init__(message, StatusCode.INTERNAL_ERROR)


class GenericServerError(ServerError):
    """Generic server error, or a status with no dedicated error type."""

    def __init__(
        self, message: str = "Generic error", status_code: StatusCode = StatusCode.ERROR_GENERIC
    ):
        super().__init__(message, status_code)


def is_connection_error(exc: BaseException) -> bool:
    """Return True if the exception indicates a broken connection.

    Connection errors may be resolved by reconnecting. A timed-out request
    counts: the client drops its connection rather than risk reading the late
    reply as the next answer.
    """
    return isinstance(exc, (UnexpectedEofError, NotConnectedError, RequestTimeoutError, OSError))


def not_found_error(status: StatusCode, data: bytes, stale: bool) -> ServerError:
    """The error a not-found answer raises. On a stale answer, a thing not
    found (reason NOT_FOUND) is a StaleNotFoundError: the node hadn't seen it
    yet, so it may exist."""
    try:
        raise_for_status(status, data)
    except ServerError as e:
        e.stale = stale
        if stale and e.reason == Reason.NOT_FOUND:
            found = StaleNotFoundError(str(e))
            found.reason, found.ran = e.reason, e.ran
            return found
        return e
    raise AssertionError("a not-found answer always raises")  # pragma: no cover


def raise_for_status(status: StatusCode, data: bytes = b"") -> None:
    """Raise appropriate exception for non-OK status codes.

    Args:
        status: The status code from the server response.
        data: Optional response data that may contain error details.

    Raises:
        ServerError: If status is not OK.
    """
    if status == StatusCode.OK:
        return

    # A refusal's body: [reason:u16][ran:u8][message].
    if len(data) < 3:
        raise IncompleteResponseError(f"a refusal body of {len(data)} bytes")
    # A reason or ran this SDK doesn't know decodes as UNKNOWN_<n>.
    reason = Reason(int.from_bytes(data[0:2], "little"))
    ran = Ran(data[2])
    message = status.message()
    if len(data) > 3:
        with contextlib.suppress(UnicodeDecodeError, ValueError):
            message = data[3:].decode("utf-8")
    error = _error_for(status, message)
    if status == StatusCode.CONFLICT and reason == Reason.STALE_REPORT:
        error = StaleReportError(message)
    elif status == StatusCode.OVERLOADED and reason == Reason.QUEUE_FULL:
        error = QueueFullError(message)
    elif status == StatusCode.OVERLOADED and reason == Reason.GROUP_HELD_FULL:
        error = GroupHeldFullError(message)
    error.reason = reason
    error.ran = ran
    raise error


def _error_for(status: StatusCode, message: str) -> ServerError:

    error_map: dict[StatusCode, Callable[[str], ServerError]] = {
        StatusCode.NOT_FOUND: NotFoundError,
        StatusCode.NO_NAMESPACE: NoNamespaceError,
        StatusCode.BAD_REQUEST: BadRequestError,
        StatusCode.CONFLICT: ConflictError,
        StatusCode.UNAUTHORIZED: UnauthorizedError,
        StatusCode.FORBIDDEN: ForbiddenError,
        StatusCode.OVERLOADED: OverloadedError,
        StatusCode.UNAVAILABLE: UnavailableError,
        StatusCode.OUTCOME_PENDING: OutcomePendingError,
        StatusCode.RATE_LIMITED: RateLimitedError,
        StatusCode.LIMIT: LimitError,
        StatusCode.INTERNAL_ERROR: InternalServerError,
        StatusCode.ERROR_GENERIC: GenericServerError,
    }

    error_class = error_map.get(status)
    if error_class is not None:
        return error_class(message)
    if status.name not in StatusCode.__members__:
        message = f"Unknown status {int(status)}: {message}"
    return GenericServerError(message, status)
