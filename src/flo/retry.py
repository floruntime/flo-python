"""Retrying requests the server refused without running them."""

import asyncio
import contextlib
import math
import random
from dataclasses import dataclass
from typing import TypeGuard

from .exceptions import ServerError, raise_for_status
from .types import Ran, Reason, StatusCode

_RETRYABLE = (StatusCode.OVERLOADED, StatusCode.UNAVAILABLE)


@dataclass(frozen=True)
class RetryPolicy:
    """How often a request the server refused without running it is sent again.

    Only a refusal whose status is overloaded or unavailable and whose ``ran``
    is ``Ran.NO`` is retried: the server says it never ran, so resending is
    safe for any operation, writes included. Each retry is a new request with
    a new id; the server routes it afresh. Unavailable with reason
    SHARD_HALTED is not retried: the shard takes no writes until an operator
    repairs it. Neither is outcome_pending: that write committed. Nor is
    limit (``LimitError``), which retrying won't clear, except with reason
    START_RATE or STARTS_BUSY, which pass in moments. Nor is
    overloaded with reason GROUP_HELD_FULL (``GroupHeldFullError``): a group
    read takes nothing new until the group or its shard has room. A full
    queue (``QueueFullError``) is retried: it drains as messages are acked.

    Attributes:
        max_attempts: Tries in all, the first included; 1 (or less) turns
            retrying off. Reasons START_RATE, STARTS_BUSY and KEYS_BEHIND pass
            in moments: they are retried for 5 seconds, or the client's
            timeout if shorter, whatever the number of tries.
        initial_backoff_ms: Ceiling of the first wait, in milliseconds; each
            later ceiling doubles, up to ``max_backoff_ms``. Each wait is
            uniform in [0, ceiling].
        max_backoff_ms: Largest ceiling, in milliseconds.

    A negative or non-finite ``initial_backoff_ms`` counts as 0; a
    ``max_backoff_ms`` that is non-finite or below ``initial_backoff_ms``
    counts as ``initial_backoff_ms``; a non-finite ``max_attempts`` counts
    as 1, and a fractional one is truncated.
    """

    max_attempts: int = 4
    initial_backoff_ms: float = 50
    max_backoff_ms: float = 1000

    def __post_init__(self) -> None:
        # A negative or non-finite bound would reach random.uniform or
        # asyncio.sleep (where nan and inf never return), a max below the
        # initial would make the ceiling jump down after the first wait, and
        # a nan attempt count would never be reached.
        initial = _finite_or(self.initial_backoff_ms, 0.0)
        initial = max(initial, 0.0)
        top = max(_finite_or(self.max_backoff_ms, initial), initial)
        attempts = self.max_attempts
        attempts = int(attempts) if math.isfinite(attempts) else 1
        object.__setattr__(self, "initial_backoff_ms", initial)
        object.__setattr__(self, "max_backoff_ms", top)
        object.__setattr__(self, "max_attempts", attempts)


def _finite_or(v: float, default: float) -> float:
    return v if math.isfinite(v) else default


# The default waits at most about 350 ms in all before giving back the refusal.
DEFAULT_RETRY_POLICY = RetryPolicy()


def _refused_unrun(status: StatusCode, data: bytes) -> bool:
    """Whether a response is a refusal the server says it didn't run, of a
    kind worth sending again. A refusal whose body doesn't say whether it ran
    is not retried."""
    if status not in _RETRYABLE and status != StatusCode.LIMIT:
        return False
    try:
        raise_for_status(status, data)
    except ServerError as e:
        return is_refused_unrun(e)
    except Exception:
        return False
    return False


def _passes_soon(data: bytes) -> bool:
    """Whether a refusal, by its body, is of a kind that passes in moments,
    with nothing for anyone to do."""
    return int.from_bytes(data[:2], "little") in (
        Reason.START_RATE,
        Reason.STARTS_BUSY,
        Reason.KEYS_BEHIND,
    )


def is_refused_unrun(exc: BaseException) -> bool:
    """Whether exc is a refusal the server says it didn't run, of a kind worth
    trying again soon. Not a halted shard's: it takes no writes until an
    operator repairs it (see is_shard_halted). Nor a full group's (see
    is_group_held_full). Of the limits, only the two on starting
    runs pass by themselves."""
    if is_limit(exc):
        return exc.ran == Ran.NO and exc.reason in (
            Reason.START_RATE,
            Reason.STARTS_BUSY,
        )
    return (
        isinstance(exc, ServerError)
        and exc.status_code in _RETRYABLE
        and exc.ran == Ran.NO
        and exc.reason not in (Reason.SHARD_HALTED, Reason.GROUP_HELD_FULL)
    )


def _is_overloaded_unrun(exc: BaseException) -> bool:
    """Whether exc is a worker result refused overloaded and not run, so the
    same result can go again. Not unavailable: a shard that halted while
    proposing one answers it that way and stays so until an operator repairs
    it. Nor a full group's (see is_group_held_full): that is a read's refusal."""
    return (
        isinstance(exc, ServerError)
        and exc.status_code == StatusCode.OVERLOADED
        and exc.ran == Ran.NO
        and exc.reason != Reason.GROUP_HELD_FULL
    )


def is_group_held_full(exc: BaseException) -> bool:
    """Whether exc is a group read that took nothing new because the group
    (records out and dead together) or its shard's queues and groups are at
    their caps. Never retried by the client: reading again won't help until
    room is made. A stream worker logs it once and backs off."""
    return (
        isinstance(exc, ServerError)
        and exc.status_code == StatusCode.OVERLOADED
        and exc.reason == Reason.GROUP_HELD_FULL
    )


def is_shard_halted(exc: BaseException) -> bool:
    """Whether exc is a write a halted shard refused without running it: it
    takes no writes until an operator repairs it, and asking again then is
    safe. Not outcome_pending (same reason): that write committed, and
    resending it would write it twice or halt the shard again."""
    return (
        isinstance(exc, ServerError)
        and exc.status_code == StatusCode.UNAVAILABLE
        and exc.ran == Ran.NO
        and exc.reason == Reason.SHARD_HALTED
    )


def is_limit(exc: BaseException) -> TypeGuard[ServerError]:
    """Whether exc is a limit refusal: the node or shard is at one of its
    limits. Retrying won't clear it, so the client does so only for the start
    rate; a worker loop backs off until something is deleted."""
    return isinstance(exc, ServerError) and exc.status_code == StatusCode.LIMIT


class _Backoff:
    """A capped, doubling, fully jittered wait, in seconds."""

    def __init__(self, initial_s: float, max_s: float) -> None:
        self._initial = max(initial_s, 0.0)
        self._max = max(max_s, self._initial)
        self._ceiling = 0.0

    def next(self) -> float:
        """The next wait; doubles the ceiling for the one after."""
        if self._ceiling == 0:
            self._ceiling = self._initial
        d = random.uniform(0, self._ceiling)
        self._ceiling = min(self._ceiling * 2, self._max)
        return d

    def reset(self) -> None:
        """Start the waits again from the initial ceiling."""
        self._ceiling = 0.0


def _policy_backoff(policy: RetryPolicy) -> _Backoff:
    return _Backoff(policy.initial_backoff_ms / 1000.0, policy.max_backoff_ms / 1000.0)


# Worker poll loops wait this way after a failed poll, and start again from
# the bottom after a poll that succeeds.
_WORKER_INITIAL_BACKOFF_S = 0.1
_WORKER_MAX_BACKOFF_S = 5.0
# A halted shard stays halted until an operator repairs it, a limit holds
# until something is deleted, and a full group until its consumers ack or
# nack, so a worker asks again less often; it resumes on its own once it clears.
_HALTED_MAX_BACKOFF_S = 30.0


def _worker_backoff() -> _Backoff:
    return _Backoff(_WORKER_INITIAL_BACKOFF_S, _WORKER_MAX_BACKOFF_S)


def _halted_backoff() -> _Backoff:
    return _Backoff(_WORKER_INITIAL_BACKOFF_S, _HALTED_MAX_BACKOFF_S)


async def _sleep_unless_stopped(stop: asyncio.Event, seconds: float) -> None:
    """Wait seconds, or until stop is set."""
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(stop.wait(), timeout=seconds)
