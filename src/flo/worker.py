"""Flo High-Level Worker API

Provides ActionWorker for executing actions and StreamWorker for
processing stream records via consumer groups.

Example::

    from flo import FloClient, ActionContext

    async def process_order(ctx: ActionContext) -> bytes:
        order = ctx.json()
        # Process the order...
        return ctx.to_bytes({"status": "completed"})

    async def main():
        async with FloClient("localhost:3000", namespace="myapp") as client:
            worker = client.new_action_worker(concurrency=5)
            worker.register_action("process-order", process_order)
            async with worker:
                await worker.start()
"""

import asyncio
import contextlib
import dataclasses
import functools
import json
import logging
import secrets
import socket
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any

from ._api_key import not_for_this_key
from .client import FloClient
from .exceptions import NonRetryableError, NotFoundError, ServerError, is_connection_error
from .retry import (
    _halted_backoff,
    _is_overloaded_unrun,
    _sleep_unless_stopped,
    _worker_backoff,
    is_group_held_full,
    is_limit,
    is_refused_unrun,
    is_shard_halted,
)
from .types import (
    _DEFAULT_WORKER_BLOCK_MS,
    ActionRegisterOptions,
    ActionType,
    GroupReadResult,
    GroupRecord,
    GroupReportResult,
    Reason,
    StatusCode,
    StreamGroupCreateOptions,
    StreamGroupNackOptions,
    StreamGroupReadOptions,
    StreamID,
    TaskAssignment,
    WorkerAwaitOptions,
    WorkerCompleteOptions,
    WorkerFailOptions,
    WorkerRegisterOptions,
    WorkerStatus,
    WorkerType,
)
from .wire import MAX_GROUP_BATCH, MAX_GROUP_NACK_ERROR, MIN_GROUP_LEASE_MS, _validate_block_ms

logger = logging.getLogger("flo.worker")


class ActionResult:
    """Represents the result of an action with a named outcome.

    Use ``ActionContext.result()`` to create instances.

    Attributes:
        outcome: Named outcome (e.g. "approved", "rejected").
        data: Result data as bytes.
    """

    __slots__ = ("outcome", "data")

    def __init__(self, outcome: str, data: bytes):
        self.outcome = outcome
        self.data = data


# Type alias for action handlers — can return bytes, dict, or ActionResult
ActionHandler = Callable[["ActionContext"], Awaitable[bytes | dict[str, Any] | ActionResult]]


class _EmptyPollBackoff:
    """Paces a poll loop whose blocking reads come back empty early.

    A blocking read can come back empty early for two reasons that look the
    same on the wire. The server may have no room to park it (re-polling at
    once would spin), or an append woke it so the consumer re-reads. A full
    server answers within a round trip, so only answers under
    min(250 ms, block_ms/2) count as early. Even then, one may be an append
    wake, so the first in a row is re-polled at once.
    """

    _EARLY_S = 0.25
    _FIRST_S = 0.05
    _MAX_S = 1.0

    def __init__(self, block_ms: int, stop: asyncio.Event) -> None:
        self._early_s = min(self._EARLY_S, block_ms / 2000.0)
        self._stop = stop
        self._streak = 0

    def reset(self) -> None:
        self._streak = 0

    def _next_pause(self, elapsed_s: float) -> float:
        if elapsed_s >= self._early_s:
            self._streak = 0
            return 0.0
        self._streak += 1
        if self._streak == 1:
            return 0.0
        # The exponent is capped: the float power overflows on a long streak,
        # and the pause reaches _MAX_S long before the cap.
        return min(self._FIRST_S * 2.0 ** min(self._streak - 2, 16), self._MAX_S)

    async def empty(self, elapsed_s: float) -> None:
        pause = self._next_pause(elapsed_s)
        if pause:
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=pause)


# A result (complete, fail, ack, nack) is sent at most this many times. Past
# that it is dropped: the lease or ack timeout runs out on the server and the
# task or record is delivered again, so delivery stays at-least-once.
_RESULT_SENDS = 3

# A result to send: the op name, the send on a given client, and whether the
# handler was cancelled.
_Report = tuple[str, Callable[[FloClient], Awaitable[None]], bool]

# How long a stopping or draining worker keeps reconnecting to resend a lost
# result, so neither can hang on a server that is gone.
_STOP_RECONNECT_S = 2.0

# auto_touch never touches more often than this, whatever the lease.
_MIN_TOUCH_INTERVAL_MS = 100

# The longest error a fail carries; the server refuses more.
_MAX_FAIL_ERROR = 65_535

# How often a worker heartbeats. The server refuses work to a worker silent
# past its heartbeat timeout (90 s by default) and later removes it.
_HEARTBEAT_INTERVAL_S = 30.0

# How often a draining worker tries again to tell the server, and how long a
# reconnect for that notice, or for deregistering, may take: neither may hold
# up the end of a run.
_DRAIN_NOTICE_INTERVAL_S = 1.0


async def _cancel(task: "asyncio.Future[Any]") -> None:
    """Cancel `task` and wait for it to end. The cancel is sent again until
    it lands: before Python 3.12, asyncio.wait_for swallows a cancel that
    arrives as its inner call finishes, as a refused dial does at once, and
    the task would carry on (a reconnect, for up to 5 minutes)."""
    while not task.done():
        task.cancel()
        await asyncio.wait({task}, timeout=0.05)
    if not task.cancelled():
        task.exception()  # retrieved: it finished or failed as it was cancelled


async def _settle(run: "asyncio.Future[Any]", timeout: float | None) -> None:
    """Wait up to `timeout` for a cancelled handler run to end, retrieving
    its outcome. Not `suppress(BaseException)` around `await run`: that also
    swallows a cancel aimed at this task, which must propagate."""
    if not run.done():
        await asyncio.wait({run}, timeout=timeout)
    if run.done() and not run.cancelled():
        run.exception()


def _lost(e: BaseException) -> bool:
    """Whether a request failed for want of a connection, not by refusal."""
    return is_connection_error(e) or isinstance(e, asyncio.TimeoutError)


async def _unless_set(event: asyncio.Event, work: Awaitable[None]) -> bool:
    """Run `work` unless `event` is set first, which cancels it. True if it
    finished; its error is raised."""
    task = asyncio.ensure_future(work)
    waiter = asyncio.ensure_future(event.wait())
    try:
        await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        waiter.cancel()
    if not task.done():
        await _cancel(task)
        return False
    task.result()
    return True


async def _acquire_unless_set(sem: asyncio.Semaphore, event: asyncio.Event) -> bool:
    """Take a slot of `sem` unless `event` is set first. True if taken."""
    if event.is_set():
        return False
    acquire = asyncio.ensure_future(sem.acquire())
    waiter = asyncio.ensure_future(event.wait())
    try:
        await asyncio.wait({acquire, waiter}, return_when=asyncio.FIRST_COMPLETED)
    finally:
        waiter.cancel()
    if acquire.done() and not acquire.cancelled():
        if event.is_set():
            sem.release()
            return False
        return True
    acquire.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await acquire
    # It may have taken the slot as it was cancelled.
    if acquire.done() and not acquire.cancelled():
        sem.release()
    return False


class _RegisteredWorker:
    """What both workers share: a place in the server's worker registry,
    kept by heartbeats, and the end of a run by drain or stop.

    A drain (drain(), a DRAINING heartbeat, or an await refused as draining)
    stops new work while running handlers finish, heartbeats going on. A
    drain started on the server answers a held action await at once but not
    a held stream read, so a stream worker learns of it from its next
    heartbeat (_HEARTBEAT_INTERVAL_S); either way the worker then interrupts its own poll. The
    server is told at once, and again after any re-registration, which marks
    a worker active. stop() ends polling too, without telling the server.
    Both are cleared when start() returns, not when it begins, so one that
    lands before or during startup still ends that run.
    """

    _client: FloClient | None
    _tasks: set[asyncio.Task[None]]

    def _init_run_state(self) -> None:
        self._stop_event = asyncio.Event()
        self._drain_event = asyncio.Event()
        # Set by stop() or a drain: the poll loop leaves, and its pauses and
        # reconnects end.
        self._leave_event = asyncio.Event()
        self._notice_due = False
        self._heartbeat_task: asyncio.Task[None] | None = None
        # Clear while start() runs: close() waits on it.
        self._run_ended = asyncio.Event()
        self._run_ended.set()

    @property
    def _worker_id(self) -> str:
        raise NotImplementedError

    def _control(self) -> FloClient | None:
        """The connection heartbeats, drain notices and the deregister ride:
        not the poll connection, held up to block_ms by a blocking read."""
        raise NotImplementedError

    def _control_generation(self) -> int:
        raise NotImplementedError

    async def _reconnect_control(self, failed_generation: int | None = None) -> None:
        raise NotImplementedError

    async def _register(self, client: FloClient) -> None:
        raise NotImplementedError

    async def _while_blocked(self, what: str, call: Callable[[], Awaitable[object]]) -> bool:
        """Run call, asking again while the shard is halted (it resumes once
        an operator repairs it), and after a refusal that didn't run or a lost
        connection: the worker comes up by itself once it clears. False if a
        stop or drain ended the wait. Anything else is raised, a limit
        included: the caller of start() decides what to do about one."""
        halted = _halted_backoff()
        failed = _worker_backoff()
        while True:
            try:
                await call()
                return True
            except Exception as e:
                if is_shard_halted(e):
                    d = halted.next()
                    logger.warning(f"{what} refused, shard halted: {e}; retrying in {d:.3f}s")
                elif is_refused_unrun(e):
                    d = failed.next()
                    logger.warning(f"{what} refused: {e}; retrying in {d:.3f}s")
                elif _lost(e):
                    d = failed.next()
                    logger.warning(f"{what} lost: {e!r}; reconnecting")
                    with contextlib.suppress(Exception):
                        await self._reconnect_control(self._control_generation())
                else:
                    raise
                await _sleep_unless_stopped(self._leave_event, d)
                if self._leave_event.is_set():
                    return False

    def _load(self) -> int:
        """The handlers running: the load heartbeats report."""
        raise NotImplementedError

    def drain(self) -> None:
        """Stop taking work and let the running handlers finish; start()
        then returns. The server is told, so it assigns this worker nothing
        more, and heartbeats go on meanwhile. A blocking await or read is
        interrupted, so the worker leaves it at once rather than after
        block_ms. A drain before start() ends that run once it has
        registered."""
        logger.info("Draining worker...")
        self._begin_drain()

    def _begin_drain(self) -> None:
        if not self._drain_event.is_set():
            self._notice_due = True
        self._drain_event.set()
        self._leave_event.set()
        # Unblock a long poll, as stop() does.
        if self._client is not None:
            self._client.interrupt()

    def _signal_stop(self) -> None:
        self._stop_event.set()
        self._leave_event.set()
        # Only the poll connection is interrupted: the other still has to
        # carry the results of the handlers that are finishing.
        if self._client is not None:
            self._client.interrupt()

    def _end_run(self) -> None:
        self._stop_event.clear()
        self._drain_event.clear()
        self._leave_event.clear()
        self._notice_due = False

    async def _await_run(self, timeout: float) -> None:
        """Wait up to `timeout` seconds for a running start() to return, so
        the outcomes of its running handlers are sent before the caller
        closes the connections they go on."""
        if self._run_ended.is_set():
            return
        waiter = asyncio.ensure_future(self._run_ended.wait())
        try:
            done, _ = await asyncio.wait({waiter}, timeout=timeout)
        finally:
            waiter.cancel()
        if not done:
            logger.warning(
                f"Worker run didn't end within {timeout}s of close(); closing its connections"
            )

    async def _heartbeat(self) -> None:
        """Send one heartbeat, registering again if the server removed this
        worker: unregistered, it would go on taking work the server can't
        see it holding. A DRAINING answer drains it."""
        client = self._control()
        assert client is not None
        load = self._load()
        seen = self._control_generation()
        try:
            status = await client.worker.heartbeat(self._worker_id, current_load=load)
        except NotFoundError:
            logger.warning("Worker was removed by the server; registering again")
            # Only worker.register: the server keeps it in memory, not in the
            # log, so it can't come back outcome_pending or halt a shard, and
            # sending it again is safe. action.register, a logged write, is
            # sent only from start().
            await self._register(client)
            if self._drain_event.is_set():
                self._notice_due = True
            return
        except Exception as e:
            # Nothing else reconnects this connection for an idle worker, which
            # would then miss every heartbeat and be refused work for good.
            if _lost(e):
                with contextlib.suppress(Exception):
                    await self._reconnect_control(seen)
            raise
        if status == WorkerStatus.DRAINING and not self._drain_event.is_set():
            logger.info("The server drained this worker; finishing its running work")
            self._begin_drain()
        logger.debug(f"Heartbeat sent (load={load})")

    async def _heartbeat_loop(self) -> None:
        """Heartbeat until cancelled at the end of the run, after the last
        handler, so a draining or stopping worker's handlers still count as
        alive."""
        while True:
            await asyncio.sleep(_HEARTBEAT_INTERVAL_S)
            try:
                await self._heartbeat()
            except Exception as e:
                logger.warning(f"Heartbeat failed: {e}")

    def _start_heartbeats(self) -> None:
        self._heartbeat_task = asyncio.create_task(self._heartbeat_loop())

    async def _stop_heartbeats(self) -> None:
        if self._heartbeat_task is not None:
            self._heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._heartbeat_task
            self._heartbeat_task = None

    async def _finish_drain(self) -> None:
        """Wait for the running handlers, keeping the server told of the
        drain. A notice that can't be sent is tried again every
        _DRAIN_NOTICE_INTERVAL_S while handlers run; an idle worker tries
        once. A stop ends the wait; start() still waits for the handlers."""
        while True:
            if self._notice_due:
                await self._send_drain_notice()
            pending = set(self._tasks)
            if not pending or self._stop_event.is_set():
                return
            stopped = asyncio.ensure_future(self._stop_event.wait())
            try:
                await asyncio.wait(
                    pending | {stopped},
                    timeout=_DRAIN_NOTICE_INTERVAL_S,
                    return_when=asyncio.FIRST_COMPLETED,
                )
            finally:
                stopped.cancel()

    async def _send_drain_notice(self) -> None:
        client = self._control()
        assert client is not None
        seen = self._control_generation()
        try:
            await client.worker.drain(self._worker_id)
            self._notice_due = False
        except Exception as e:
            if not _lost(e):
                logger.warning(f"Drain notice refused: {e}")
                self._notice_due = False
                return
            logger.warning(f"Drain notice lost: {e}; trying again")
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self._reconnect_control(seen), _DRAIN_NOTICE_INTERVAL_S)

    async def _on_control_once(
        self, what: str, send: Callable[[FloClient], Awaitable[None]]
    ) -> None:
        """Send a closing request (deregister), reconnecting the
        control connection once if it is down; never raises."""
        client = self._control()
        if client is None:
            return
        seen = self._control_generation()
        try:
            await send(client)
            return
        except Exception as e:
            if not _lost(e):
                logger.warning(f"{what} refused: {e}")
                return
        try:
            await asyncio.wait_for(self._reconnect_control(seen), _DRAIN_NOTICE_INTERVAL_S)
            await send(client)
        except Exception as e:
            logger.warning(f"{what} failed: {e}")


class _LimitNotice:
    """Logs a limit or full-group refusal once per reason while it lasts: a
    loop backing off from one would otherwise log it on every try. A success
    resets it."""

    def __init__(self) -> None:
        self._seen: set[int] = set()

    def note(self, what: str, e: BaseException) -> None:
        assert isinstance(e, ServerError)
        if e.reason in self._seen:
            return
        self._seen.add(e.reason)
        if is_group_held_full(e):
            logger.error(
                f"{what} refused: the group, or its shard, is full: {e}. Backing off "
                "until room is made: acks and nacks, dead records removed (group "
                "deleted or stream trimmed), or for the shard, others draining"
            )
            return
        logger.error(
            f"{what} refused: at a limit ({e.reason.name}): {e}. "
            "Backing off until something is deleted"
        )

    def reset(self) -> None:
        self._seen.clear()


def _nack_error(message: str) -> str:
    """A handler's error, cut to what a nack carries, on a character boundary."""
    raw = message.encode("utf-8")[:MAX_GROUP_NACK_ERROR]
    return raw.decode("utf-8", errors="ignore")


async def _touch_loop(
    interval_s: float,
    arrived: float | None,
    stop: asyncio.Event,
    touch: Callable[[], Awaitable[bool]],
    latest: Callable[[], float] | None = None,
) -> None:
    """Call touch every interval_s, counted from arrived (the loop time the
    lease began) or now, until stop is set or touch returns False. With
    latest, a touch goes no later than the loop time it gives, and no sooner
    than _MIN_TOUCH_INTERVAL_MS after the one before."""
    loop = asyncio.get_running_loop()
    due = (loop.time() if arrived is None else arrived) + interval_s
    floor = _MIN_TOUCH_INTERVAL_MS / 1000
    last = loop.time()
    while True:
        if latest is not None:
            due = min(due, max(latest(), last + floor))
        # Checked first: a wait_for with no time left times out before the
        # wait it wraps has run, however long stop has been set.
        if stop.is_set():
            return
        try:
            await asyncio.wait_for(stop.wait(), max(due - loop.time(), 0.0))
            return
        except asyncio.TimeoutError:
            pass
        # A touch that ran long skips the times it missed.
        last = loop.time()
        while due <= last:
            due += interval_s
        if not await touch():
            return


def _touch_pace(lease_ms: int) -> float:
    """How often (in seconds) to touch a task with lease_ms: every sixth of
    the lease, at least _MIN_TOUCH_INTERVAL_MS apart. A touch extends only
    once half the lease or less is left, so two can be lost in a row with a
    sixth of the lease still to spare."""
    return max(lease_ms / 6, _MIN_TOUCH_INTERVAL_MS) / 1000


def _error_text(message: str) -> bytes:
    """A fail's error, cut to what the server takes, on a character boundary."""
    raw = message.encode("utf-8")
    if len(raw) <= _MAX_FAIL_ERROR:
        return raw
    return raw[:_MAX_FAIL_ERROR].decode("utf-8", errors="ignore").encode("utf-8")


# Touch refusals that mean the run moved on: touching again can't help.
_TOUCH_FINAL = (StatusCode.CONFLICT, StatusCode.NOT_FOUND, StatusCode.BAD_REQUEST)


async def _send_result(
    what: str,
    send: Callable[[], Awaitable[object]],
    generation: Callable[[], int],
    reconnect: Callable[[int], Awaitable[None]],
    stop: asyncio.Event,
) -> bool:
    """Send a result, resending the identical request after a reconnect when
    the connection drops or the request times out.

    A refusal overloaded the server says it didn't run (while the outbox to
    a calling workflow's shard is full, say) is resent with a capped backoff
    until it is taken or answered otherwise; any other refusal is not
    resent: the server read the request and said no. Once the worker is
    leaving (stopping or draining, so neither waits on a server that is gone),
    reconnects and resends get _STOP_RECONNECT_S in all. Nothing here raises;
    a result that can't be sent is logged and dropped.
    """
    loop = asyncio.get_running_loop()
    stop_deadline: float | None = None

    async def reconnect_bounded(seen: int) -> bool:
        """Reconnect; False if the stop allowance ran out first."""
        nonlocal stop_deadline
        task = asyncio.ensure_future(reconnect(seen))
        try:
            if not stop.is_set():
                waiter = asyncio.ensure_future(stop.wait())
                try:
                    await asyncio.wait({task, waiter}, return_when=asyncio.FIRST_COMPLETED)
                finally:
                    waiter.cancel()
            if not task.done():
                if stop_deadline is None:
                    stop_deadline = loop.time() + _STOP_RECONNECT_S
                await asyncio.wait({task}, timeout=max(stop_deadline - loop.time(), 0.0))
        finally:
            if not task.done():
                await _cancel(task)
        if task.cancelled():
            return False
        task.result()
        return True

    refused = _worker_backoff()
    attempt = 0
    while attempt < _RESULT_SENDS:
        seen = generation()
        try:
            await send()
            return True
        except Exception as e:
            if _is_overloaded_unrun(e):
                # Not run, so the same result goes again until it's taken or
                # answered otherwise. Not counted as a lost send. A complete
                # or fail that ends a run a workflow step called is refused
                # so while its end waits for room, and that run's lease
                # doesn't run out meanwhile. An ack's or nack's lease keeps
                # running, so a long overload can hand the records out again.
                if stop.is_set() and stop_deadline is None:
                    stop_deadline = loop.time() + _STOP_RECONNECT_S
                if stop_deadline is not None and loop.time() >= stop_deadline:
                    logger.error(f"Dropped {what}: refused while the worker stops: {e}")
                    return False
                d = refused.next()
                if stop_deadline is not None:
                    d = min(d, max(stop_deadline - loop.time(), 0.0))
                logger.warning(f"{what} refused, not run: {e}; resending in {d:.3f}s")
                if stop_deadline is not None:
                    await asyncio.sleep(d)
                else:
                    # A stop cuts the wait short: the result goes once more
                    # at once, and later waits fit in the stop allowance.
                    await _sleep_unless_stopped(stop, d)
                continue
            attempt += 1
            if not (is_connection_error(e) or isinstance(e, asyncio.TimeoutError)):
                logger.error(f"{what} was refused, not resending: {e}")
                return False
            if attempt == _RESULT_SENDS:
                logger.error(f"Dropped {what} after {_RESULT_SENDS} sends: {e}")
                return False
            if stop.is_set() and stop_deadline is None:
                stop_deadline = loop.time() + _STOP_RECONNECT_S
            if stop_deadline is not None and loop.time() >= stop_deadline:
                logger.error(f"Dropped {what}: connection lost while the worker stops: {e}")
                return False
            logger.warning(
                f"Lost {what} (send {attempt}/{_RESULT_SENDS}): {e}; reconnecting to resend"
            )
            try:
                if not await reconnect_bounded(seen):
                    logger.error(f"Dropped {what}: no connection before the worker stopped")
                    return False
            except Exception as rc_err:
                # The next send fails fast on the closed connection and
                # counts as one of the attempts.
                logger.warning(f"Reconnect to resend {what} failed: {rc_err}")
    return False


def _worker_block_ms(block_ms: int | None) -> int:
    if not block_ms:
        return _DEFAULT_WORKER_BLOCK_MS
    _validate_block_ms(block_ms)
    return block_ms


@dataclass
class ActionWorkerOptions:
    """Configuration for a Flo action worker.

    Endpoint and namespace are inherited from the parent FloClient.
    """

    worker_id: str = ""
    concurrency: int = 10
    action_timeout: float = 300.0  # 5 minutes
    block_ms: int = _DEFAULT_WORKER_BLOCK_MS
    # Touch each task every sixth of its lease while the handler runs, so a
    # long handler isn't taken back and run again elsewhere. A hold is capped
    # at 12 h from its delivery whatever the touches.
    auto_touch: bool = False

    def __post_init__(self) -> None:
        self.block_ms = _worker_block_ms(self.block_ms)


@dataclass
class ActionContext:
    """Context passed to action handlers.

    Provides access to task information and helper methods for
    parsing input and formatting output.
    """

    task: TaskAssignment
    _worker: "ActionWorker" = field(repr=False)
    _cancel_event: asyncio.Event = field(default_factory=asyncio.Event, repr=False)

    @property
    def task_id(self) -> str:
        """The task's id, ``run:deliveries:term:index:action``."""
        return self.task.task_id

    @property
    def run_id(self) -> str:
        return self.task.run

    @property
    def action_name(self) -> str:
        return self.task.action

    @property
    def payload(self) -> bytes:
        return self.task.input

    @property
    def attempt(self) -> int:
        """The run's failures so far, plus one."""
        return self.task.attempt

    @property
    def created_at(self) -> int:
        """When the run was invoked, in Unix ms."""
        return self.task.created_at_ms

    @property
    def namespace(self) -> str:
        return self.task.namespace

    def input(self) -> bytes:
        """Get the raw input bytes."""
        return self.payload

    def json(self) -> Any:
        """Parse input as JSON and return the result."""
        if not self.payload:
            raise ValueError("No input data")
        return json.loads(self.payload.decode("utf-8"))

    def into(self, cls: type) -> Any:
        """Parse input as JSON and instantiate the given class.

        Args:
            cls: A class that accepts keyword arguments matching the JSON structure.

        Returns:
            An instance of the class populated with the JSON data.
        """
        data = self.json()
        if isinstance(data, dict):
            return cls(**data)
        return cls(data)

    @staticmethod
    def to_bytes(value: Any) -> bytes:
        """Serialize a value to JSON bytes."""
        return json.dumps(value).encode("utf-8")

    async def touch(self) -> int:
        """Keep this task: with half its lease or less left, the lease runs a
        full lease from now. Call it at least every half lease from a long
        handler.

        Returns:
            When the lease runs out without another touch, in Unix ms.
        """
        return await self._worker._touch_task(self.task)

    @property
    def cancelled(self) -> bool:
        """Check if the task has been cancelled."""
        return self._cancel_event.is_set()

    async def check_cancelled(self) -> None:
        """Check if cancelled and raise asyncio.CancelledError if so."""
        if self._cancel_event.is_set():
            raise asyncio.CancelledError("Task was cancelled")

    def result(self, outcome: str, value: Any = None) -> ActionResult:
        """Create an ActionResult with a named outcome.

        Args:
            outcome: Named outcome (e.g. "approved", "rejected").
            value: Result value — dict/list is JSON-encoded, bytes passed through.

        Returns:
            ActionResult to return from the handler.
        """
        if isinstance(value, bytes):
            data = value
        elif value is not None:
            data = json.dumps(value).encode("utf-8")
        else:
            data = b""
        return ActionResult(outcome=outcome, data=data)


class ActionWorker(_RegisteredWorker):
    """High-level Flo worker for executing actions.

    Created from a FloClient via ``client.new_action_worker()``.

    Example:
        async with FloClient("localhost:3000", namespace="myapp") as client:
            worker = client.new_action_worker(concurrency=5)

            @worker.action("process-order")
            async def process_order(ctx: ActionContext) -> bytes:
                order = ctx.json()
                return ctx.to_bytes({"status": "completed"})

            await worker.start()
    """

    def __init__(
        self,
        parent_client: "FloClient",
        *,
        worker_id: str | None = None,
        concurrency: int = 10,
        action_timeout: float = 300.0,
        block_ms: int = _DEFAULT_WORKER_BLOCK_MS,
        auto_touch: bool = False,
    ):
        """Initialize a Flo worker from a connected client.

        Args:
            parent_client: The parent FloClient whose endpoint and namespace are used.
            worker_id: Unique worker identifier (auto-generated if not provided).
            concurrency: Maximum number of concurrent actions.
            action_timeout: Timeout for action handlers in seconds.
            block_ms: Long-poll wait per await in milliseconds, at most 300000.
                0 means the 30000 default.
            auto_touch: Touch each task every sixth of its lease while its
                handler runs, counted from its arrival. Off by default: a
                handler that runs past the lease without touching is taken
                back and run again. A hold ends 12 h after its delivery
                whatever the touches.
        """
        self._parent_client = parent_client
        self.config = ActionWorkerOptions(
            worker_id=worker_id or self._generate_worker_id(),
            concurrency=concurrency,
            action_timeout=action_timeout,
            block_ms=block_ms,
            auto_touch=auto_touch,
        )

        self._client: FloClient | None = None
        self._result_client: FloClient | None = None
        # Concurrent results that fail on the same dead connection reconnect
        # it once: the generation tells a waiter someone already did.
        self._result_reconnect_lock = asyncio.Lock()
        self._result_generation = 0
        self._handlers: dict[str, ActionHandler] = {}
        self._action_options: dict[str, ActionRegisterOptions] = {}
        self._running = False
        self._init_run_state()
        self._tasks = set()
        self._semaphore: asyncio.Semaphore | None = None
        self._action_names: list[str] = []
        # The load heartbeats report. Not the semaphore, which also counts the
        # slot an outstanding await holds, nor _tasks, which also counts
        # results still being sent.
        self._running_handlers = 0

    @staticmethod
    def _generate_worker_id() -> str:
        """Generate a unique worker ID."""
        try:
            hostname = socket.gethostname()
        except Exception:
            hostname = "unknown"
        return f"{hostname}-{secrets.token_hex(4)}"

    def action(
        self, name: str, options: ActionRegisterOptions | None = None
    ) -> Callable[[ActionHandler], ActionHandler]:
        """Decorator to register an action handler (see register_action).

        Args:
            name: The action name to register.
            options: The action's timeout, attempts and owner.

        Returns:
            Decorator function.

        Example:
            @worker.action("process-order")
            async def process_order(ctx: ActionContext) -> bytes:
                return ctx.to_bytes({"status": "ok"})
        """

        def decorator(handler: ActionHandler) -> ActionHandler:
            self.register_action(name, handler, options)
            return handler

        return decorator

    def register_action(
        self,
        name: str,
        handler: ActionHandler,
        options: ActionRegisterOptions | None = None,
    ) -> None:
        """Register an action handler.

        The worker registers the action with the server when it starts, with
        exactly these options (when none: the server's 300 s lease and 3
        attempts). Registering replaces the action's settings, so
        workers registering one action with different options leave it with
        whichever registered last. The options' namespace is ignored: the
        action goes in the worker's.

        Args:
            name: The action name.
            handler: Async function that handles the action.
            options: The action's timeout, attempts and owner.

        Raises:
            ValueError: If action is already registered.
        """
        if name in self._handlers:
            raise ValueError(f"Action '{name}' is already registered")
        self._handlers[name] = handler
        self._action_options[name] = dataclasses.replace(
            options or ActionRegisterOptions(), namespace=None
        )
        logger.info(f"Registered action: {name}")

    async def start(self) -> None:
        """Start the worker and process actions until stop(), or a drain
        once its running handlers finish. Either one before or during
        startup ends this run. Running handlers finish and send their results
        before start() returns. It may be called again afterwards.

        Raises:
            ValueError: If no handlers are registered.
            ConnectionError: If connection to server fails.
            LimitError: Registering was refused at a limit (the node's memory
                budget, say). start() fails with the limit error; a limit hit while
                running is logged and backed off.
            UnauthorizedError, ForbiddenError, NoNamespaceError: A request was
                refused for the client's key, its role, or its namespace, also
                while running.
        """
        if not self._handlers:
            raise ValueError("No action handlers registered")

        logger.info(
            f"Starting Flo worker (id={self.config.worker_id}, "
            f"namespace={self._parent_client.namespace}, concurrency={self.config.concurrency})"
        )

        self._running = True
        self._run_ended.clear()
        registered = False
        try:
            # A dedicated connection, with the parent client's endpoint and
            # namespace, for polling.
            worker_timeout_ms = int(self._parent_client._timeout * 1000)
            self._client = FloClient(
                self._parent_client._endpoint,
                namespace=self._parent_client.namespace,
                debug=self._parent_client._debug,
                timeout_ms=worker_timeout_ms,
                retry=self._parent_client._retry,
                api_key=self._parent_client._api_key,
                trusted_network=self._parent_client._trusted_network,
            )
            await self._client.connect()

            # A second connection for results, heartbeats and drain notices.
            # The polling connection holds its lock during blocking Await
            # calls (up to block_ms), so a separate connection prevents
            # contention.
            self._result_client = FloClient(
                self._parent_client._endpoint,
                namespace=self._parent_client.namespace,
                debug=self._parent_client._debug,
                timeout_ms=worker_timeout_ms,
                retry=self._parent_client._retry,
                api_key=self._parent_client._api_key,
                trusted_network=self._parent_client._trusted_network,
            )
            await self._result_client.connect()
            if self._stop_event.is_set():
                return

            # On the result connection: a stop or drain during startup cuts
            # the poll one.
            action_names = list(self._handlers.keys())
            self._action_names = action_names
            results = self._result_client
            for action_name in action_names:
                opts = self._action_options[action_name]
                if not await self._while_blocked(
                    f"Registering action {action_name}",
                    functools.partial(results.action.register, action_name, ActionType.USER, opts),
                ):
                    return
                logger.debug(f"Registered action with server: {action_name}")

            # Deregistered at the end even if this answer is lost: the
            # registration may still have taken.
            registered = True
            if not await self._while_blocked("Registering", lambda: self._register(results)):
                return
            logger.info(f"Worker registered with {len(action_names)} actions")

            self._semaphore = asyncio.Semaphore(self.config.concurrency)
            self._start_heartbeats()
            await self._poll_loop(action_names)
            if self._drain_event.is_set():
                await self._finish_drain()

        finally:
            if self._tasks:
                logger.info(f"Waiting for {len(self._tasks)} tasks to complete...")
                await asyncio.gather(*self._tasks, return_exceptions=True)
            await self._stop_heartbeats()
            if registered:
                wid = self.config.worker_id
                await self._on_control_once("Deregister", lambda c: c.worker.deregister(wid))

            if self._result_client:
                await self._result_client.close()
                self._result_client = None
            if self._client:
                await self._client.close()
                self._client = None
            self._running = False
            self._end_run()
            self._run_ended.set()
            logger.info("Worker stopped")

    @property
    def _worker_id(self) -> str:
        return self.config.worker_id

    def _control(self) -> FloClient | None:
        return self._result_client

    def _control_generation(self) -> int:
        return self._result_generation

    async def _reconnect_control(self, failed_generation: int | None = None) -> None:
        await self._reconnect_result_client(failed_generation)

    def _load(self) -> int:
        return self._running_handlers

    async def _register(self, client: FloClient) -> None:
        """Register this worker, with the same options every time."""
        await client.worker.register(
            self.config.worker_id,
            self._action_names,
            WorkerRegisterOptions(
                concurrency=self.config.concurrency,
                machine_id=socket.gethostname(),
            ),
        )

    async def _poll_loop(self, action_names: list[str]) -> None:
        """Main polling loop for tasks."""
        assert self._client is not None
        assert self._semaphore is not None
        # Pause before each reconnect after the first in a row: a server that
        # accepts and then drops the connection would otherwise be hit in a
        # tight loop. A poll that gets an answer resets it.
        reconnect_pause = 0.0
        loop = asyncio.get_running_loop()
        leave = self._leave_event
        backoff = _EmptyPollBackoff(self.config.block_ms, leave)
        failed = _worker_backoff()
        halted = _halted_backoff()
        limits = _LimitNotice()
        # Kept until an await is answered: one sent again after a lost answer
        # or a refusal gets the task the first one may have taken, rather than
        # leaving it leased to this worker until its lease runs out.
        request_key: bytes | None = None
        while not leave.is_set():
            # Whether this pass holds a slot: exactly one place releases it.
            held = False
            try:
                # Wait for a slot; a stop or drain ends the wait.
                if not await _acquire_unless_set(self._semaphore, leave):
                    break
                held = True

                started = loop.time()
                if request_key is None:
                    request_key = secrets.token_hex(16).encode()
                result = await self._client.worker.await_task(
                    self.config.worker_id,
                    action_names,
                    WorkerAwaitOptions(block_ms=self.config.block_ms, request_key=request_key),
                )
                request_key = None
                reconnect_pause = 0.0
                failed.reset()
                halted.reset()
                limits.reset()

                if result.task is None:
                    # No task available, release semaphore and continue
                    held = False
                    self._semaphore.release()
                    await backoff.empty(loop.time() - started)
                    continue
                backoff.reset()

                # Execute task in background; it releases the slot.
                held = False
                task = asyncio.create_task(self._execute_task(result.task, loop.time()))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)

            except asyncio.CancelledError:
                if held:
                    self._semaphore.release()
                raise
            except Exception as e:
                if held:
                    self._semaphore.release()
                if not_for_this_key(e):
                    raise
                # The request key stays: a refusal may still have given this worker
                # the task (unavailable with ran unknown, say), and only the
                # same key gets it back.
                reason = e.reason if isinstance(e, ServerError) else None
                if reason == Reason.WORKER_DRAINING:
                    # The server drained this worker: take no more work, and
                    # let the running handlers finish.
                    logger.info("Worker is draining; no longer taking work")
                    self._begin_drain()
                    break
                if reason == Reason.WORKER_UNHEALTHY:
                    # It missed its heartbeats: one now lets it take work
                    # again; the backoff keeps a heartbeat that fails from
                    # turning this into a hot loop.
                    try:
                        await self._heartbeat()
                    except Exception as hb_err:
                        logger.warning(f"Heartbeat failed: {hb_err}")
                    d = failed.next()
                    logger.warning(f"Await refused, worker unhealthy; retrying in {d:.3f}s")
                    await _sleep_unless_stopped(leave, d)
                elif is_shard_halted(e):
                    d = halted.next()
                    logger.warning(f"Await refused, shard halted: {e}; retrying in {d:.3f}s")
                    await _sleep_unless_stopped(leave, d)
                elif is_limit(e):
                    d = halted.next()
                    limits.note("Await", e)
                    await _sleep_unless_stopped(leave, d)
                elif is_connection_error(e):
                    # A stop or drain interrupts the poll connection: that is
                    # not a drop to recover from.
                    if leave.is_set():
                        break
                    if reconnect_pause:
                        await _sleep_unless_stopped(leave, reconnect_pause)
                        if leave.is_set():
                            break
                    reconnect_pause = min(max(reconnect_pause * 2, 1.0), 30.0)
                    logger.warning("Connection lost, reconnecting...")
                    try:
                        # Up to 5 min of tries, which a stop or drain ends.
                        if not await _unless_set(leave, self._client.reconnect()):
                            break
                        # Also reconnect result client
                        if self._result_client is not None:
                            try:
                                await self._reconnect_result_client(only_if_down=True)
                            except Exception as rc_err:
                                logger.warning(f"Failed to reconnect result client: {rc_err}")
                        # Re-register worker after reconnect: worker.register
                        # only, safe to repeat (see _heartbeat).
                        try:
                            await self._register(self._client)
                        except Exception as reg_err:
                            logger.warning(f"Failed to re-register worker: {reg_err}")
                        logger.info("Reconnected, resuming work")
                    except Exception as recon_err:
                        if not_for_this_key(recon_err):
                            raise
                        logger.error(f"Reconnect failed: {recon_err}, retrying...")
                else:
                    d = failed.next()
                    logger.error(f"Await error: {e}, retrying in {d:.3f}s...")
                    await _sleep_unless_stopped(leave, d)

    async def _reconnect_result_client(
        self, failed_generation: int | None = None, *, only_if_down: bool = False
    ) -> None:
        """Reconnect the result connection, unless it was reconnected since
        `failed_generation` was observed, or, with `only_if_down`, it is up.

        The poll connection dropping says nothing certain about this one, and
        replacing a healthy connection would cut off results in flight on it.
        """
        assert self._result_client is not None
        async with self._result_reconnect_lock:
            if failed_generation is not None and failed_generation != self._result_generation:
                return
            if only_if_down and self._result_client.is_connected:
                return
            await self._result_client.reconnect()
            self._result_generation += 1

    async def _execute_task(self, task: TaskAssignment, arrived: float | None = None) -> None:
        """Run a task's handler, then report its outcome. ``arrived`` is the
        loop time the task came in, which auto_touch counts from."""
        rc = self._result_client
        assert rc is not None
        try:
            self._running_handlers += 1
            try:
                op, send, cancelled = await self._run_handler(task, arrived)
            finally:
                self._running_handlers -= 1
            # Reporting stays outside the handler's error handling: a complete
            # that can't be delivered must not turn into a fail.
            sent = await _send_result(
                f"{op} for task {task.task_id}",
                lambda: send(rc),
                lambda: self._result_generation,
                self._reconnect_result_client,
                self._leave_event,
            )
            if sent and op == "complete":
                logger.info(f"Action completed: {task.action} (task={task.task_id})")
            if cancelled:
                raise asyncio.CancelledError()
        except Exception as e:
            logger.error(f"Failed to report result for task {task.task_id}: {e}")
        finally:
            if self._semaphore is not None:
                self._semaphore.release()

    async def _run_handler(self, task: TaskAssignment, arrived: float | None = None) -> "_Report":
        """Run the task's handler. Its outcome alone decides complete or fail.

        Returns the result to send, and whether the handler was cancelled, in
        which case the caller re-raises the cancellation after reporting.
        """
        wid = self.config.worker_id

        def fail(
            message: str, retry: bool = True, cancelled: bool = False, abandoned: bool = False
        ) -> _Report:
            error = _error_text(message).decode("utf-8")
            options = WorkerFailOptions(retry=retry, abandoned=abandoned)
            return ("fail", lambda c: c.worker.fail(wid, task, error, options), cancelled)

        def complete(data: bytes, options: WorkerCompleteOptions | None = None) -> _Report:
            return ("complete", lambda c: c.worker.complete(wid, task, data, options), False)

        logger.info(
            f"Executing action: {task.action} (task={task.task_id}, attempt={task.attempt})"
        )
        handler = self._handlers.get(task.action)
        if handler is None:
            logger.error(f"No handler registered for action: {task.action}")
            return fail(f"No handler for: {task.action}")

        ctx = ActionContext(task=task, _worker=self)
        # Not wait_for: a TimeoutError the handler raises itself would look
        # the same as the deadline passing. Only the deadline is final.
        run = asyncio.ensure_future(handler(ctx))
        stop_touching = asyncio.Event()
        touching = (
            asyncio.ensure_future(self._keep_touching(task, stop_touching, arrived))
            if self.config.auto_touch
            else None
        )
        try:
            await asyncio.wait({run}, timeout=self.config.action_timeout)
        except asyncio.CancelledError:
            # This task was cancelled from outside, not by its handler: hand
            # the run back untried, so no attempt is spent, once the handler
            # has ended.
            run.cancel()
            logger.warning(f"Action cancelled: {task.action}")
            await _settle(run, self.config.action_timeout)
            return fail("Action cancelled", cancelled=True, abandoned=True)
        finally:
            if touching is not None:
                # Let a touch in flight finish: cancelling it mid-request
                # would close the result connection the outcome goes on.
                stop_touching.set()
                with contextlib.suppress(Exception):
                    await asyncio.shield(touching)
        if not run.done():
            # A failure like any other: the run goes again while attempts
            # are left. Only NonRetryableError fails it at once.
            logger.error(f"Action timed out: {task.action}")
            run.cancel()
            try:
                await _settle(run, self.config.action_timeout)
            except asyncio.CancelledError:
                # Cancelled from outside meanwhile: report, then re-raise.
                return fail("Action timed out", cancelled=True)
            return fail("Action timed out")
        try:
            result = run.result()
        except asyncio.CancelledError:
            # The handler raised it, or awaited something cancelled elsewhere:
            # a failure like any other, so attempts run out, unless the worker
            # is stopping.
            logger.warning(f"Action cancelled: {task.action}")
            return fail("Action cancelled", abandoned=self._stop_event.is_set())
        except Exception as exc:
            logger.error(f"Action failed: {task.action} - {exc!r}")
            message = str(exc) or type(exc).__name__
            return fail(message, retry=not isinstance(exc, NonRetryableError))

        if isinstance(result, ActionResult):
            return complete(result.data, WorkerCompleteOptions(outcome=result.outcome))
        if isinstance(result, dict):
            return complete(json.dumps(result).encode("utf-8"))
        return complete(result if isinstance(result, bytes) else b"")

    async def _touch_task(self, task: TaskAssignment) -> int:
        """Touch a task (internal method).

        On the result connection: the poll connection may be held by a
        blocking await for up to block_ms, longer than a lease can wait.
        """
        client = self._result_client or self._client
        if client is None:
            raise RuntimeError("Worker not connected")
        return await client.worker.touch(self.config.worker_id, task)

    async def _keep_touching(
        self, task: TaskAssignment, stop: asyncio.Event, arrived: float | None = None
    ) -> None:
        """Touch a task every _touch_pace(task.lease_ms), counted from when it
        arrived (the lease runs from its delivery, not from the handler's
        start), until stop is set.

        Conflict (a stale report: the run moved on), not_found or
        bad_request stops touching; any other refusal, an overloaded leader
        say, is tried again next interval, and a lost connection is
        reconnected for it.
        """
        limits = _LimitNotice()

        async def touch() -> bool:
            seen = self._result_generation
            try:
                await self._touch_task(task)
            except ServerError as e:
                if e.status_code in _TOUCH_FINAL:
                    logger.warning(f"Touch for task {task.task_id} was refused, stopping: {e}")
                    return False
                if is_limit(e):
                    limits.note(f"Touch for task {task.task_id}", e)
                else:
                    logger.warning(f"Touch for task {task.task_id} was refused: {e}; trying again")
                return True
            except Exception as e:
                logger.warning(f"Touch for task {task.task_id} lost: {e!r}")
                if is_connection_error(e) or isinstance(e, asyncio.TimeoutError):
                    with contextlib.suppress(Exception):
                        await self._reconnect_result_client(seen)
                return True
            limits.reset()
            return True

        await _touch_loop(_touch_pace(task.lease_ms), arrived, stop, touch)

    def stop(self) -> None:
        """Signal the worker to stop.

        Ends the polling loop, interrupting a blocking Await or a reconnect,
        and a drain's wait. Takes no new tasks; running handlers are not
        cancelled: they finish (up to action_timeout) and their results are
        sent before start() returns, then the worker deregisters. A stop
        before start() ends that run at once.
        """
        logger.info("Stopping worker...")
        self._signal_stop()

    async def close(self, timeout: float = 30.0) -> None:
        """Stop the worker. close() waits up to 30 s (timeout=) for the
        running loop to send its completes, acks and hand-backs, then closes
        the client; anything unsent is redelivered when its lease expires."""
        self.stop()
        await self._await_run(timeout)
        if self._result_client:
            await self._result_client.close()
        if self._client:
            await self._client.close()

    async def __aenter__(self) -> "ActionWorker":
        """Async context manager entry."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Async context manager exit — closes the worker."""
        await self.close()


# =============================================================================
# Stream Worker
# =============================================================================

# Type alias for stream record handlers
# Return normally to auto-ack, raise to auto-nack.
StreamRecordHandler = Callable[["StreamContext"], Awaitable[None]]

# A group's lease when it was created without one: the server's default.
_DEFAULT_GROUP_LEASE_MS = 30_000


@dataclass
class StreamWorkerOptions:
    """Configuration for a Flo stream worker.

    Endpoint and namespace are inherited from the parent FloClient.
    """

    stream: str
    group: str = ""
    consumer: str = ""
    worker_id: str = ""
    concurrency: int = 10
    batch_size: int = 10  # 1..100 records a read
    block_ms: int = _DEFAULT_WORKER_BLOCK_MS
    message_timeout: float = 300.0  # 5 minutes
    # The group's lease and attempts. Set either and the worker creates the
    # group with them at start, failing if it exists with others; leave both
    # None to take the group as it is (a read creates a missing one at the
    # server's defaults: a 30 s lease, 5 attempts).
    ack_timeout_ms: int | None = None
    max_deliver: int | None = None
    # Touch each record every sixth of the group's lease while its handler
    # runs, so a long handler isn't redelivered elsewhere. Until the lease is
    # known (the group isn't made yet), every sixth of the shortest lease, 5 s.
    # A hold is capped at 12 h from the read whatever the touches.
    auto_touch: bool = False

    def __post_init__(self) -> None:
        self.block_ms = _worker_block_ms(self.block_ms)
        if not 1 <= self.batch_size <= MAX_GROUP_BATCH:
            raise ValueError(f"batch_size must be 1..{MAX_GROUP_BATCH}, got {self.batch_size}")


@dataclass
class StreamContext:
    """Context passed to stream record handlers.

    Provides access to record data and helper methods.
    """

    record: GroupRecord
    namespace: str
    stream: str
    group: str
    consumer: str

    @property
    def stream_id(self) -> StreamID:
        """Get the record's StreamID."""
        return self.record.id

    @property
    def payload(self) -> bytes:
        """Get the raw record payload."""
        return self.record.payload

    @property
    def deliveries(self) -> int:
        """This record's deliveries, this one included: above 1, an earlier
        lease ran out or was nacked."""
        return self.record.deliveries

    def json(self) -> Any:
        """Parse record payload as JSON."""
        if not self.record.payload:
            raise ValueError("No payload data")
        return json.loads(self.record.payload.decode("utf-8"))

    def into(self, cls: type) -> Any:
        """Parse payload as JSON and instantiate the given class."""
        data = self.json()
        if isinstance(data, dict):
            return cls(**data)
        return cls(data)

    @property
    def headers(self) -> dict[str, str]:
        """Get record headers."""
        return self.record.headers if self.record.headers else {}


class _HeldBatch:
    """A group read's records not yet acked or nacked: auto_touch keeps them
    all, from the read's arrival, in one touch naming the read's delivery,
    including those still waiting for a handler slot."""

    def __init__(self, delivery: GroupReadResult) -> None:
        self.delivery = delivery
        self.held = {(r.id.timestamp_ms, r.id.sequence): r for r in delivery.records}
        # When the lease runs out, in loop time: first as the read's arrival
        # plus the lease, then moved by each touch answer's change to the
        # server's expires_at_ms. Only differences of the server's times are
        # used, so the two clocks needn't agree.
        self.deadline = 0.0
        self.expires_at_ms = delivery.expires_at_ms
        self.empty = asyncio.Event()
        # The touch on the wire, which a release waits out: an ack sent while
        # it is out could be answered before the touch is.
        self.touching: asyncio.Future[Any] | None = None

    def records(self) -> list[GroupRecord]:
        return list(self.held.values())

    def drop(self, records: list[GroupRecord]) -> None:
        for r in records:
            self.held.pop((r.id.timestamp_ms, r.id.sequence), None)
        if not self.held:
            self.empty.set()

    async def release(self, records: list[GroupRecord]) -> None:
        """Stop touching records about to be acked or nacked."""
        self.drop(records)
        if self.touching is not None and not self.touching.done():
            with contextlib.suppress(Exception):
                await asyncio.shield(self.touching)


class StreamWorker(_RegisteredWorker):
    """High-level Flo worker for processing stream records via consumer groups.

    Reads a consumer group with ``group_read()``, dispatches records to the
    handler, and acks each on success or nacks it on error. Each record is
    leased to this consumer until acked: one whose handler outlives the
    group's lease is redelivered, unless ``auto_touch`` keeps it. A worker
    that stops or loses its connection leaves its records to run out their
    lease and be read again, so delivery is at least once.

    Created from a FloClient via ``client.new_stream_worker()``.

    Example:
        async with FloClient("localhost:3000", namespace="myapp") as client:
            async def process_event(ctx: StreamContext) -> None:
                event = ctx.json()
                print(f"Got event: {event}")
                # Return normally → auto-ack
                # Raise → auto-nack

            worker = client.new_stream_worker(
                stream="events",
                group="processors",
                consumer="worker-1",
                handler=process_event,
                concurrency=5,
            )
            await worker.start()
    """

    def __init__(
        self,
        parent_client: "FloClient",
        handler: StreamRecordHandler,
        *,
        stream: str,
        group: str,
        consumer: str | None = None,
        worker_id: str | None = None,
        concurrency: int = 10,
        batch_size: int = 10,
        block_ms: int = _DEFAULT_WORKER_BLOCK_MS,
        message_timeout: float = 300.0,
        ack_timeout_ms: int | None = None,
        max_deliver: int | None = None,
        auto_touch: bool = False,
    ):
        self._parent_client = parent_client
        self._handler = handler
        self.config = StreamWorkerOptions(
            stream=stream,
            group=group,
            consumer=consumer or self._generate_consumer_id(),
            worker_id=worker_id or self._generate_consumer_id(),
            concurrency=concurrency,
            batch_size=batch_size,
            block_ms=block_ms,
            message_timeout=message_timeout,
            ack_timeout_ms=ack_timeout_ms,
            max_deliver=max_deliver,
            auto_touch=auto_touch,
        )

        self._client: FloClient | None = None
        self._ack_client: FloClient | None = None
        # Concurrent acks that fail on the same dead connection reconnect it
        # once: the generation tells a waiter someone already did.
        self._ack_reconnect_lock = asyncio.Lock()
        self._ack_generation = 0
        self._running = False
        self._init_run_state()
        self._tasks = set()
        self._semaphore: asyncio.Semaphore | None = None
        self._running_handlers = 0
        # The group's lease, which auto_touch paces by; None until known.
        self._lease_ms: int | None = ack_timeout_ms

    @staticmethod
    def _generate_consumer_id() -> str:
        """Generate a unique consumer ID."""
        try:
            hostname = socket.gethostname()
        except Exception:
            hostname = "unknown"
        return f"{hostname}-{secrets.token_hex(4)}"

    async def start(self) -> None:
        """Start the stream worker and process records until stop(), or a
        drain once its running handlers finish and ack. Either one before or
        during startup ends this run. It registers in the worker registry and
        heartbeats while it runs, then deregisters. It may be called again
        afterwards.

        Raises:
            ConflictError: ``ack_timeout_ms`` or ``max_deliver`` is set and
                the group exists with other settings.
            LimitError: Registering or setting up the group was refused at a
                limit. start() fails with the limit error; a limit hit while
                running is logged and backed off.
            NotFoundError: A read found no such stream. A worker that may
                start before its stream exists catches it and starts again.
            UnauthorizedError, ForbiddenError, NoNamespaceError: A request was
                refused for the client's key, its role, or its namespace, also
                while running.
        """
        logger.info(
            f"Starting stream worker (stream={self.config.stream}, "
            f"group={self.config.group}, consumer={self.config.consumer}, "
            f"concurrency={self.config.concurrency})"
        )

        self._running = True
        self._run_ended.clear()
        registered = False
        try:
            worker_timeout_ms = int(self._parent_client._timeout * 1000)
            self._client = FloClient(
                self._parent_client._endpoint,
                namespace=self._parent_client.namespace,
                debug=self._parent_client._debug,
                timeout_ms=worker_timeout_ms,
                retry=self._parent_client._retry,
                api_key=self._parent_client._api_key,
                trusted_network=self._parent_client._trusted_network,
            )
            await self._client.connect()

            # Acks, nacks, touches, heartbeats and drain notices get their own
            # connection: the polling one is held by a group_read for up to
            # block_ms, and an ack queued behind it can arrive after the
            # record's lease and see it redelivered.
            self._ack_client = FloClient(
                self._parent_client._endpoint,
                namespace=self._parent_client.namespace,
                debug=self._parent_client._debug,
                timeout_ms=worker_timeout_ms,
                retry=self._parent_client._retry,
                api_key=self._parent_client._api_key,
                trusted_network=self._parent_client._trusted_network,
            )
            await self._ack_client.connect()
            if self._stop_event.is_set():
                return

            self._semaphore = asyncio.Semaphore(self.config.concurrency)

            # Deregistered at the end even if this answer is lost: the
            # registration may still have taken.
            registered = True
            acks = self._ack_client
            if not await self._while_blocked("Registering", lambda: self._register(acks)):
                return
            self._start_heartbeats()

            if not await self._while_blocked("Setting up the consumer group", self._setup_group):
                return

            await self._poll_loop()
            if self._drain_event.is_set():
                await self._finish_drain()

        finally:
            # Wait for in-flight tasks
            if self._tasks:
                logger.info(f"Waiting for {len(self._tasks)} tasks to complete...")
                await asyncio.gather(*self._tasks, return_exceptions=True)
            await self._stop_heartbeats()

            if registered:
                wid = self.config.worker_id
                await self._on_control_once("Deregister", lambda c: c.worker.deregister(wid))

            if self._client:
                await self._client.close()
                self._client = None
            if self._ack_client:
                await self._ack_client.close()
                self._ack_client = None

            self._running = False
            self._end_run()
            self._run_ended.set()
            logger.info("Stream worker stopped")

    async def _setup_group(self) -> None:
        """Create the group when its settings are given, and learn its lease
        when auto_touch needs it. On the ack connection: a stop or drain cuts
        the poll one."""
        client = self._ack_client
        assert client is not None
        cfg = self.config
        if cfg.ack_timeout_ms is not None or cfg.max_deliver is not None:
            await client.stream.group_create(
                cfg.stream,
                cfg.group,
                StreamGroupCreateOptions(
                    ack_timeout_ms=cfg.ack_timeout_ms, max_deliver=cfg.max_deliver
                ),
            )
            # Made, or there with the same settings: the server's default
            # lease when none was given.
            self._lease_ms = cfg.ack_timeout_ms or _DEFAULT_GROUP_LEASE_MS
        elif cfg.auto_touch:
            await self._learn_lease(client)

    async def _learn_lease(self, client: FloClient) -> None:
        """The group's lease, from its listing; left unknown while it has
        none (the group isn't made yet)."""
        listed = await client.stream.group_list(self.config.stream)
        for g in listed.groups:
            if g.name == self.config.group:
                self._lease_ms = g.ack_timeout_ms
                return

    def _touch_lease_ms(self) -> int:
        """The lease auto_touch paces by: the group's, or until that is known
        the shortest a group may have, so no group's lease runs out between
        touches."""
        return self._lease_ms if self._lease_ms is not None else MIN_GROUP_LEASE_MS

    @property
    def _worker_id(self) -> str:
        return self.config.worker_id

    def _control(self) -> FloClient | None:
        return self._ack_client

    def _control_generation(self) -> int:
        return self._ack_generation

    async def _reconnect_control(self, failed_generation: int | None = None) -> None:
        await self._reconnect_ack_client(failed_generation)

    def _load(self) -> int:
        return self._running_handlers

    async def _register(self, client: FloClient) -> None:
        """Register this worker, with the same options every time: one
        process, its stream and group."""
        await client.worker.register(
            self.config.worker_id,
            [f"{self.config.stream}/{self.config.group}"],
            WorkerRegisterOptions(
                worker_type=WorkerType.STREAM,
                concurrency=self.config.concurrency,
                machine_id=socket.gethostname(),
            ),
        )

    async def _poll_loop(self) -> None:
        """Main polling loop for stream records."""
        assert self._client is not None
        assert self._semaphore is not None
        loop = asyncio.get_running_loop()
        leave = self._leave_event
        backoff = _EmptyPollBackoff(self.config.block_ms, leave)
        failed = _worker_backoff()
        halted = _halted_backoff()
        limits = _LimitNotice()

        while not leave.is_set():
            # Whether this pass holds a slot: exactly one place releases it.
            held = False
            try:
                # Wait for a slot; a stop or drain ends the wait.
                if not await _acquire_unless_set(self._semaphore, leave):
                    break
                held = True

                started = loop.time()
                result = await self._client.stream.group_read(
                    self.config.stream,
                    self.config.group,
                    self.config.consumer,
                    StreamGroupReadOptions(
                        count=self.config.batch_size,
                        block_ms=self.config.block_ms,
                    ),
                )
                failed.reset()
                halted.reset()
                limits.reset()

                if not result.records:
                    held = False
                    self._semaphore.release()
                    await backoff.empty(loop.time() - started)
                    continue
                backoff.reset()

                # Release semaphore before dispatching — each task will
                # acquire its own slot via _process_record.
                held = False
                self._semaphore.release()

                arrived = loop.time()
                if self.config.auto_touch and self._lease_ms is None:
                    # The read made the group if no one had: learn its lease
                    # once. Until then touches pace by the shortest lease.
                    assert self._ack_client is not None
                    try:
                        await self._learn_lease(self._ack_client)
                    except Exception as e:
                        logger.debug(f"Group lease not read yet: {e!r}")

                # A drain handles the whole batch, already delivered here; a
                # stop hands back what it hasn't started.
                await self._dispatch(result, arrived)
                if self._stop_event.is_set():
                    return

            except asyncio.CancelledError:
                if held:
                    self._semaphore.release()
                raise
            except Exception as e:
                if held:
                    self._semaphore.release()
                if leave.is_set():
                    # A stop or drain interrupted the read. Reconnecting would
                    # also reconnect the ack connection under the handlers.
                    break
                if isinstance(e, NotFoundError) or not_for_this_key(e):
                    # No such stream: start() fails with it. Retrying would
                    # look like an empty stream; a caller that starts before
                    # the stream exists catches it and starts again. A
                    # refusal for the key, its role or namespace stays too.
                    raise
                if is_connection_error(e):
                    logger.warning("Stream worker lost connection, reconnecting...")
                    try:
                        if not await self._handle_reconnect():
                            break
                        logger.info("Stream worker reconnected, resuming")
                    except Exception as recon_err:
                        if not_for_this_key(recon_err):
                            raise
                        logger.error(f"Stream worker reconnect failed: {recon_err}, retrying...")
                        await _sleep_unless_stopped(leave, 1)
                elif is_shard_halted(e):
                    d = halted.next()
                    logger.warning(f"Stream read refused, shard halted: {e}; retrying in {d:.3f}s")
                    await _sleep_unless_stopped(leave, d)
                elif is_limit(e) or is_group_held_full(e):
                    d = halted.next()
                    limits.note("Stream read", e)
                    await _sleep_unless_stopped(leave, d)
                elif is_refused_unrun(e):
                    # Routine: a leader not ready yet, or records still being
                    # read back from disk. The read leased nothing, so the
                    # same read is safe to send again.
                    d = failed.next()
                    logger.info(f"Stream read not served yet: {e}; retrying in {d:.3f}s")
                    await _sleep_unless_stopped(leave, d)
                else:
                    d = failed.next()
                    logger.error(f"Stream read error: {e}, retrying in {d:.3f}s...")
                    await _sleep_unless_stopped(leave, d)

    async def _dispatch(self, delivery: GroupReadResult, arrived: float) -> None:
        """Hand each record to a handler as a slot frees. On stop, or if the
        worker's task is cancelled, the records not yet started are abandoned:
        the group hands them out again now, with no failure counted, rather
        than when their lease runs out."""
        assert self._semaphore is not None
        batch = _HeldBatch(delivery)
        if self.config.auto_touch:
            # From arrival: records waiting for a slot are leased too.
            toucher = asyncio.create_task(self._keep_touching(batch, arrived))
            self._tasks.add(toucher)
            toucher.add_done_callback(self._tasks.discard)
        started = 0
        try:
            for record in delivery.records:
                # A stop ends the wait; a drain handles the whole batch.
                if not await _acquire_unless_set(self._semaphore, self._stop_event):
                    break
                task = asyncio.create_task(self._process_record(batch, record))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
                started += 1
        except BaseException:
            # Cut short: the toucher must not outlive the records it kept.
            # The hand-back runs as its own task, which start() waits for
            # before closing the ack connection.
            rest = delivery.records[started:]
            batch.drop(rest)
            if rest:
                task = asyncio.ensure_future(self._abandon(delivery, rest))
                self._tasks.add(task)
                task.add_done_callback(self._tasks.discard)
            raise
        rest = delivery.records[started:]
        if not rest:
            return
        await batch.release(rest)
        await self._abandon(delivery, rest)

    async def _abandon(self, delivery: GroupReadResult, rest: list[GroupRecord]) -> None:
        """Hand back records no handler started, or whose handler the worker
        itself cut short: ready again at once, the delivery counted but no
        failure, so a stop spends none of their attempts. Never for a record
        whose handler failed: abandon never dead-letters, so a poison record
        would cycle forever."""
        cfg = self.config
        abandon = StreamGroupNackOptions(abandon=True)
        await self._on_ack_connection(
            f"abandon of {len(rest)}",
            rest[0].id,
            lambda c: c.stream.group_nack(cfg.stream, cfg.group, delivery, rest, abandon),
        )

    async def _handle_reconnect(self) -> bool:
        """Reconnect the poll and ack connections. False if a stop or drain
        ended the reconnect. Records leased before the drop are read again
        once their lease runs out."""
        assert self._client is not None
        leave = self._leave_event
        if not await _unless_set(leave, self._client.reconnect()):
            return False
        # The ack connection went down with the poll connection (e.g. a server
        # restart) but may not notice until an ack fails on it.
        try:
            if not await _unless_set(leave, self._reconnect_ack_client()):
                return False
        except Exception as e:
            logger.warning(f"Failed to reconnect ack client: {e}")
        return True

    async def _reconnect_ack_client(self, failed_generation: int | None = None) -> None:
        """Reconnect the ack connection, unless it was reconnected since
        `failed_generation` was observed."""
        assert self._ack_client is not None
        async with self._ack_reconnect_lock:
            if failed_generation is not None and failed_generation != self._ack_generation:
                return
            await self._ack_client.reconnect()
            self._ack_generation += 1

    async def _on_ack_connection(
        self,
        op: str,
        record_id: StreamID,
        send: Callable[[FloClient], Awaitable[GroupReportResult]],
    ) -> bool:
        """Send an ack or nack on the ack connection, resending it after a
        reconnect if the connection drops. Never raises; False if dropped.
        Records the report didn't apply to are logged: their lease ran out,
        and they go or went to another delivery."""
        ack_client = self._ack_client
        assert ack_client is not None
        what = f"{op} for record {record_id}"

        async def report() -> None:
            result = await send(ack_client)
            if result.lost:
                why = ", ".join(f"{r.id}: {r.why.name}" for r in result.lost)
                logger.warning(f"{what} applied to none of {why}; it is delivered again")

        return await _send_result(
            what,
            report,
            lambda: self._ack_generation,
            self._reconnect_ack_client,
            self._leave_event,
        )

    async def _keep_touching(self, batch: _HeldBatch, arrived: float) -> None:
        """Touch a read's unacked records every _touch_pace(lease), counted
        from when the read came in, until none are left. A record the touch
        is refused for has moved on and is dropped; a refused request that
        can't succeed (conflict, not_found, bad_request) stops touching. Any
        other refusal, an overloaded or unavailable leader say, is tried again
        at the next interval, and a lost connection is reconnected for it."""
        cfg = self.config
        limits = _LimitNotice()
        lease_s = self._touch_lease_ms() / 1000
        interval_s = _touch_pace(self._touch_lease_ms())
        batch.deadline = arrived + lease_s

        async def touch() -> bool:
            records = batch.records()
            if not records:
                return False
            client = self._ack_client
            assert client is not None
            seen = self._ack_generation
            what = f"Touch for {len(records)} record(s) from {records[0].id}"
            batch.touching = asyncio.ensure_future(
                client.stream.group_touch(cfg.stream, cfg.group, batch.delivery, records)
            )
            try:
                result = await asyncio.shield(batch.touching)
            except ServerError as e:
                if e.status_code in _TOUCH_FINAL:
                    logger.warning(f"{what} was refused, stopping: {e}")
                    return False
                if is_limit(e):
                    limits.note(what, e)
                else:
                    logger.warning(f"{what} was refused: {e}; trying again")
                return True
            except Exception as e:
                logger.warning(f"{what} lost: {e!r}")
                if is_connection_error(e) or isinstance(e, asyncio.TimeoutError):
                    with contextlib.suppress(Exception):
                        await self._reconnect_ack_client(seen)
                return True
            limits.reset()
            if result.applied and result.expires_at_ms:
                moved = result.expires_at_ms - batch.expires_at_ms
                if moved:
                    batch.deadline += moved / 1000
                    batch.expires_at_ms = result.expires_at_ms
                else:
                    # Not extended: more than half the lease is left, so the
                    # next touch is due no sooner than its interval.
                    now = asyncio.get_running_loop().time()
                    batch.deadline = max(batch.deadline, now + lease_s / 2 + interval_s)
            if result.refused:
                why = ", ".join(f"{r.id}: {r.why.name}" for r in result.refused)
                logger.warning(f"{what} refused for {why}: delivered again, no longer touched")
                gone = {(r.id.timestamp_ms, r.id.sequence) for r in result.refused}
                batch.drop([r for r in records if (r.id.timestamp_ms, r.id.sequence) in gone])
            return not batch.empty.is_set()

        # By the time half the lease is left at the latest, as the server's
        # answers place it: a touch extends only then.
        await _touch_loop(
            interval_s,
            arrived,
            batch.empty,
            touch,
            lambda: batch.deadline - lease_s / 2,
        )

    async def _process_record(self, batch: _HeldBatch, record: GroupRecord) -> None:
        """Process a single record: call handler, then ack or nack. A handler
        cut short by the worker itself (cancelled while it stops, or this task
        cancelled) is abandoned instead: at max_deliver 1 a nack would
        dead-letter a record that never failed."""
        assert self._semaphore is not None
        cfg = self.config
        delivery = batch.delivery
        cancelled = False
        try:
            ctx = StreamContext(
                record=record,
                namespace=self._parent_client.namespace,
                stream=cfg.stream,
                group=cfg.group,
                consumer=cfg.consumer,
            )
            self._running_handlers += 1
            error = ""
            outcome = "nack"
            # Not wait_for: a CancelledError from outside this task must be
            # told apart from one the handler raised.
            run = asyncio.ensure_future(self._handler(ctx))
            try:
                await asyncio.wait({run}, timeout=cfg.message_timeout)
                if not run.done():
                    error = f"handler timed out after {cfg.message_timeout}s"
                    logger.error(
                        f"Record processing timed out (stream={cfg.stream}, id={record.id})"
                    )
                    run.cancel()
                    # A cancel aimed at this task meanwhile lands below.
                    await _settle(run, cfg.message_timeout)
            except asyncio.CancelledError:
                run.cancel()
                cancelled = True
                outcome = "abandon"
                logger.warning(f"Record handler cancelled with the worker: {record.id}")
                await _settle(run, cfg.message_timeout)
            finally:
                self._running_handlers -= 1
                await batch.release([record])
            if not cancelled and not error:
                try:
                    run.result()
                    outcome = "ack"
                except asyncio.CancelledError:
                    # The handler was cut short. Only while the worker stops
                    # is that the worker's doing; otherwise it is a failure.
                    if self._stop_event.is_set():
                        outcome = "abandon"
                        logger.warning(f"Record handler cancelled while stopping: {record.id}")
                    else:
                        error = "handler cancelled"
                        logger.error(
                            f"Record handler cancelled (stream={cfg.stream}, id={record.id})"
                        )
                except Exception as e:
                    logger.error(
                        f"Record processing failed (stream={cfg.stream}, id={record.id}): {e}"
                    )
                    error = str(e) or type(e).__name__

            # Outside the handler's error handling: an ack that can't be
            # delivered must not turn into a nack.
            if outcome == "ack":
                await self._on_ack_connection(
                    "ack",
                    record.id,
                    lambda c: c.stream.group_ack(cfg.stream, cfg.group, delivery, [record]),
                )
            elif outcome == "abandon":
                await self._abandon(delivery, [record])
            else:
                nack = StreamGroupNackOptions(error=_nack_error(error))
                await self._on_ack_connection(
                    "nack",
                    record.id,
                    lambda c: c.stream.group_nack(cfg.stream, cfg.group, delivery, [record], nack),
                )
        except Exception as e:
            logger.error(f"Failed to process record: {e}")
        finally:
            batch.drop([record])
            self._semaphore.release()
        if cancelled:
            raise asyncio.CancelledError

    def stop(self) -> None:
        """Signal the stream worker to stop.

        Ends polling, interrupting a blocking read or a reconnect, and a
        drain's wait; records of the last batch not yet started are handed
        back unstarted (abandoned), so they spend none of their attempts, and
        so is a record whose handler is cancelled while the worker stops.
        Running handlers finish and ack before start() returns. A stop before
        start() ends that run at once.
        """
        logger.info("Stopping stream worker...")
        self._signal_stop()

    async def close(self, timeout: float = 30.0) -> None:
        """Stop the worker. close() waits up to 30 s (timeout=) for the
        running loop to send its completes, acks and hand-backs, then closes
        the client; anything unsent is redelivered when its lease expires."""
        self.stop()
        await self._await_run(timeout)
        if self._client:
            await self._client.close()
        if self._ack_client:
            await self._ack_client.close()

    async def __aenter__(self) -> "StreamWorker":
        """Async context manager entry."""
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Async context manager exit — closes the stream worker."""
        await self.close()
