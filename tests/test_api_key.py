"""The key a client presents: on which requests, where it may go, and what a
refusal of it does. Runs against an in-process fake server."""

import asyncio
import struct
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest

from flo import (
    ConnectionFailedError,
    FloClient,
    ForbiddenError,
    InvalidApiKeyError,
    KeyOffLoopbackError,
    NoNamespaceError,
    ProtocolError,
    RetryPolicy,
    UnauthorizedError,
    UnavailableError,
)
from flo import client as client_mod
from flo._api_key import is_loopback
from flo.retry import is_refused_unrun
from flo.types import HEADER_SIZE, OpCode, Reason, StatusCode
from flo.wire import REQUEST_HEADER_FORMAT, compute_crc32c

from .test_result_resend import _task
from .test_retry import _frame

KEY = "flo_key_" + "0123456789abcdef" * 5
SECRET = KEY[8:]
FAST = RetryPolicy(initial_backoff_ms=1, max_backoff_ms=1)
Answer = Callable[[int, int], "tuple[StatusCode, bytes] | str | None"]


def refusal(status: StatusCode, reason: Reason, message: str = "no") -> tuple[StatusCode, bytes]:
    return status, struct.pack("<HB", reason, 0) + message.encode()


OK, NONE, BAD, UNSETTLED = 1, 2, 3, 4


def key_state(state: int) -> bytes:
    """system.auth's answer: the state, no principal, and that a key is needed."""
    return bytes([state, 0, 1])


class Server:
    """Answers the nth request of an op as ``answer(op, n)`` says: None is an
    empty ok, "drop" closes the connection, "park" never answers."""

    def __init__(self) -> None:
        self.answer: Answer = lambda op, n: None
        self.frames: list[tuple[int, bytes]] = []
        self.accepted = 0
        self.endpoint = ""

    def of(self, op: int) -> list[bytes]:
        return [f for o, f in self.frames if o == op]

    async def handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self.accepted += 1
        try:
            while True:
                header = await reader.readexactly(HEADER_SIZE)
                _, size, request_id, _, op, *_ = struct.unpack(REQUEST_HEADER_FORMAT, header)
                n = len(self.of(op))
                self.frames.append((op, header + await reader.readexactly(size)))
                a = self.answer(op, n)
                if a == "drop":
                    return
                if a == "park":
                    continue
                if a is None:
                    a = StatusCode.OK, key_state(OK) if op == OpCode.SYSTEM_AUTH else b""
                status, body = a
                writer.write(_frame(request_id, status, body))
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        finally:
            writer.close()


@pytest.fixture
async def server(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[Server]:
    monkeypatch.delenv("FLO_API_KEY", raising=False)
    monkeypatch.delenv("FLO_PLAINTEXT_CLIENTS", raising=False)
    s = Server()
    listening = await asyncio.start_server(s.handle, "127.0.0.1", 0)
    s.endpoint = f"127.0.0.1:{listening.sockets[0].getsockname()[1]}"
    yield s
    listening.close()


def key_on(frame: bytes) -> str | None:
    """The key a request carries, None for none; its checksum must cover it."""
    header, payload = frame[:HEADER_SIZE], frame[HEADER_SIZE:]
    assert struct.unpack_from("<I", header, 16)[0] == compute_crc32c(header, payload)
    if header[23] == 0:
        return None
    assert header[23] == 1
    return payload[-len(KEY) :].decode()


def elsewhere(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make every connection look like one to another host."""
    monkeypatch.setattr(client_mod, "peer_address", lambda writer: "10.0.0.7")


async def test_the_key_is_shown_on_connecting_and_not_again(server: Server) -> None:
    client = FloClient(server.endpoint, api_key=f" {KEY}\n")
    for i, connect in enumerate((client.connect, client.reconnect)):
        await connect()
        # Before any request.
        assert len(server.of(OpCode.SYSTEM_AUTH)) == i + 1
        await asyncio.gather(client.worker.deregister("w"), client.worker.deregister("w"))
    await client.close()
    assert [key_on(f) for f in server.of(OpCode.SYSTEM_AUTH)] == [KEY, KEY]
    assert [key_on(f) for f in server.of(OpCode.WORKER_DEREGISTER)] == [None] * 4
    # An empty namespace, key and body, then the client's key.
    assert server.frames[0][1][HEADER_SIZE:] == bytes(4) + KEY.encode()


async def test_a_bad_key_fails_connecting_at_once(server: Server) -> None:
    server.answer = lambda op, n: (StatusCode.OK, key_state(BAD))
    client = FloClient(server.endpoint, api_key=KEY)
    for connect in (client.connect, client.reconnect):
        with pytest.raises(UnauthorizedError) as raised:
            await asyncio.wait_for(connect(), timeout=2)
        assert raised.value.reason == Reason.BAD_KEY
        assert SECRET not in str(raised.value)
        assert not client.is_connected
    assert len(server.frames) == 2


async def test_a_key_the_server_cant_judge_yet_is_asked_about_again(server: Server) -> None:
    server.answer = lambda op, n: (StatusCode.OK, key_state(UNSETTLED if n < 2 else OK))
    async with FloClient(server.endpoint, api_key=KEY):
        pass
    assert server.accepted == 1
    assert [key_on(f) for _, f in server.frames] == [KEY, None, None]


@pytest.mark.parametrize(("within", "timeout_ms"), [(0.1, 60_000), (60.0, 100)])
async def test_a_key_never_judged_is_given_up_on_with_an_error_that_may_pass(
    server: Server, monkeypatch: pytest.MonkeyPatch, within: float, timeout_ms: int
) -> None:
    monkeypatch.setattr(client_mod, "_PASSES_WITHIN_S", within)
    server.answer = lambda op, n: (StatusCode.OK, key_state(UNSETTLED))
    client = FloClient(server.endpoint, api_key=KEY, timeout_ms=timeout_ms)
    with pytest.raises(UnavailableError) as raised:
        await asyncio.wait_for(client.connect(), timeout=5)
    assert is_refused_unrun(raised.value)
    assert not client.is_connected


async def test_a_timeout_while_the_key_is_asked_about_again_says_the_key_isnt_known_yet(
    server: Server,
) -> None:
    server.answer = lambda op, n: (StatusCode.OK, key_state(UNSETTLED)) if n == 0 else "park"
    client = FloClient(server.endpoint, api_key=KEY, timeout_ms=1000)
    with pytest.raises(UnavailableError) as raised:
        await asyncio.wait_for(client.connect(), timeout=5)
    assert len(server.frames) == 2
    assert is_refused_unrun(raised.value)
    assert not client.is_connected


async def test_reconnect_goes_on_until_the_server_knows_the_key(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(client_mod, "_PASSES_WITHIN_S", 0.0)
    server.answer = lambda op, n: (StatusCode.OK, key_state(UNSETTLED if n == 0 else OK))
    client = FloClient(server.endpoint, api_key=KEY)
    await asyncio.wait_for(client.reconnect(), timeout=5)
    assert client.is_connected
    assert server.accepted == 2
    await client.close()


async def test_connecting_doesnt_wait_past_the_timeout_on_a_silent_server(server: Server) -> None:
    server.answer = lambda op, n: "park"
    client = FloClient(server.endpoint, api_key=KEY, timeout_ms=100)
    with pytest.raises(ConnectionFailedError, match="timeout"):
        await asyncio.wait_for(client.connect(), timeout=5)
    assert not client.is_connected


@pytest.mark.parametrize("body", [b"", key_state(NONE), key_state(9)])
async def test_an_answer_with_no_state_fails_connecting(server: Server, body: bytes) -> None:
    server.answer = lambda op, n: (StatusCode.OK, body)
    with pytest.raises(ProtocolError):
        await FloClient(server.endpoint, api_key=KEY).connect()


@pytest.mark.parametrize(
    ("env", "option", "want"),
    [
        (None, None, None),
        ("", None, None),
        (f"{KEY}\n", None, KEY),
        ("flo_key_" + "f" * 80, KEY, KEY),
    ],
)
async def test_the_key_is_the_options_else_the_environments(
    server: Server,
    monkeypatch: pytest.MonkeyPatch,
    env: str | None,
    option: str | None,
    want: str | None,
) -> None:
    if env is not None:
        monkeypatch.setenv("FLO_API_KEY", env)
    async with FloClient(server.endpoint, api_key=option):
        pass
    assert [key_on(f) for _, f in server.frames] == ([] if want is None else [want])


@pytest.mark.parametrize(
    "bad",
    ["", "flo_key_", KEY[:-1], KEY + "0", KEY.upper(), "flo_kez_" + SECRET, KEY[:-1] + "g"],
)
def test_text_that_is_no_key_makes_no_client(bad: str, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(InvalidApiKeyError) as raised:
        FloClient("127.0.0.1:1", api_key=bad)
    assert SECRET[:16] not in str(raised.value)
    monkeypatch.setenv("FLO_API_KEY", "secret")
    with pytest.raises(InvalidApiKeyError) as raised:
        FloClient("127.0.0.1:1")
    assert "secret" not in str(raised.value)


@pytest.mark.parametrize(
    ("options", "env", "ok"),
    [
        ({"api_key": KEY}, "", False),
        ({"api_key": KEY}, "yes", False),
        ({"api_key": KEY, "trusted_network": True}, "", True),
        ({"api_key": KEY}, "trusted-network", True),
        ({}, "", True),
    ],
)
async def test_a_key_leaves_the_machine_only_on_a_trusted_network(
    server: Server, monkeypatch: pytest.MonkeyPatch, options: dict[str, Any], env: str, ok: bool
) -> None:
    monkeypatch.setenv("FLO_PLAINTEXT_CLIENTS", env)
    elsewhere(monkeypatch)
    client = FloClient(server.endpoint, **options)
    for connect in (client.connect, client.reconnect):
        if ok:
            await connect()
        else:
            with pytest.raises(KeyOffLoopbackError, match="trusted_network") as raised:
                await connect()
            assert SECRET not in str(raised.value)
        assert client.is_connected is ok
    await client.close()
    # One for each connection, and nothing without a key.
    assert len(server.frames) == (2 if ok and options else 0)


@pytest.mark.parametrize(
    ("address", "want"),
    [
        ("127.0.0.1", True),
        ("127.8.9.1", True),
        ("::1", True),
        ("::ffff:127.0.0.1", True),
        ("10.0.0.7", False),
        ("128.0.0.1", False),
        ("::ffff:10.0.0.7", False),
        ("fe80::1%lo0", False),
        ("0.0.0.0", False),
        ("an unknown address", False),
    ],
)
def test_only_a_loopback_address_is_this_machine(address: str, want: bool) -> None:
    assert is_loopback(address) is want


REFUSALS = [
    (StatusCode.UNAUTHORIZED, Reason.NO_KEY, UnauthorizedError),
    (StatusCode.UNAUTHORIZED, Reason.BAD_KEY, UnauthorizedError),
    (StatusCode.FORBIDDEN, Reason.ROLE_TOO_LOW, ForbiddenError),
    (StatusCode.NO_NAMESPACE, Reason.NOT_FOUND, NoNamespaceError),
]


@pytest.mark.parametrize(("status", "reason", "error"), REFUSALS)
async def test_a_keys_refusal_is_raised_and_never_sent_again(
    server: Server, status: StatusCode, reason: Reason, error: type[Exception]
) -> None:
    server.answer = lambda op, n: refusal(status, reason, "says the server")
    async with FloClient(server.endpoint, retry=FAST) as client:
        with pytest.raises(error, match="says the server") as raised:
            await client.kv.get("k")
    assert raised.value.reason == reason  # type: ignore[attr-defined]
    assert len(server.frames) == 1


@pytest.mark.parametrize("reason", [Reason.KEY_NOT_VISIBLE, Reason.KEYS_BEHIND])
async def test_a_key_the_node_cant_judge_yet_is_tried_again(server: Server, reason: Reason) -> None:
    server.answer = lambda op, n: refusal(StatusCode.UNAVAILABLE, reason) if n == 0 else None
    async with FloClient(server.endpoint, retry=FAST) as client:
        await client.worker.deregister("w")
    assert len(server.frames) == 2


def worker_of(client: FloClient, kind: str) -> Any:
    async def handler(ctx: Any) -> bytes:
        return b""

    if kind == "stream":
        return client.new_stream_worker(stream="s", group="g", handler=handler, block_ms=1000)
    worker = client.new_action_worker(block_ms=1000)
    worker.register_action("charge", handler)
    return worker


POLLS = {"action": OpCode.ACTION_AWAIT, "stream": OpCode.STREAM_GROUP_READ}


@pytest.mark.parametrize("kind", ["action", "stream"])
@pytest.mark.parametrize(("status", "reason", "error"), REFUSALS)
async def test_a_worker_presents_its_clients_key_and_stops_when_it_is_refused(
    server: Server, kind: str, status: StatusCode, reason: Reason, error: type[Exception]
) -> None:
    poll = POLLS[kind]
    server.answer = lambda op, n: refusal(status, reason) if op == poll else None
    worker = worker_of(FloClient(server.endpoint, api_key=KEY), kind)
    with pytest.raises(error):
        await asyncio.wait_for(worker.start(), timeout=5)
    assert len(server.of(poll)) == 1
    # Its two connections each showed the key.
    assert [key_on(f) for f in server.of(OpCode.SYSTEM_AUTH)] == [KEY, KEY]
    assert server.accepted == 2


@pytest.mark.parametrize("kind", ["action", "stream"])
async def test_a_worker_stops_when_its_key_is_refused_at_a_reconnect(
    server: Server, kind: str
) -> None:
    def answer(op: int, n: int) -> tuple[StatusCode, bytes] | str | None:
        if op == OpCode.SYSTEM_AUTH:
            return StatusCode.OK, key_state(OK if n < 2 else BAD)
        return "drop" if op == POLLS[kind] else None

    server.answer = answer
    worker = worker_of(FloClient(server.endpoint, api_key=KEY), kind)
    with pytest.raises(UnauthorizedError):
        await asyncio.wait_for(worker.start(), timeout=5)


async def test_a_server_still_reading_its_keys_is_waited_out(server: Server) -> None:
    server.answer = lambda op, n: (
        refusal(StatusCode.UNAVAILABLE, Reason.KEYS_BEHIND) if n < 20 else None
    )
    async with FloClient(server.endpoint, retry=FAST) as client:
        await client.worker.deregister("w")
    assert len(server.frames) == 21


@pytest.mark.parametrize(("policy", "at_least"), [(FAST, 0.09), (RetryPolicy(max_attempts=1), 0.0)])
async def test_but_not_past_the_timeout_nor_with_retries_off(
    server: Server, policy: RetryPolicy, at_least: float
) -> None:
    server.answer = lambda op, n: refusal(StatusCode.UNAVAILABLE, Reason.KEYS_BEHIND)
    async with FloClient(server.endpoint, retry=policy, timeout_ms=100) as client:
        began = time.monotonic()
        with pytest.raises(UnavailableError) as raised:
            await asyncio.wait_for(client.worker.deregister("w"), timeout=2)
        assert time.monotonic() - began >= at_least
    assert raised.value.reason == Reason.KEYS_BEHIND
    assert (len(server.frames) == 1) is (policy.max_attempts == 1)


@pytest.mark.parametrize("kind", ["action", "stream"])
async def test_a_worker_stops_when_its_key_may_no_longer_cross(
    server: Server, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    def answer(op: int, n: int) -> str | None:
        if op != POLLS[kind]:
            return None
        elsewhere(monkeypatch)
        return "drop"

    server.answer = answer
    worker = worker_of(FloClient(server.endpoint, api_key=KEY), kind)
    with pytest.raises(KeyOffLoopbackError):
        await asyncio.wait_for(worker.start(), timeout=5)


async def test_a_workers_trust_is_its_clients(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    elsewhere(monkeypatch)
    polled = asyncio.Event()

    def answer(op: int, n: int) -> str | tuple[StatusCode, bytes] | None:
        if op != OpCode.ACTION_AWAIT:
            return None
        if n == 0:
            return StatusCode.OK, _task()
        polled.set()
        return "park"

    server.answer = answer
    worker = worker_of(FloClient(server.endpoint, api_key=KEY, trusted_network=True), "action")
    run = asyncio.create_task(worker.start())
    await asyncio.wait_for(polled.wait(), timeout=5)
    worker.stop()
    await asyncio.wait_for(run, timeout=5)
    assert server.of(OpCode.ACTION_COMPLETE)
