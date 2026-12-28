"""Blocking calls wait out block_ms, and a timed-out call's reply is never
handed to the next call. Runs against an in-process fake server."""

import asyncio
import socket
import struct
from collections.abc import AsyncIterator
from typing import Any

import pytest

from flo import FloClient, GetOptions, RequestTimeoutError
from flo import worker as worker_mod
from flo.exceptions import (
    BadRequestError,
    FloError,
    InvalidChecksumError,
    LimitError,
    NotConnectedError,
    ProtocolError,
    is_connection_error,
)
from flo.types import HEADER_SIZE, MAGIC, TABLE_HASH, VERSION, OpCode, Reason, StatusCode
from flo.wire import REQUEST_HEADER_FORMAT, RESPONSE_HEADER_FORMAT, compute_crc32c
from flo.worker import ActionWorker, StreamWorker


def _response(request_id: int, data: bytes, status: StatusCode = StatusCode.OK) -> bytes:
    def header(crc: int) -> bytes:
        return struct.pack(
            RESPONSE_HEADER_FORMAT,
            MAGIC,
            len(data),
            request_id,
            crc,
            VERSION,
            status,
            0,
            0,
            TABLE_HASH,
        )

    return header(compute_crc32c(header(0), data)) + data


class FakeServer:
    """Answers each KV get with its key as the value after `delays[i]` seconds."""

    def __init__(self, delays: list[float]) -> None:
        self.delays = delays
        self.served = 0
        self.port = 0
        self._server: asyncio.Server | None = None
        self._writers: set[asyncio.StreamWriter] = set()

    async def start(self) -> None:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        self.port = self._server.sockets[0].getsockname()[1]

    async def stop(self) -> None:
        assert self._server is not None
        self._server.close()
        # Python 3.12+ wait_closed() also waits for open connections, and the
        # client may still hold one.
        for writer in self._writers:
            writer.close()
        await self._server.wait_closed()

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        self._writers.add(writer)
        try:
            while True:
                header = await reader.readexactly(HEADER_SIZE)
                _, payload_len, request_id, *_ = struct.unpack(REQUEST_HEADER_FORMAT, header)
                payload = await reader.readexactly(payload_len)
                # Payload: [ns_len:u16][ns][key_len:u16][key]...
                ns_len = struct.unpack_from("<H", payload, 0)[0]
                key_len = struct.unpack_from("<H", payload, 2 + ns_len)[0]
                key = payload[4 + ns_len : 4 + ns_len + key_len]
                delay = self.delays[min(self.served, len(self.delays) - 1)]
                self.served += 1
                asyncio.get_running_loop().call_later(
                    delay,
                    writer.write,
                    _response(request_id, struct.pack("<QI", 1, len(key)) + key + b"\x00"),
                )
        except (asyncio.IncompleteReadError, ConnectionError):
            pass


@pytest.fixture
async def server_factory() -> AsyncIterator[list[FakeServer]]:
    servers: list[FakeServer] = []
    yield servers
    for s in servers:
        await s.stop()


async def _client(servers: list[FakeServer], delays: list[float], timeout_ms: int) -> FloClient:
    server = FakeServer(delays)
    await server.start()
    servers.append(server)
    return await FloClient(f"127.0.0.1:{server.port}", timeout_ms=timeout_ms).connect()


async def test_blocking_call_waits_past_the_operation_timeout(
    server_factory: list[FakeServer],
) -> None:
    # The server answers after 0.4 s: past the 0.2 s operation timeout, but
    # within the 0.5 s the call asked the server to block.
    client = await _client(server_factory, [0.4], timeout_ms=200)
    result = await client.kv.get("k", GetOptions(wait_ms=500))
    assert result is not None and result.value == b"k"
    await client.close()


async def test_blocking_call_still_times_out_after_its_wait(
    server_factory: list[FakeServer],
) -> None:
    client = await _client(server_factory, [1.0], timeout_ms=100)
    with pytest.raises(RequestTimeoutError) as raised:
        await client.kv.get("k", GetOptions(wait_ms=200))
    assert isinstance(raised.value, FloError)
    assert isinstance(raised.value, asyncio.TimeoutError)
    # The connection was dropped, so workers must take the reconnect path.
    assert not client.is_connected
    assert is_connection_error(raised.value)


async def test_stream_worker_setup_survives_a_timed_out_create() -> None:
    # The first group create times out; the worker reconnects and asks again.
    worker = FloClient("127.0.0.1:1").new_stream_worker(
        stream="s", group="g", handler=_noop, ack_timeout_ms=60_000
    )
    calls = 0
    reconnects = 0

    async def create() -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise RequestTimeoutError("no answer")

    async def reconnect(_seen: int | None = None) -> None:
        nonlocal reconnects
        reconnects += 1

    worker._reconnect_control = reconnect  # type: ignore[method-assign]
    assert await asyncio.wait_for(worker._while_blocked("Setting up", create), timeout=5)
    assert (calls, reconnects) == (2, 1)


async def test_failed_call_keeps_a_connection_swapped_in_meanwhile(
    server_factory: list[FakeServer],
) -> None:
    client = await _client(server_factory, [0.3], timeout_ms=100)
    call = asyncio.create_task(client.kv.get("k"))
    await asyncio.sleep(0.01)  # the call holds the old connection
    # reconnect() assigns its new connection without the lock.
    server = server_factory[0]
    client._reader, client._writer = await asyncio.open_connection("127.0.0.1", server.port)
    fresh = client._writer
    with pytest.raises(RequestTimeoutError):
        await call
    assert client._writer is fresh and client.is_connected
    await client.close()


async def _bad_frame_client(reply: Any) -> tuple[FloClient, asyncio.Server]:
    """A server that answers each request with reply(request_id)."""

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                header = await reader.readexactly(HEADER_SIZE)
                _, payload_len, request_id, *_ = struct.unpack(REQUEST_HEADER_FORMAT, header)
                await reader.readexactly(payload_len)
                writer.write(reply(request_id))
        except (asyncio.IncompleteReadError, ConnectionError):
            writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return await FloClient(f"127.0.0.1:{port}", timeout_ms=100).connect(), server


def _corrupt(request_id: int) -> bytes:
    frame = bytearray(_response(request_id, struct.pack("<QI", 1, 1) + b"k\x00"))
    frame[-1] ^= 0xFF
    return bytes(frame)


@pytest.mark.parametrize(
    ("reply", "error"),
    [
        (lambda rid: _response(rid + 1, struct.pack("<QI", 1, 1) + b"k\x00"), ProtocolError),
        (_corrupt, InvalidChecksumError),
        (
            lambda rid: _response(rid, struct.pack("<QI", 1, 1) + b"k\x00")[:HEADER_SIZE],
            RequestTimeoutError,
        ),
    ],
    ids=["wrong-request-id", "bad-crc", "stalled-mid-frame"],
)
async def test_bad_frame_drops_the_connection(reply: Any, error: type[Exception]) -> None:
    client, server = await _bad_frame_client(reply)
    with pytest.raises(error):
        await client.kv.get("k")
    assert not client.is_connected
    server.close()


async def test_late_reply_is_not_read_by_the_next_call(
    server_factory: list[FakeServer],
) -> None:
    # The first reply arrives after the call gave up; the second is prompt.
    client = await _client(server_factory, [0.3, 0.0], timeout_ms=100)
    with pytest.raises(asyncio.TimeoutError):
        await client.kv.get("first")
    await asyncio.sleep(0.4)  # the late reply has been sent by now

    assert not client.is_connected
    await client.reconnect()
    result = await client.kv.get("second")
    assert result is not None and result.value == b"second"
    await client.close()


async def test_cancelled_call_does_not_leak_its_reply(
    server_factory: list[FakeServer],
) -> None:
    client = await _client(server_factory, [0.2, 0.0], timeout_ms=5000)
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(client.kv.get("first"), timeout=0.05)
    await asyncio.sleep(0.3)

    assert not client.is_connected
    await client.reconnect()
    result = await client.kv.get("second")
    assert result is not None and result.value == b"second"
    await client.close()


async def test_call_queued_behind_a_timed_out_call_is_not_connected(
    server_factory: list[FakeServer],
) -> None:
    client = await _client(server_factory, [0.3, 0.0], timeout_ms=100)
    first = asyncio.create_task(client.kv.get("first"))
    await asyncio.sleep(0.01)  # the first call holds the connection
    second = asyncio.create_task(client.kv.get("second"))
    results = await asyncio.gather(first, second, return_exceptions=True)
    assert isinstance(results[0], asyncio.TimeoutError)
    assert isinstance(results[1], NotConnectedError)


class _RecordedError(Exception):
    pass


@pytest.mark.parametrize("kind", ["action", "stream"])
async def test_worker_connections_use_the_client_timeout(
    kind: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The client adds block_ms to a poll's deadline itself, so a worker that
    # also added it would wait twice as long on a dead server.
    timeouts: list[int] = []

    class RecordingClient(FloClient):
        def __init__(self, endpoint: str, *, timeout_ms: int = 5000, **kw: Any) -> None:
            timeouts.append(timeout_ms)
            super().__init__(endpoint, timeout_ms=timeout_ms, **kw)

        async def connect(self) -> "FloClient":
            raise _RecordedError

    monkeypatch.setattr(worker_mod, "FloClient", RecordingClient)
    parent = FloClient("127.0.0.1:1", timeout_ms=1234)
    worker: ActionWorker | StreamWorker
    if kind == "action":
        worker = parent.new_action_worker(block_ms=30000)
        worker.register_action("a", _noop)
    else:
        worker = parent.new_stream_worker(stream="s", group="g", handler=_noop, block_ms=30000)
    with pytest.raises(_RecordedError):
        await worker.start()
    assert timeouts == [1234]


async def _noop(ctx: Any) -> Any:
    return b""


@pytest.mark.parametrize(
    ("block_ms", "expected"),
    [(None, 30000), (0, 0), (1500, 1500)],
)
def test_action_await_wait(block_ms: int | None, expected: int) -> None:
    from flo.kv_body import encode_await_body
    from flo.types import OpCode

    # Two actions ahead of block_ms, so it is read past the list.
    body = encode_await_body(["a", "bcd"], block_ms, b"rk")
    assert FloClient._server_wait_ms(OpCode.ACTION_AWAIT, body, b"") == expected


def test_kv_get_waits_its_wait_ms() -> None:
    from flo import GetOptions
    from flo.kv_body import encode_get_body
    from flo.types import OpCode

    for wait_ms in (0, 1500):
        body = encode_get_body(GetOptions(wait_ms=wait_ms))
        assert FloClient._server_wait_ms(OpCode.KV_GET, body, b"") == wait_ms


async def test_server_error_for_an_unparsable_request_surfaces() -> None:
    # The server answers a request it cannot parse with request id 0, its
    # error, and a close.
    client, server = await _bad_frame_client(
        lambda rid: _response(0, b"\x02\x00\x00Invalid request", StatusCode.BAD_REQUEST)
    )
    with pytest.raises(BadRequestError, match="Invalid request"):
        await client.kv.get("k")
    assert not client.is_connected
    server.close()


@pytest.mark.parametrize("before_the_request", [True, False])
async def test_a_refused_connection_says_why_despite_the_reset(before_the_request: bool) -> None:
    # The server answers with id 0 and closes with the request unread, so
    # the client's connection is reset, before or after it writes.
    async def refuse(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not before_the_request:
            await reader.readexactly(1)
        writer.write(_response(0, b"\x2b\x00\x00too many", StatusCode.LIMIT))
        await writer.drain()
        await asyncio.sleep(0.05)
        sock = writer.get_extra_info("socket")
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        writer.transport.abort()

    server = await asyncio.start_server(refuse, "127.0.0.1", 0)
    client = FloClient(f"127.0.0.1:{server.sockets[0].getsockname()[1]}", timeout_ms=1000)
    await client.connect()
    if before_the_request:
        await asyncio.sleep(0.2)
    with pytest.raises(LimitError, match="too many") as caught:
        await client.kv.get("k")
    assert caught.value.reason == Reason.CONNECTIONS_PER_ADDRESS
    # Said once; after that the client is just not connected.
    with pytest.raises(NotConnectedError):
        await client.kv.get("k")
    await client.close()
    server.close()


async def test_action_worker_paces_reconnects_to_a_server_that_drops_them() -> None:
    accepts = 0

    async def accept_and_close(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal accepts
        accepts += 1
        writer.close()

    server = await asyncio.start_server(accept_and_close, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    endpoint = f"127.0.0.1:{port}"
    worker = FloClient(endpoint, timeout_ms=1000).new_action_worker(block_ms=1000)
    worker.register_action("a", _noop)
    # Drive the poll loop directly: start() would fail to register.
    worker._client = await FloClient(endpoint, timeout_ms=1000).connect()
    worker._semaphore = asyncio.Semaphore(1)
    worker._running = True
    loop = asyncio.get_running_loop()
    run = asyncio.create_task(worker._poll_loop(["a"]))
    await asyncio.sleep(1.5)
    # The first reconnect is at once, the next after 1 s, then 2 s.
    assert accepts <= 4
    started = loop.time()
    worker.stop()
    await asyncio.wait_for(run, timeout=1)
    assert loop.time() - started < 0.1  # stop ends the pause
    await worker._client.close()
    server.close()
    await server.wait_closed()


async def test_action_worker_reconnects_at_once_after_a_poll_got_through(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Each connection answers one poll and is then dropped: every drop is the
    # first in a row, so none is paced. The empty answers would also pace the
    # loop through the empty-poll backoff, which is not under test here.
    async def no_pause(self: object, elapsed_s: float) -> None:
        return None

    monkeypatch.setattr(worker_mod._EmptyPollBackoff, "empty", no_pause)
    accepts = 0
    writers: list[asyncio.StreamWriter] = []

    async def one_poll(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        nonlocal accepts
        accepts += 1
        writers.append(writer)
        try:
            while True:
                header = await reader.readexactly(HEADER_SIZE)
                _, payload_len, request_id, _, op_code, *_ = struct.unpack(
                    REQUEST_HEADER_FORMAT, header
                )
                await reader.readexactly(payload_len)
                no_task = b"\x00" if op_code == OpCode.ACTION_AWAIT else b""
                writer.write(_response(request_id, no_task))
                if op_code == OpCode.ACTION_AWAIT:
                    await writer.drain()
                    break
        except (asyncio.IncompleteReadError, ConnectionError):
            pass
        writer.close()

    server = await asyncio.start_server(one_poll, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    endpoint = f"127.0.0.1:{port}"
    worker = FloClient(endpoint, timeout_ms=1000).new_action_worker(block_ms=1000)
    worker.register_action("a", _noop)
    worker._client = await FloClient(endpoint, timeout_ms=1000).connect()
    worker._semaphore = asyncio.Semaphore(1)
    worker._running = True
    run = asyncio.create_task(worker._poll_loop(["a"]))
    await asyncio.sleep(1.5)
    worker.stop()
    await asyncio.wait_for(run, timeout=1)
    assert accepts >= 10
    # Python 3.12+ wait_closed() also waits for open connections.
    await worker._client.close()
    server.close()
    for writer in writers:
        writer.close()
    await server.wait_closed()
