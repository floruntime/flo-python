"""Flo Client

Async client for connecting to Flo servers.
"""

import asyncio
import contextlib
import logging
from typing import TYPE_CHECKING

from ._api_key import is_loopback, not_for_this_key, peer_address, resolve_api_key, resolve_trust
from .exceptions import (
    ConnectionFailedError,
    FloError,
    InvalidChecksumError,
    InvalidEndpointError,
    KeyOffLoopbackError,
    NotConnectedError,
    ProtocolError,
    RequestTimeoutError,
    ServerError,
    UnauthorizedError,
    UnavailableError,
    UnexpectedEofError,
    raise_for_status,
)
from .kv_body import RUN_HISTORY_HOLD_MS, await_block_ms, dequeue_block_ms
from .retry import (
    DEFAULT_RETRY_POLICY,
    RetryPolicy,
    _passes_soon,
    _policy_backoff,
    _refused_unrun,
)
from .types import _DEFAULT_WORKER_BLOCK_MS, HEADER_SIZE, OpCode, OptionTag, Ran, Reason, StatusCode
from .wire import (
    OptionsIterator,
    RawResponse,
    compute_crc32c,
    parse_response_header,
    serialize_request,
    with_key,
)

if TYPE_CHECKING:
    from .worker import ActionWorker, StreamRecordHandler, StreamWorker

logger = logging.getLogger("flo")

# How long a refusal that passes by itself is waited out.
_PASSES_WITHIN_S = 5.0

# What the server makes of a key, as system.auth's answer says it first.
_KEY_OK, _KEY_BAD, _KEY_UNSETTLED = 1, 3, 4


def _key_error(error: ServerError, reason: Reason) -> ServerError:
    error.reason, error.ran = reason, Ran.NO
    return error


class _Reader(asyncio.StreamReader):
    """A reader whose broken connection reads as a closed one.

    A server that won't take a connection says why and closes; the client's
    request then meets a reset. asyncio would raise that reset in place of
    the answer already received.
    """

    def set_exception(self, exc: Exception) -> None:
        if isinstance(exc, OSError):
            self.feed_eof()
        else:
            super().set_exception(exc)


async def _open(host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """asyncio.open_connection, with a _Reader."""
    loop = asyncio.get_running_loop()
    reader = _Reader(loop=loop)
    protocol = asyncio.StreamReaderProtocol(reader, loop=loop)
    transport, _ = await loop.create_connection(lambda: protocol, host, port)
    return reader, asyncio.StreamWriter(transport, protocol, reader, loop)


async def _open_within(
    host: str, port: int, timeout: float
) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    """_open, given up after timeout seconds (asyncio.TimeoutError).

    Not wait_for: before Python 3.12, a cancel that lands as the connect
    finishes, as a refused one does at once, is dropped and the connect's
    result or error returned instead. A reconnect loop would then retry on
    past the deadline of whoever cancelled it.
    """
    connect = asyncio.ensure_future(_open(host, port))
    try:
        done, _ = await asyncio.wait({connect}, timeout=timeout)
    except asyncio.CancelledError:
        connect.cancel()
        # Connected just as the cancel landed: don't leak the connection.
        if connect.done() and not connect.cancelled() and connect.exception() is None:
            connect.result()[1].close()
        raise
    if not done:
        connect.cancel()
        raise asyncio.TimeoutError
    return connect.result()


class FloClient:
    """Async client for Flo server.

    Example:
        async with FloClient("localhost:9000") as client:
            await client.kv.put("key", b"value")
            value = await client.kv.get("key")
    """

    def __init__(
        self,
        endpoint: str,
        *,
        namespace: str = "default",
        timeout_ms: int = 5000,
        debug: bool = False,
        retry: RetryPolicy = DEFAULT_RETRY_POLICY,
        api_key: str | None = None,
        trusted_network: bool = False,
    ):
        """Initialize Flo client.

        Args:
            endpoint: Server endpoint in "host:port" format.
            namespace: Default namespace for operations.
            timeout_ms: Connection and operation timeout in milliseconds. A
                blocking call (block_ms) is allowed this long on
                top of its wait. A call that times out or is cancelled drops
                the connection; call reconnect() before reusing the client.
            debug: Enable debug logging.
            retry: How a request the server refused without running it
                (overloaded or unavailable, ran = no) is sent again; backoffs
                are in milliseconds. RetryPolicy(max_attempts=1) turns
                retrying off. Workers made from this client use it too.
            api_key: The key to present on connecting; ``FLO_API_KEY``,
                if set, when None. The connection isn't encrypted, so a key
                goes only to a loopback address unless ``trusted_network``.
                Workers made from this client present it too.
            trusted_network: Only trusted hosts can reach the network between
                the client and the server, so a key may cross it unencrypted.
                ``FLO_PLAINTEXT_CLIENTS=trusted-network`` says the same.

        Raises:
            InvalidApiKeyError: The text isn't a Flo key.
        """
        self._endpoint = endpoint
        self._namespace = namespace
        self._timeout = timeout_ms / 1000.0  # Convert to seconds
        self._debug = debug
        self._retry = retry
        self._api_key = resolve_api_key(api_key)
        self._trusted_network = resolve_trust(trusted_network)

        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._request_id: int = 0
        self._lock = asyncio.Lock()

        # Parse endpoint
        self._host, self._port = self._parse_endpoint(endpoint)

        # Initialize operation mixins (will be set after import to avoid circular deps)
        from .actions import ActionOperations, WorkerOperations
        from .kv import KVOperations
        from .processing import ProcessingOperations
        from .queue import QueueOperations
        from .streams import StreamOperations
        from .ts import TSOperations
        from .workflows import WorkflowOperations

        self.kv = KVOperations(self)
        self.queue = QueueOperations(self)
        self.stream = StreamOperations(self)
        self.action = ActionOperations(self)
        self.worker = WorkerOperations(self)
        self.workflow = WorkflowOperations(self)
        self.processing = ProcessingOperations(self)
        self.ts = TSOperations(self)

        if debug:
            logging.basicConfig(level=logging.DEBUG)

    @staticmethod
    def _parse_endpoint(endpoint: str) -> tuple[str, int]:
        """Parse endpoint string into host and port.

        Accepts an optional URI scheme: ``flo://`` (plaintext) is stripped and
        bare ``host:port`` remains valid. ``flos://`` (TLS) is reserved but not
        yet implemented, and any other scheme is rejected so it fails here
        rather than as a confusing DNS error at connect time.
        """
        if "://" in endpoint:
            scheme, _, rest = endpoint.partition("://")
            scheme = scheme.lower()
            if scheme == "flo":
                # Drop scheme and any trailing path/query (reserved for future use).
                endpoint = rest.split("/", 1)[0]
            elif scheme == "flos":
                raise InvalidEndpointError(f"flos:// (TLS) is not yet supported: {endpoint}")
            else:
                raise InvalidEndpointError(
                    f"Unsupported scheme {scheme}:// (expected flo:// or bare "
                    f"host:port): {endpoint}"
                )

        parts = endpoint.rsplit(":", 1)
        if len(parts) != 2:
            raise InvalidEndpointError(f"Invalid endpoint format: {endpoint} (expected host:port)")

        host = parts[0]
        try:
            port = int(parts[1])
        except ValueError as e:
            raise InvalidEndpointError(f"Invalid port: {parts[1]}") from e

        if port < 1 or port > 65535:
            raise InvalidEndpointError(f"Port out of range: {port}")

        # Handle IPv6 addresses in brackets
        if host.startswith("[") and host.endswith("]"):
            host = host[1:-1]

        return host, port

    @property
    def namespace(self) -> str:
        """Get the default namespace."""
        return self._namespace

    @property
    def is_connected(self) -> bool:
        """Check if client is connected."""
        return self._writer is not None and not self._writer.is_closing()

    async def connect(self) -> "FloClient":
        """Connect to the server.

        With a key, this also waits until the server has judged it, for at
        most 5 seconds, or the client's timeout if shorter.

        Returns:
            Self for method chaining.

        Raises:
            ConnectionFailedError: If connection fails.
            KeyOffLoopbackError: The client has a key, the server isn't on
                this machine, and the network isn't said to be trusted.
            UnauthorizedError: The server doesn't accept the key.
            UnavailableError: The server didn't know the key in time;
                connecting again may work.
        """
        try:
            await self._connect_once()
            if self._debug:
                logger.debug(f"[flo] Connected to {self._endpoint}")
            return self
        except asyncio.TimeoutError as e:
            raise ConnectionFailedError(f"Connection timeout: {self._endpoint}") from e
        except OSError as e:
            raise ConnectionFailedError(f"Connection failed: {self._endpoint} - {e}") from e

    async def close(self) -> None:
        """Close the connection."""
        async with self._lock:
            if self._writer:
                self._writer.close()
                with contextlib.suppress(Exception):
                    await self._writer.wait_closed()
                self._writer = None
                self._reader = None
                if self._debug:
                    logger.debug("[flo] Disconnected")

    def interrupt(self) -> None:
        """Forcibly close the underlying connection without acquiring the lock.

        This unblocks any in-flight ``_send_request`` that is holding the lock
        (e.g. a blocking Await). The interrupted call will raise an error, and
        the caller should reconnect before reusing the client.
        """
        writer = self._writer
        if writer is not None:
            writer.close()

    async def reconnect(self, *, timeout: float = 300.0) -> None:
        """Close and re-establish the connection with exponential back-off.

        Retries from 1 s up to 30 s intervals until *timeout* seconds elapse.

        Args:
            timeout: Maximum total time to keep retrying (default 5 min).

        Raises:
            KeyOffLoopbackError, UnauthorizedError: At once, as for connect().
        """
        async with self._lock:
            # Close existing connection. It is detached before the await so a
            # concurrent reconnect that installs its connection meanwhile
            # keeps it.
            old = self._writer
            if old:
                self._writer = None
                self._reader = None
                old.close()
                with contextlib.suppress(Exception):
                    await old.wait_closed()

        backoff = 1.0
        max_backoff = 30.0
        deadline = asyncio.get_event_loop().time() + timeout
        attempt = 0

        while True:
            attempt += 1
            try:
                await self._connect_once()
                if self._debug:
                    logger.debug(f"[flo] Reconnected to {self._endpoint} (attempt {attempt})")
                return
            except (asyncio.TimeoutError, OSError, FloError) as exc:
                if not_for_this_key(exc):
                    raise
                now = asyncio.get_event_loop().time()
                if now >= deadline:
                    raise ConnectionFailedError(
                        f"Failed to reconnect to {self._endpoint} after {attempt} attempts"
                    ) from exc
                logger.warning(
                    "[flo] Reconnect attempt %d failed: %s, retrying in %.0fs...",
                    attempt,
                    exc,
                    backoff,
                )
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, max_backoff)

    async def __aenter__(self) -> "FloClient":
        """Async context manager entry."""
        await self.connect()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: object,
    ) -> None:
        """Async context manager exit."""
        await self.close()

    def _next_request_id(self) -> int:
        """Get next request ID."""
        self._request_id += 1
        return self._request_id

    @staticmethod
    def _server_wait_ms(op_code: OpCode, value: bytes, options: bytes) -> int:
        """How long the server may hold this request before answering."""
        if op_code == OpCode.KV_GET:
            # kv.get's body opens with wait_ms: [present:u8][u64].
            if len(value) >= 9 and value[0] == 1:
                return int.from_bytes(value[1:9], "little")
            return 0
        if op_code == OpCode.ACTION_AWAIT:
            return await_block_ms(value)
        if op_code == OpCode.QUEUE_DEQUEUE:
            return dequeue_block_ms(value)
        if op_code in (OpCode.WORKFLOW_HISTORY, OpCode.ACTION_HISTORY):
            return RUN_HISTORY_HOLD_MS
        waits = [
            opt.as_u32() or 0 for opt in OptionsIterator(options) if opt.tag == OptionTag.BLOCK_MS
        ]
        return max(waits, default=0)

    async def _send_request(
        self,
        op_code: OpCode,
        namespace: str,
        key: bytes,
        value: bytes,
        options: bytes = b"",
    ) -> RawResponse:
        """Send a request and wait for its response, sending it again as the
        retry policy allows while the server refuses it without running it.

        Each try is a new request with a new id. The wait between tries is
        taken outside the connection lock, so other calls proceed meanwhile.
        What passes in moments is waited out for up to 5 seconds, however many
        tries that takes.
        """
        wait = _policy_backoff(self._retry)
        now = asyncio.get_running_loop().time
        until: float | None = None
        attempt = 1
        while True:
            response = await self._send_once(op_code, namespace, key, value, options)
            if self._retry.max_attempts <= 1 or not _refused_unrun(response.status, response.data):
                return response
            d = wait.next()
            if _passes_soon(response.data):
                if until is None:
                    until = now() + min(_PASSES_WITHIN_S, self._timeout)
                left = until - now()
                if left <= 0:
                    return response
                d = min(d, left)
            else:
                attempt += 1
                if attempt > self._retry.max_attempts:
                    return response
            if self._debug:
                logger.debug(f"[flo] {response.status.name}, not run: retrying in {d:.3f}s")
            await asyncio.sleep(d)

    async def _send_once(
        self,
        op_code: OpCode,
        namespace: str,
        key: bytes,
        value: bytes,
        options: bytes = b"",
    ) -> RawResponse:
        """Send a request, under a new request id, and wait for its response.

        Args:
            op_code: Operation code.
            namespace: Namespace for the operation.
            key: Key bytes.
            value: Value bytes.
            options: TLV-encoded options.

        Returns:
            RawResponse with status and data.

        Raises:
            NotConnectedError: If not connected.
            UnexpectedEofError: If connection closed unexpectedly.
        """
        if self._writer is None or self._reader is None:
            raise NotConnectedError("Not connected to server")

        async with self._lock:
            # A call that held the lock before this one may have dropped the
            # connection.
            if self._writer is None or self._reader is None:
                raise NotConnectedError("Not connected to server")
            if not self.is_connected:
                await self._raise_refusal(self._reader)
                raise NotConnectedError("Not connected to server")
            request_id = self._next_request_id()

            # Serialize request
            request = serialize_request(
                request_id=request_id,
                op_code=op_code,
                namespace=namespace.encode("utf-8"),
                key=key,
                value=value,
                options=options,
            )

            if self._debug:
                logger.debug(f"[flo] -> {op_code.name} ns={namespace} key={key!r}")

            # The server may hold a blocking request for its whole wait, so it
            # gets the operation timeout on top of that wait.
            read_timeout = self._timeout + self._server_wait_ms(op_code, value, options) / 1000.0
            writer, reader = self._writer, self._reader
            try:
                response = await self._exchange(
                    reader, writer, request, request_id, op_code, read_timeout
                )
            except BaseException:
                # The reply to an abandoned request (timed out, cancelled, cut
                # off mid-frame) may still arrive and would be read as the
                # answer to the next one, and after a corrupt or mismatched
                # frame the stream position is unknown, so the connection is
                # dropped; the caller reconnects.
                writer.close()
                # reconnect() swaps the connection outside the lock.
                if self._writer is writer:
                    self._writer = None
                    self._reader = None
                raise

            if self._debug:
                logger.debug(f"[flo] <- {response.status.name} {len(response.data)} bytes")

            return response

    async def _exchange(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        request: bytes,
        request_id: int,
        op_code: OpCode,
        timeout: float,
    ) -> RawResponse:
        """Send a request on a connection nothing else uses meanwhile, and
        wait at most timeout seconds for its answer to begin. After an
        exception the connection can't be used again."""
        writer.write(request)
        # A server that closed on this client may have said why first.
        with contextlib.suppress(ConnectionError):
            await writer.drain()

        try:
            header_data = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), timeout=timeout)
        except asyncio.IncompleteReadError as e:
            raise UnexpectedEofError("Connection closed while reading response header") from e
        except asyncio.TimeoutError as e:
            raise RequestTimeoutError(f"No response to {op_code.name}") from e

        status, data_len, resp_request_id, crc, stale = parse_response_header(header_data)

        if data_len > 0:
            try:
                response_data = await asyncio.wait_for(
                    reader.readexactly(data_len), timeout=self._timeout
                )
            except asyncio.IncompleteReadError as e:
                raise UnexpectedEofError("Connection closed while reading response data") from e
            except asyncio.TimeoutError as e:
                raise RequestTimeoutError(f"Response to {op_code.name} stalled mid-frame") from e
        else:
            response_data = b""

        computed_crc = compute_crc32c(header_data, response_data)
        if computed_crc != crc:
            raise InvalidChecksumError(f"CRC32C mismatch: 0x{computed_crc:08X} != 0x{crc:08X}")
        if resp_request_id == 0:
            # The server answers a request it could not parse with id 0, as it
            # does a connection it won't take or keep, and then closes; surface
            # its error.
            raise_for_status(status, response_data)
        if resp_request_id != request_id:
            raise ProtocolError(f"Response is for request {resp_request_id}, expected {request_id}")
        return RawResponse(
            status=status, data=response_data, request_id=resp_request_id, stale=stale
        )

    async def _show_key(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, deadline: float
    ) -> None:
        """Present the client's key, if it has one, on a new connection, and
        return once the server accepts it.

        The server closes a connection that shows no key soon, so this doesn't
        wait for the first request.
        """
        if self._api_key is None:
            return
        # Judged by the address reached, never the name given: a name can
        # point anywhere.
        if not self._trusted_network:
            address = peer_address(writer)
            if not is_loopback(address):
                raise KeyOffLoopbackError(address)
        now = asyncio.get_running_loop().time
        until = min(deadline, now() + _PASSES_WITHIN_S)
        wait = _policy_backoff(DEFAULT_RETRY_POLICY)
        asked = False
        behind = _key_error(
            UnavailableError(
                "the server doesn't know this key yet: try again, and check the key if that lasts"
            ),
            Reason.KEYS_BEHIND,
        )
        while True:
            request_id = self._next_request_id()
            request = serialize_request(
                request_id=request_id, op_code=OpCode.SYSTEM_AUTH, namespace=b"", key=b"", value=b""
            )
            if not asked:
                request = with_key(request, self._api_key)
            try:
                response = await self._exchange(
                    reader,
                    writer,
                    request,
                    request_id,
                    OpCode.SYSTEM_AUTH,
                    max(0.0, deadline - now()),
                )
            except asyncio.TimeoutError:
                # What ran out is the wait for the key.
                if asked:
                    raise behind from None
                raise
            asked = True
            raise_for_status(response.status, response.data)
            state = response.data[0] if response.data else None
            if state == _KEY_OK:
                return
            if state == _KEY_BAD:
                raise _key_error(
                    UnauthorizedError("the server doesn't accept this key"), Reason.BAD_KEY
                )
            if state != _KEY_UNSETTLED:
                raise ProtocolError(f"Not a key's state: {state}")
            # No time to ask again after the wait.
            d = wait.next()
            if until - now() <= d:
                raise behind
            await asyncio.sleep(d)

    async def _connect_once(self) -> None:
        """Open a connection, show it the key, and make it the client's."""
        deadline = asyncio.get_running_loop().time() + self._timeout
        reader, writer = await _open_within(self._host, self._port, self._timeout)
        try:
            await self._show_key(reader, writer, deadline)
        except BaseException:
            writer.close()
            raise
        # A concurrent reconnect may have installed its connection first;
        # close it rather than leak it.
        replaced = self._writer
        self._reader, self._writer = reader, writer
        if replaced is not None:
            replaced.close()

    async def _raise_refusal(self, reader: asyncio.StreamReader) -> None:
        """Raise the error the server closed this connection with, if it sent one."""
        try:
            header = await asyncio.wait_for(reader.readexactly(HEADER_SIZE), self._timeout)
            status, data_len, request_id, crc, _ = parse_response_header(header)
            data = await asyncio.wait_for(reader.readexactly(data_len), self._timeout)
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, ProtocolError):
            return
        if request_id == 0 and compute_crc32c(header, data) == crc:
            raise_for_status(status, data)

    async def _send_and_check(
        self,
        op_code: OpCode,
        namespace: str,
        key: bytes,
        value: bytes,
        options: bytes = b"",
        *,
        allow_not_found: bool = False,
    ) -> RawResponse:
        """Send request and check response status.

        Args:
            op_code: Operation code.
            namespace: Namespace for the operation.
            key: Key bytes.
            value: Value bytes.
            options: TLV-encoded options.
            allow_not_found: If True, don't raise for NOT_FOUND status.

        Returns:
            RawResponse with status and data.

        Raises:
            ServerError: If server returns error status.
        """
        response = await self._send_request(op_code, namespace, key, value, options)

        if response.status == StatusCode.OK:
            return response

        if allow_not_found and response.status == StatusCode.NOT_FOUND:
            return response

        try:
            raise_for_status(response.status, response.data)
        except ServerError as e:
            e.stale = response.stale
            raise
        return response  # Unreachable, but makes type checker happy

    def get_namespace(self, override: str | None) -> str:
        """Get effective namespace, using override if provided."""
        return override if override is not None else self._namespace

    def new_action_worker(
        self,
        *,
        worker_id: str | None = None,
        concurrency: int = 10,
        action_timeout: float = 300.0,
        block_ms: int = _DEFAULT_WORKER_BLOCK_MS,
        auto_touch: bool = False,
    ) -> "ActionWorker":
        """Create a new ActionWorker from this client.

        The worker inherits the client's endpoint and namespace, and creates
        a dedicated connection for polling tasks.

        Args:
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

        Returns:
            A new ActionWorker instance ready to register actions and start.

        Example::

            async with FloClient("localhost:3000", namespace="myapp") as client:
                worker = client.new_action_worker(concurrency=5)
                worker.register_action("process-order", process_order)
                async with worker:
                    await worker.start()
        """
        from .worker import ActionWorker

        return ActionWorker(
            self,
            worker_id=worker_id,
            concurrency=concurrency,
            action_timeout=action_timeout,
            block_ms=block_ms,
            auto_touch=auto_touch,
        )

    def new_stream_worker(
        self,
        *,
        stream: str,
        group: str,
        handler: "StreamRecordHandler",
        consumer: str | None = None,
        worker_id: str | None = None,
        concurrency: int = 10,
        batch_size: int = 10,
        block_ms: int = _DEFAULT_WORKER_BLOCK_MS,
        message_timeout: float = 300.0,
        ack_timeout_ms: int | None = None,
        max_deliver: int | None = None,
        auto_touch: bool = False,
    ) -> "StreamWorker":
        """Create a new StreamWorker from this client.

        The worker reads a consumer group on the specified stream and
        dispatches its records to the handler. Each record is acked on
        success and nacked on error; one not acked within the group's lease
        is delivered again.

        Args:
            stream: Stream name to consume from.
            group: Consumer group name.
            handler: Async callable that processes each StreamContext.
            consumer: Consumer ID (auto-generated if not provided).
            worker_id: Unique worker identifier (auto-generated if not provided).
            concurrency: Maximum number of concurrent record handlers.
            batch_size: Records to read per poll, 1..100.
            block_ms: Long-poll wait per read in milliseconds, at most 300000.
                0 means the 30000 default.
            message_timeout: Timeout for record handlers in seconds.
            ack_timeout_ms: The group's lease, 5000..43200000. With it or
                ``max_deliver``, the worker creates the group at start, and
                fails if it exists with other settings.
            max_deliver: Nacks or expiries before a record is dead, 1..255.
            auto_touch: Touch each record every sixth of the group's lease
                while its handler runs, so a long handler keeps its record.

        Returns:
            A new StreamWorker instance ready to start.

        Example:
            async def process_event(ctx):
                event = ctx.json()
                print(f"Got: {event}")

            worker = client.new_stream_worker(
                stream="events", group="processors", handler=process_event
            )
            await worker.start()
        """
        from .worker import StreamWorker

        return StreamWorker(
            self,
            handler,
            stream=stream,
            group=group,
            consumer=consumer,
            worker_id=worker_id,
            concurrency=concurrency,
            batch_size=batch_size,
            block_ms=block_ms,
            message_timeout=message_timeout,
            ack_timeout_ms=ack_timeout_ms,
            max_deliver=max_deliver,
            auto_touch=auto_touch,
        )
