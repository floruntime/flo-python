"""Flo Workflow Operations

Workflow operations: create, start, signal, cancel, status, history,
list runs, list definitions, disable, enable, sync.
"""

from __future__ import annotations

import os
import re
import struct
from typing import TYPE_CHECKING, Any

from .exceptions import IncompleteResponseError, ValidationError
from .kv_body import decode_empty_answer, decode_run_history_answer, encode_run_history_body
from .types import (
    OpCode,
    RunHistoryOptions,
    RunHistoryPage,
    StatusCode,
    WorkflowCancelOptions,
    WorkflowCreateOptions,
    WorkflowDefinitionEntry,
    WorkflowDisableOptions,
    WorkflowEnableOptions,
    WorkflowGetDefinitionOptions,
    WorkflowListDefinitionsOptions,
    WorkflowListDefinitionsResult,
    WorkflowListRunsOptions,
    WorkflowListRunsResult,
    WorkflowRunEntry,
    WorkflowSignalOptions,
    WorkflowStartOptions,
    WorkflowStatusOptions,
    WorkflowSyncOptions,
    WorkflowSyncResult,
)

if TYPE_CHECKING:
    from .client import FloClient


class WorkflowOperations:
    """Workflow operations for the Flo client."""

    def __init__(self, client: FloClient) -> None:
        self._client = client

    # =========================================================================
    # Core Operations
    # =========================================================================

    async def create(
        self, name: str, yaml: str | bytes, options: WorkflowCreateOptions | None = None
    ) -> None:
        """Create (or replace) a workflow from a YAML definition.

        The server refuses a definition whose ``version`` is over 256 bytes.
        """
        opts = options or WorkflowCreateOptions()
        namespace = self._client.get_namespace(opts.namespace)

        yaml_bytes = yaml.encode("utf-8") if isinstance(yaml, str) else yaml

        await self._client._send_and_check(
            OpCode.WORKFLOW_CREATE,
            namespace,
            name.encode("utf-8"),
            yaml_bytes,
        )

    async def get_definition(
        self, name: str, options: WorkflowGetDefinitionOptions | None = None
    ) -> str | None:
        """Get the YAML definition of a workflow. Returns None if not found.

        Raises:
            NoNamespaceError: The namespace was never created.
        """
        opts = options or WorkflowGetDefinitionOptions()
        namespace = self._client.get_namespace(opts.namespace)

        value = opts.version.encode("utf-8") if opts.version else b""

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_GET_DEFINITION,
            namespace,
            name.encode("utf-8"),
            value,
            allow_not_found=True,
        )

        if resp.status == StatusCode.NOT_FOUND:
            return None

        return resp.data.decode("utf-8")

    async def start(
        self,
        name: str,
        input_data: str | bytes | None = None,
        options: WorkflowStartOptions | None = None,
    ) -> str:
        """Start a workflow run. Returns the run ID."""
        opts = options or WorkflowStartOptions()
        namespace = self._client.get_namespace(opts.namespace)

        input_bytes = b""
        if input_data is not None:
            input_bytes = input_data.encode("utf-8") if isinstance(input_data, str) else input_data

        # Wire format: [ver_len:u16][ver]?[has_idem:u8][idem_len:u16]?[idem]?
        #              [has_rid:u8][rid_len:u16]?[rid]?[input...]
        parts = bytearray()

        # Version prefix
        if opts.version:
            ver_bytes = opts.version.encode("utf-8")
            parts.extend(struct.pack("<H", len(ver_bytes)))
            parts.extend(ver_bytes)
        else:
            parts.extend(struct.pack("<H", 0))

        # Idempotency key
        if opts.idempotency_key:
            idem_bytes = opts.idempotency_key.encode("utf-8")
            parts.append(1)
            parts.extend(struct.pack("<H", len(idem_bytes)))
            parts.extend(idem_bytes)
        else:
            parts.append(0)

        # Explicit run ID
        if opts.run_id:
            rid_bytes = opts.run_id.encode("utf-8")
            parts.append(1)
            parts.extend(struct.pack("<H", len(rid_bytes)))
            parts.extend(rid_bytes)
        else:
            parts.append(0)

        # Input payload
        parts.extend(input_bytes)

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_START,
            namespace,
            name.encode("utf-8"),
            bytes(parts),
        )

        return resp.data.decode("utf-8")

    async def status(
        self, run_id: str, options: WorkflowStatusOptions | None = None
    ) -> dict[str, Any]:
        """Get the status of a workflow run, as a dict.

        Keys: ``run_id``, ``workflow``, ``version``, ``status``,
        ``current_step``, ``input``, ``created_at``, then ``started_at``,
        ``completed_at`` and ``wait_signal`` when set, ``output`` once the run
        has one, and ``output_truncated``. An ended run's ``input`` is empty
        and its ``output`` only its first 256 bytes; with ``output_truncated``
        the whole is the run's ``workflow_output`` history event.

        Raises:
            NotFoundError: No run has that id.
        """
        opts = options or WorkflowStatusOptions()
        namespace = self._client.get_namespace(opts.namespace)

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_STATUS,
            namespace,
            run_id.encode("utf-8"),
            b"",
        )
        return _parse_status(resp.data)

    async def signal(
        self,
        run_id: str,
        signal_name: str,
        data: str | bytes | None = None,
        options: WorkflowSignalOptions | None = None,
    ) -> None:
        """Send a signal to a running workflow.

        Each signal ends one wait: a wait takes the oldest signal of its type
        the run holds. The run keeps signals no wait has taken (at most 64;
        one more is refused) until a wait takes them or the run ends. A
        signal's type is at most 256 bytes.
        """
        opts = options or WorkflowSignalOptions()
        namespace = self._client.get_namespace(opts.namespace)

        sig_bytes = signal_name.encode("utf-8")
        data_bytes = b""
        if data is not None:
            data_bytes = data.encode("utf-8") if isinstance(data, str) else data

        value = bytearray()
        value.extend(struct.pack("<H", len(sig_bytes)))
        value.extend(sig_bytes)
        value.extend(data_bytes)

        await self._client._send_and_check(
            OpCode.WORKFLOW_SIGNAL,
            namespace,
            run_id.encode("utf-8"),
            bytes(value),
        )

    async def cancel(
        self,
        run_id: str,
        reason: str | None = None,
        options: WorkflowCancelOptions | None = None,
    ) -> None:
        """Cancel a running workflow."""
        opts = options or WorkflowCancelOptions()
        namespace = self._client.get_namespace(opts.namespace)

        value = reason.encode("utf-8") if reason else b""

        await self._client._send_and_check(
            OpCode.WORKFLOW_CANCEL,
            namespace,
            run_id.encode("utf-8"),
            value,
        )

    async def run_delete(self, run_id: str, namespace: str | None = None) -> None:
        """Delete an ended run and its history; its id and idempotency key
        may then start a new run.

        Raises:
            BadRequestError: The run hasn't ended (``reason`` is
                ``Reason.RUN_LIVE``); cancel it first.
            NotFoundError: No run has that id, a delete resent after it
                applied included.
        """
        response = await self._client._send_and_check(
            OpCode.WORKFLOW_RUN_DELETE,
            self._client.get_namespace(namespace),
            run_id.encode("utf-8"),
            b"",
        )
        decode_empty_answer("workflow.run_delete", response.data)

    async def history(
        self, run_id: str, options: RunHistoryOptions | None = None
    ) -> RunHistoryPage:
        """One page of a workflow run's history: what happened to it, in order.

        Page by passing the page's ``cursor`` back until ``has_more`` is
        False. The server may hold the read up to 5 s while the run's history
        catches up.

        Raises:
            ValidationError: ``limit`` is outside 1..1000.
            NotFoundError: No run has that id.
        """
        opts = options or RunHistoryOptions()
        namespace = self._client.get_namespace(opts.namespace)

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_HISTORY,
            namespace,
            run_id.encode("utf-8"),
            encode_run_history_body(opts.limit, opts.cursor, opts.newest_first),
        )
        return decode_run_history_answer("workflow.history", resp.data)

    async def list_runs(
        self, options: WorkflowListRunsOptions | None = None
    ) -> WorkflowListRunsResult:
        """List one page of workflow runs, newest first.

        Args:
            options: The workflow (None for every workflow's runs), status and
                search filters, limit, and cursor (the last page's ``cursor``;
                None starts).

        Returns:
            WorkflowListRunsResult with the page's runs and the next page's
            cursor, None on the last page. Page until ``has_more`` is False,
            not until a page comes back short or empty.
        """
        opts = options or WorkflowListRunsOptions()
        namespace = self._client.get_namespace(opts.namespace)

        key = opts.workflow_name.encode("utf-8") if opts.workflow_name else b""

        # [limit:u32][status_len:u16][status][cursor_len:u16][cursor]
        # [search_len:u16][search], every field sent, an empty one as length 0.
        if not 0 <= opts.limit <= 0xFFFFFFFF:
            raise ValidationError(f"limit must be 0 to 4294967295, not {opts.limit}")
        value = bytearray(struct.pack("<I", opts.limit))
        for field in (
            opts.status.encode("utf-8") if opts.status else b"",
            opts.cursor or b"",
            opts.search.encode("utf-8") if opts.search else b"",
        ):
            value.extend(struct.pack("<H", len(field)))
            value.extend(field)

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_LIST_RUNS,
            namespace,
            key,
            bytes(value),
        )
        runs, cursor = _parse_run_list(resp.data)
        return WorkflowListRunsResult(runs=runs, cursor=cursor)

    async def list_definitions(
        self, options: WorkflowListDefinitionsOptions | None = None
    ) -> WorkflowListDefinitionsResult:
        """List one page of workflow definitions.

        Args:
            options: The page's limit and cursor (the last page's ``cursor``;
                None starts).

        Returns:
            WorkflowListDefinitionsResult with the page's definitions and the
            next page's cursor, None on the last page. Page until ``has_more``
            is False, not until a page comes back short.
        """
        opts = options or WorkflowListDefinitionsOptions()
        namespace = self._client.get_namespace(opts.namespace)

        # Wire format: [limit:u32][cursor...]
        value = struct.pack("<I", opts.limit) + (opts.cursor or b"")

        resp = await self._client._send_and_check(
            OpCode.WORKFLOW_LIST_DEFINITIONS,
            namespace,
            b"",
            value,
        )
        entries, cursor = _parse_definition_list(resp.data)
        return WorkflowListDefinitionsResult(definitions=entries, cursor=cursor)

    async def disable(self, name: str, options: WorkflowDisableOptions | None = None) -> None:
        """Disable a workflow definition (prevents new runs)."""
        opts = options or WorkflowDisableOptions()
        namespace = self._client.get_namespace(opts.namespace)

        await self._client._send_and_check(
            OpCode.WORKFLOW_DISABLE,
            namespace,
            name.encode("utf-8"),
            b"",
        )

    async def enable(self, name: str, options: WorkflowEnableOptions | None = None) -> None:
        """Re-enable a disabled workflow definition."""
        opts = options or WorkflowEnableOptions()
        namespace = self._client.get_namespace(opts.namespace)

        await self._client._send_and_check(
            OpCode.WORKFLOW_ENABLE,
            namespace,
            name.encode("utf-8"),
            b"",
        )

    # =========================================================================
    # Declarative Sync
    # =========================================================================

    async def sync(
        self, yaml: str, options: WorkflowSyncOptions | None = None
    ) -> WorkflowSyncResult:
        """Declarative, idempotent sync of a workflow YAML string.

        Safe to call on every startup. Compares versions:
        - Not found → creates
        - Same version → no-op ("unchanged")
        - Different version → updates (upsert)
        """
        opts = options or WorkflowSyncOptions()
        name, version, description = _extract_workflow_meta(yaml)
        namespace = self._client.get_namespace(opts.namespace)

        existing = await self.get_definition(
            name, WorkflowGetDefinitionOptions(namespace=namespace)
        )

        if existing is not None:
            existing_version = _extract_yaml_field(existing, "version")
            if existing_version == version:
                return WorkflowSyncResult(
                    name=name,
                    version=version,
                    description=description,
                    action="unchanged",
                )

        await self.create(name, yaml, WorkflowCreateOptions(namespace=namespace))

        action = "updated" if existing is not None else "created"
        return WorkflowSyncResult(
            name=name,
            version=version,
            description=description,
            action=action,
        )

    async def sync_bytes(
        self, yaml: bytes, options: WorkflowSyncOptions | None = None
    ) -> WorkflowSyncResult:
        """Sync raw YAML bytes."""
        return await self.sync(yaml.decode("utf-8"), options)

    async def sync_dir(
        self, dir_path: str, options: WorkflowSyncOptions | None = None
    ) -> list[WorkflowSyncResult]:
        """Sync all YAML files in a directory."""
        results: list[WorkflowSyncResult] = []
        for entry in sorted(os.listdir(dir_path)):
            if entry.endswith((".yaml", ".yml")):
                file_path = os.path.join(dir_path, entry)
                with open(file_path) as f:
                    yaml_content = f.read()
                result = await self.sync(yaml_content, options)
                results.append(result)
        return results


_STATUS_NAMES = (
    "pending",
    "running",
    "waiting",
    "completed",
    "failed",
    "cancelled",
    "timed_out",
)


def _parse_status(data: bytes) -> dict[str, Any]:
    """workflow.status's answer.

    Wire format: [run_id_len:u16][run_id][workflow_len:u16][workflow]
                 [version_len:u16][version][status:u8][step_len:u16][step]
                 [input_len:u32][input][created_at:i64]
                 [has_started:u8][started_at:i64]?[has_completed:u8][completed_at:i64]?
                 [has_wait_signal:u8]([signal_len:u16][signal])?
                 [has_output:u8]([output_len:u32][output][output_truncated:u8])?
    """
    pos = 0

    def take(n: int) -> bytes:
        nonlocal pos
        if pos + n > len(data):
            raise IncompleteResponseError("workflow.status answer is truncated")
        b = data[pos : pos + n]
        pos += n
        return b

    def flag() -> bool:
        b = take(1)[0]
        if b > 1:
            raise IncompleteResponseError(f"workflow.status answer has a bool of {b}")
        return b == 1

    def read_str() -> str:
        (n,) = struct.unpack("<H", take(2))
        try:
            return take(n).decode("utf-8")
        except UnicodeDecodeError as e:
            raise IncompleteResponseError(
                "workflow.status answer has a field that isn't UTF-8"
            ) from e

    def i64() -> int:
        return int(struct.unpack("<q", take(8))[0])

    result: dict[str, Any] = {"run_id": read_str(), "workflow": read_str(), "version": read_str()}
    code = take(1)[0]
    result["status"] = _STATUS_NAMES[code] if code < len(_STATUS_NAMES) else f"unknown({code})"
    result["current_step"] = read_str()
    (input_len,) = struct.unpack("<I", take(4))
    result["input"] = take(input_len)
    result["created_at"] = i64()
    if flag():
        result["started_at"] = i64()
    if flag():
        result["completed_at"] = i64()
    if flag():
        result["wait_signal"] = read_str()
    result["output_truncated"] = False
    if flag():
        (output_len,) = struct.unpack("<I", take(4))
        result["output"] = take(output_len)
        result["output_truncated"] = flag()
    if pos != len(data):
        raise IncompleteResponseError(
            f"workflow.status answer has {len(data) - pos} bytes after the output"
        )
    return result


# A page holds at most this many entries; a larger count is a corrupt answer.
_MAX_DEFINITION_LIST = 1024
_MAX_RUN_LIST = 1024


def _parse_run_list(data: bytes) -> tuple[list[WorkflowRunEntry], bytes | None]:
    """The page's runs and the next page's cursor, None on the last page.

    Wire format: [count:u32]([run_id_len:u16][run_id][workflow_len:u16][workflow]
                 [status_len:u16][status][created_at:i64])*
                 [has_more:u8][cursor_len:u16][cursor]
    """
    pos = 0

    def take(n: int) -> bytes:
        nonlocal pos
        if pos + n > len(data):
            raise IncompleteResponseError("workflow.list_runs answer is truncated")
        b = data[pos : pos + n]
        pos += n
        return b

    def read_str() -> str:
        (n,) = struct.unpack("<H", take(2))
        try:
            return take(n).decode("utf-8")
        except UnicodeDecodeError as e:
            raise IncompleteResponseError(
                "workflow.list_runs answer has a field that isn't UTF-8"
            ) from e

    (count,) = struct.unpack("<I", take(4))
    if count > _MAX_RUN_LIST:
        raise IncompleteResponseError(f"workflow.list_runs answer lists {count} runs")
    runs: list[WorkflowRunEntry] = []
    for _ in range(count):
        run_id = read_str()
        workflow = read_str()
        status = read_str()
        (created_at,) = struct.unpack("<q", take(8))
        runs.append(
            WorkflowRunEntry(run_id=run_id, workflow=workflow, status=status, created_at=created_at)
        )

    has_more = take(1)[0]
    if has_more > 1:
        raise IncompleteResponseError(f"workflow.list_runs answer has a has_more of {has_more}")
    (cursor_len,) = struct.unpack("<H", take(2))
    cursor = take(cursor_len)
    if pos != len(data):
        raise IncompleteResponseError(
            f"workflow.list_runs answer has {len(data) - pos} bytes after the cursor"
        )
    if has_more and not cursor:
        raise IncompleteResponseError("workflow.list_runs answer has more pages but no cursor")
    if not has_more and cursor:
        raise IncompleteResponseError("workflow.list_runs answer has a cursor on its last page")
    return runs, cursor if has_more else None


def _parse_definition_list(
    data: bytes,
) -> tuple[list[WorkflowDefinitionEntry], bytes | None]:
    """The page's definitions and the next page's cursor, None on the last page.

    Wire format: [count:u32]([name_len:u16][name][version_len:u16][version]
                 [created_at:i64][enabled:u8])*[has_more:u8][cursor_len:u16][cursor]
    """
    pos = 0

    def take(n: int) -> bytes:
        nonlocal pos
        if pos + n > len(data):
            raise IncompleteResponseError("workflow.list_definitions answer is truncated")
        b = data[pos : pos + n]
        pos += n
        return b

    def read_str() -> str:
        (n,) = struct.unpack("<H", take(2))
        try:
            return take(n).decode("utf-8")
        except UnicodeDecodeError as e:
            raise IncompleteResponseError(
                "workflow.list_definitions answer has a field that isn't UTF-8"
            ) from e

    (count,) = struct.unpack("<I", take(4))
    if count > _MAX_DEFINITION_LIST:
        raise IncompleteResponseError(f"workflow.list_definitions answer lists {count} definitions")
    entries: list[WorkflowDefinitionEntry] = []
    for _ in range(count):
        name = read_str()
        version = read_str()
        created_at, enabled = struct.unpack("<qB", take(9))
        if enabled > 1:
            raise IncompleteResponseError(
                f"workflow.list_definitions answer has an enabled of {enabled}"
            )
        entries.append(
            WorkflowDefinitionEntry(
                name=name, version=version, created_at=created_at, enabled=enabled == 1
            )
        )

    has_more = take(1)[0]
    if has_more > 1:
        raise IncompleteResponseError(
            f"workflow.list_definitions answer has a has_more of {has_more}"
        )
    (cursor_len,) = struct.unpack("<H", take(2))
    cursor = take(cursor_len)
    if pos != len(data):
        raise IncompleteResponseError(
            f"workflow.list_definitions answer has {len(data) - pos} bytes after the cursor"
        )
    if has_more and not cursor:
        raise IncompleteResponseError(
            "workflow.list_definitions answer has more pages but no cursor"
        )
    if not has_more and cursor:
        raise IncompleteResponseError(
            "workflow.list_definitions answer has a cursor on its last page"
        )
    return entries, cursor if has_more else None


# =============================================================================
# YAML Metadata Extraction (lightweight — no full parser needed)
# =============================================================================

_YAML_FIELD_RE = re.compile(r"""^\s*['"]?(\w+)['"]?\s*:\s*['"]?([^'"#\n]+?)['"]?\s*(?:#.*)?$""")


def _extract_yaml_field(yaml: str, field: str) -> str | None:
    """Extract a top-level scalar field from YAML."""
    for line in yaml.split("\n"):
        m = _YAML_FIELD_RE.match(line)
        if m and m.group(1) == field:
            return m.group(2).strip()
    return None


def _extract_workflow_meta(yaml: str) -> tuple[str, str, str]:
    """Extract name, version, and description from workflow YAML."""
    name = _extract_yaml_field(yaml, "name")
    version = _extract_yaml_field(yaml, "version")
    description = _extract_yaml_field(yaml, "description") or ""
    if not name:
        raise ValueError("flo: workflow YAML missing required 'name' field")
    if not version:
        raise ValueError("flo: workflow YAML missing required 'version' field")
    return name, version, description
