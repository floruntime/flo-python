"""Workflow runs on a multi-shard server: a run list pages through every run
once, newest first, and a run started with the caller's id is found by it."""

import secrets
import uuid

import pytest

from flo import (
    FloClient,
    RunHistoryOptions,
    WorkflowCancelOptions,
    WorkflowCreateOptions,
    WorkflowListRunsOptions,
    WorkflowRunEntry,
    WorkflowSignalOptions,
    WorkflowStartOptions,
    WorkflowStatusOptions,
)
from flo.exceptions import BadRequestError, ConflictError, NotFoundError
from flo.types import Reason

LIMIT = 3

# Every run waits for a signal no test sends, so it stays live. (A step whose
# action no one registered would wait too, but only up to the server's
# missing-action wait, ten minutes by default.)
WORKFLOW_YAML = """\
kind: Workflow
name: {name}
version: "1.0.0"
terminals:
  Approved:
    status: completed
  Rejected:
    status: failed
start:
  wait_for_signal:
    type: never-sent
    timeout_ms: 600000
  transitions:
    success: Approved
    timeout: Rejected
"""


def fresh_namespace() -> str:
    return f"py-runs-{secrets.token_hex(4)}"


async def create(client: FloClient, ns: str, name: str) -> None:
    await client.workflow.create(
        name, WORKFLOW_YAML.format(name=name), WorkflowCreateOptions(namespace=ns)
    )


async def list_all(client: FloClient, ns: str, workflow: str | None) -> list[WorkflowRunEntry]:
    """Every run across the pages, paging only by has_more and the cursor."""
    runs: list[WorkflowRunEntry] = []
    cursor: bytes | None = None
    for _ in range(1000):
        page = await client.workflow.list_runs(
            WorkflowListRunsOptions(
                namespace=ns, workflow_name=workflow, limit=LIMIT, cursor=cursor
            )
        )
        assert len(page.runs) <= LIMIT, f"a page holds {len(page.runs)} runs, limit {LIMIT}"
        runs.extend(page.runs)
        if not page.has_more:
            return runs
        cursor = page.cursor
    pytest.fail("the cursor never ran out")


def assert_newest_first(runs: list[WorkflowRunEntry]) -> None:
    order = [(-r.created_at, r.run_id) for r in runs]
    assert order == sorted(order), "runs are not newest first (then by id)"


async def test_a_run_is_deleted_only_once_it_ends(client: FloClient) -> None:
    ns = fresh_namespace()
    await create(client, ns, "rd-wf")
    run_id = await client.workflow.start("rd-wf", "{}", WorkflowStartOptions(namespace=ns))
    with pytest.raises(BadRequestError) as refused:
        await client.workflow.run_delete(run_id, ns)
    assert refused.value.reason == Reason.RUN_LIVE
    await client.workflow.cancel(run_id, options=WorkflowCancelOptions(namespace=ns))
    await client.workflow.run_delete(run_id, ns)
    with pytest.raises(NotFoundError):
        await client.workflow.status(run_id, WorkflowStatusOptions(namespace=ns))
    with pytest.raises(NotFoundError):
        await client.workflow.run_delete(run_id, ns)


async def test_a_run_by_a_chosen_id_is_deleted_on_any_shard_and_its_id_starts_again(
    client: FloClient,
) -> None:
    ns = fresh_namespace()
    for w in "abcdef":
        name, run_id = f"rdc-{w}", f"chosen-{w}"
        await create(client, ns, name)
        started = await client.workflow.start(
            name, "{}", WorkflowStartOptions(namespace=ns, run_id=run_id)
        )
        assert started == run_id
        with pytest.raises(BadRequestError) as refused:
            await client.workflow.run_delete(run_id, ns)
        assert refused.value.reason == Reason.RUN_LIVE
        await client.workflow.cancel(run_id, options=WorkflowCancelOptions(namespace=ns))
        await client.workflow.run_delete(run_id, ns)
        with pytest.raises(NotFoundError):
            await client.workflow.status(run_id, WorkflowStatusOptions(namespace=ns))
        with pytest.raises(NotFoundError):
            await client.workflow.run_delete(run_id, ns)
        again = await client.workflow.start(
            name, "{}", WorkflowStartOptions(namespace=ns, run_id=run_id)
        )
        assert again == run_id


async def test_list_runs_pages_every_run_once_newest_first(client: FloClient) -> None:
    ns = fresh_namespace()
    want: dict[str, str] = {}  # run id -> workflow
    for w in range(3):
        name = f"wf-{w}"
        await create(client, ns, name)
        for _ in range(8):
            want[await client.workflow.start(name, "{}", WorkflowStartOptions(namespace=ns))] = name

    runs = await list_all(client, ns, None)
    ids = [r.run_id for r in runs]
    dups = sorted({i for i in ids if ids.count(i) > 1})
    assert not dups, f"listed more than once: {dups}"
    assert {r.run_id: r.workflow for r in runs} == want
    assert_newest_first(runs)

    for name in ("wf-0", "wf-2"):
        runs = await list_all(client, ns, name)
        assert sorted(r.run_id for r in runs) == sorted(i for i, w in want.items() if w == name)
        assert_newest_first(runs)


@pytest.mark.parametrize("run_id", ["order-123", "run-1", str(uuid.uuid4())])
async def test_a_run_started_with_its_own_id_is_found_by_it(client: FloClient, run_id: str) -> None:
    ns = fresh_namespace()
    await create(client, ns, "wf-a")
    await create(client, ns, "wf-b")

    started = await client.workflow.start(
        "wf-a", "{}", WorkflowStartOptions(namespace=ns, run_id=run_id)
    )
    assert started == run_id

    status = await client.workflow.status(run_id, WorkflowStatusOptions(namespace=ns))
    assert (status["run_id"], status["workflow"]) == (run_id, "wf-a")

    history = await client.workflow.history(run_id, RunHistoryOptions(namespace=ns))
    assert history.events and history.events[0].type == "workflow_started"
    assert not history.has_more and history.cursor is None

    with pytest.raises(ConflictError):
        await client.workflow.start("wf-b", "{}", WorkflowStartOptions(namespace=ns, run_id=run_id))

    await client.workflow.signal(run_id, "nudge", b"{}", WorkflowSignalOptions(namespace=ns))
    await client.workflow.cancel(run_id, "done", WorkflowCancelOptions(namespace=ns))
    status = await client.workflow.status(run_id, WorkflowStatusOptions(namespace=ns))
    assert (status["status"], status["input"]) == ("cancelled", b"")
    last = await client.workflow.history(
        run_id, RunHistoryOptions(namespace=ns, limit=1, newest_first=True)
    )
    assert [e.type for e in last.events] == ["workflow_cancelled"]

    runs = await list_all(client, ns, None)
    assert [(r.run_id, r.workflow) for r in runs] == [(run_id, "wf-a")]
