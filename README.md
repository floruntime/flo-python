# flo-python

Python SDK for the [Flo](https://github.com/floruntime) distributed systems platform.

## Installation

```bash
pip install flo-python
```

## Quick Start

```python
import asyncio
from flo import FloClient

async def main():
    # Connect to Flo server
    async with FloClient("localhost:9000") as client:
        # KV operations
        await client.kv.put("user:123", b"John Doe")
        value = await client.kv.get("user:123")
        print(f"Got: {value.value.decode()}")

        # Queue operations
        seq = await client.queue.enqueue("tasks", b'{"task": "process"}')
        print(f"Enqueued message with seq: {seq}")

asyncio.run(main())
```

## Features

- **KV Store**: Versioned key-value storage with MVCC, TTL, and optimistic locking
- **Queues**: Priority task queues, at-least-once: a dequeue leases its messages until they're completed
- **Streams**: Append-only logs with consumer groups for distributed processing
- **Time series**: Points in nanoseconds, read a page at a time either way, and FloQL
- **Actions**: Registered tasks with configurable timeouts and retries
- **Workers**: Distributed task execution with lease management and heartbeats
- **Async/await**: Native asyncio support for high-performance applications
- **Type hints**: Full type annotations for IDE support

## Keys

A server that asks for keys refuses a client without one. Make a key with
`flo auth key create` on the server, and give it to the client:

```python
client = FloClient("localhost:9000", api_key=key)
```

Without `api_key` the client uses `FLO_API_KEY`, if set. Text that isn't a key
raises `InvalidApiKeyError` when the client is made. The client's workers
present the same key.

`connect()` waits until the server has judged the key. One it refuses raises
`UnauthorizedError` at once. One it doesn't know yet is asked about for up to 5
seconds, then raises `UnavailableError`: connecting again may work.

The connection isn't encrypted, so the client sends a key only to a loopback
address. To reach a server on another host, use a tunnel that ends on the
client's machine. If only trusted hosts can reach the network between them, pass
`trusted_network=True` or set `FLO_PLAINTEXT_CLIENTS=trusted-network`. Otherwise
`connect()` raises `KeyOffLoopbackError`, and nothing is sent.

A request refused for its key (`UnauthorizedError`), its role
(`ForbiddenError`) or its namespace (`NoNamespaceError`) is never sent again,
and a worker that gets one stops: `start()` raises the error.

## Order of requests

A request sees every write that the same connection sent before it to the same
name on the same shard. No order is promised between different names, shards or
connections: where it matters, wait for the first answer before sending the next
request.

## KV Operations

### Get

```python
from flo import GetOptions, WaitFor

# Simple get
value = await client.kv.get("key")
if value is not None:
    print(value.value.decode())

# Wait up to 2 seconds for the key to exist (answers at once if it does)
# (wait_ms is at most 300000; the client waits timeout_ms on top of it;
# 0 means don't wait)
value = await client.kv.get("key", GetOptions(wait_ms=2000))

# Wait up to 2 seconds for the key's next version
value = await client.kv.get("key", GetOptions(wait_ms=2000, wait_for=WaitFor.CHANGE))

# Get with namespace override
value = await client.kv.get("key", GetOptions(namespace="other"))
```

### Put

```python
from flo import Condition, PutOptions

# Simple put
await client.kv.put("key", b"value")

# Put with TTL (expires in 1 hour)
await client.kv.put("session:abc", b"data", PutOptions(ttl_ms=3_600_000))

# Put with CAS (optimistic locking)
await client.kv.put("counter", b"2", PutOptions(cas_version=1))

# Put only if key doesn't exist
await client.kv.put("key", b"value", PutOptions(condition=Condition.IF_ABSENT))

# Put only if key exists
await client.kv.put("key", b"value", PutOptions(condition=Condition.IF_PRESENT))
```

### Delete

```python
from flo import DeleteOptions

# Returns whether the key existed; deleting a missing key is not an error
existed = await client.kv.delete("key")

# Delete only at a known version
await client.kv.delete("lock:resource", DeleteOptions(cas_version=held_version))
```

### Scan

```python
from flo import ScanOptions

# Names of keys with a prefix ("" for all), a page at a time (limit 1..1024,
# default 1024); the cursor is None on the last page
opts = ScanOptions(limit=100)
while True:
    result = await client.kv.scan("user:", opts)
    for name in result.names:
        print(name)
    if result.cursor is None:
        break
    opts = ScanOptions(cursor=result.cursor, limit=100)
```

### MGet

```python
# One entry per key, in order (at most 256 keys of at most 4096 bytes each).
# The keys may live on any shards: the server gathers them.
for e in await client.kv.mget(["user:1", "user:2"]):
    if e.found:
        print(e.key, e.version, e.value)
```

A key routes by its `{tag}`, the part between its first `{` and the next
`}`, or by the whole key when it has none. Keys that share a `{tag}`, such as
`{user:1}:name` and `{user:1}:email`, are stored on the same shard; that is
what a transaction needs. An empty tag counts: every key holding `{}` routes
alike. A `{` with no `}` after it isn't a tag, so that key routes by the
whole key.

### History

```python
from flo import HistoryOptions

# A page of versions newest first (limit 1..65, default 10), each with its write
# time in ms and whether it was a delete; empty for a missing key. `more` says
# older kept versions follow: ask again from before the last one. A delete
# drops the versions before it, so history ends at its tombstone, and the
# server removes old tombstones in time.
opts = HistoryOptions(limit=10)
while True:
    page = await client.kv.history("user:123", opts)
    for entry in page.versions:
        print(f"v{entry.version} at {entry.at_ms}: {entry.value.decode()}")
    if not page.more or not page.versions:
        break
    opts = HistoryOptions(limit=10, before_version=page.versions[-1].version)
```

A key keeps at most 64 older versions, and 64 KiB of them; the oldest go first.

### Counters, TTL and exists

```python
from flo import KVExpireOptions, KVIncrOptions

res = await client.kv.incr("visits")  # +1
res = await client.kv.incr("visits", KVIncrOptions(delta=-5))
print(res.value, res.version)

# Set a key's TTL in ms; 0 clears it. cas_version makes lease renewal race-free.
await client.kv.expire("session:abc", 60_000)
await client.kv.expire("lease", 30_000, KVExpireOptions(cas_version=lease_version))
await client.kv.expire("session:abc", 0)

res = await client.kv.exists("session:abc")
if res:  # truthy when the key exists; res.exists says the same
    print(res.version)
```

### JSON documents

```python
# Path defaults to "$" (the whole document)
await client.kv.json_set("user:1", "$", b'{"name": "Ada", "tags": []}')
doc = await client.kv.json_get("user:1", "$.name")  # GetJsonResult or None
await client.kv.json_del("user:1", "$.tags")  # returns the new version
await client.kv.json_del("user:1")  # "$" deletes the key: returns None
```

### Transactions

```python
# Pinned to the {tag} of the key it begins with: every key in it shares it
async with await client.kv.begin("{user:123}") as txn:
    await txn.put("{user:123}:name", b"Jane")
    await txn.incr("{user:123}:visits")
    await txn.expire("{user:123}:session", 60_000)
    result = await txn.commit()
    print(result.commit_index, result.op_count)
```

A transaction runs on the shard that owns the key it begins with, pinned to
that key's `{tag}`, or to the whole key when it has none. A key in it that
routes elsewhere is refused with reason `KEYS_NOT_COLOCATED` (a
`BadRequestError` that didn't run, never retried): give every key in a
transaction the same `{tag}`.

A transaction holds at most 64 ops and 256 KiB of keys and values by default;
both are operator settings (`[kv] max_txn_ops`, `[kv] max_txn_bytes`). A
`condition`, `cas_version` or `incr` inside it is decided at `commit()`, not
when the op is buffered: one that fails refuses the commit, and nothing in the
transaction applies. Outside a transaction a failed `cas_version` or
`condition` raises the same conflict as always, though it is decided as the
write applies, so it still costs a commit.

## Queue Operations

### Enqueue

```python
from flo import EnqueueOptions

# Simple enqueue (a message holds at most 64 KiB)
seq = await client.queue.enqueue("tasks", b'{"task": "process"}')

# With priority (0-255, lower is taken first; default 0), ready in 5 s
seq = await client.queue.enqueue("tasks", payload, EnqueueOptions(priority=10, delay_ms=5000))
```

A queue holds at most its cap of messages and bytes (ready, leased and dead
together), and a shard's queues their cap of bytes; both are server settings.
Past either, an enqueue is refused as overloaded with reason `QUEUE_FULL`
(ran `NO`, its message naming the queue and its caps). It drains as messages
are completed, so the client retries it like any overloaded refusal that
didn't run, for about 350 ms, before raising `QueueFullError` (an
`OverloadedError`): back off and send again, or consume or purge the queue.

### Dequeue, Complete, Fail, Touch

Delivery is at least once. A dequeue leases its messages to its consumer
(`DequeueOptions(consumer=..., lease_ms=...)`, 30 s by default) and doesn't
consume them: complete each message within its lease, or it is ready again and
delivered once more, with `deliveries` one higher. A message failed or expired
five times is dead (see the DLQ below). `ack=True` completes the messages as
they're taken, a one-shot consume that comes back only if the leader fails in
between.

```python
from flo import DequeueOptions, QueueFailOptions

# Up to 10 messages, waiting up to 30 s for one
result = await client.queue.dequeue("tasks", 10, DequeueOptions(block_ms=30000))
done, failed = [], []
for msg in result.messages:
    try:
        process(msg.payload)
        done.append(msg)
    except Exception:
        failed.append(msg)

# Reports name the dequeue (pass its result) and the messages, all of them
# when none are given; the same consumer must send them.
if done:
    report = await client.queue.complete("tasks", result, done)
    # A message the report didn't apply to is in report.refused; for a
    # complete, GONE means it was done already, so report.lost has the rest.
    for r in report.lost:
        print(f"message {r.seq} went to another delivery: {r.reason}")
if failed:
    await client.queue.fail("tasks", result, failed, QueueFailOptions(delay_ms=1000))

# Keep a long job: with half its lease or less left, a touch runs the lease a
# full lease from now, up to 12 h from the dequeue
touched = await client.queue.touch("tasks", result)

# One-shot consume
result = await client.queue.dequeue("tasks", 10, DequeueOptions(ack=True))
```

### Dead Letters and Purge

`queue.purge` removes every message of a queue, ready, leased and dead, and
returns how many.

`queue.dlq_list` reads a page of dead letters, oldest dead first (`limit`
1..100, default 20), each with up to 4 KiB of its payload (`size` is its
length), its deliveries and failures, when it died and its last error. Page
with the answer's opaque `cursor` until it is `None`.

`queue.dlq_requeue` makes dead letters ready again at once, failures reset;
`queue.dlq_delete` deletes them for good (`dry_run` says how many it would).
Each names up to 100 by seq, or takes the oldest dead with `all`, a batch of
up to `limit`: `more` says others remain. One that isn't dead comes back in
`refused` as `NOT_DEAD`, one not there as `GONE`; the call itself succeeds.
A queue that doesn't exist raises `NotFoundError`.

```python
from flo import DlqDeleteOptions, DlqListOptions, DlqRequeueOptions

page = await client.queue.dlq_list("tasks", DlqListOptions(limit=100))
while True:
    for msg in page.messages:
        print(msg.seq, msg.failures, msg.error)
    if page.cursor is None:
        break
    page = await client.queue.dlq_list("tasks", DlqListOptions(after=page.cursor))

await client.queue.dlq_requeue("tasks", [msg.seq])
while (await client.queue.dlq_delete("tasks", options=DlqDeleteOptions(all=True))).more:
    pass
```

### Peek

```python
# The next ready messages (1..100, default 20), in dequeue order, without
# taking them; each shows up to 4 KiB of its payload (msg.size is its length)
result = await client.queue.peek("tasks", 5)
for msg in result.messages:
    print(f"Message {msg.seq}: {msg.payload}")
print("more follow" if result.more else "that's all")
```

## Stream Operations

Streams are append-only logs ideal for event sourcing, activity feeds, and real-time data pipelines.

### Append

```python
from flo import StreamAppendOptions

# Simple append
result = await client.stream.append("events", b'{"event": "click", "user": "123"}')
print(f"Appended at {result.id.timestamp_ms}-{result.id.sequence}")

# Append with headers
result = await client.stream.append(
    "events", payload,
    StreamAppendOptions(headers={"source": "web"})
)
```

### Read

```python
from flo import StreamID, StreamReadOptions

# Read from the beginning (default)
result = await client.stream.read("events")
for record in result.records:
    print(f"{record.id.timestamp_ms}-{record.id.sequence}: {record.payload}")

# Read the records after one already seen: start is exclusive
last = result.records[-1].id
result = await client.stream.read("events", StreamReadOptions(start=last, count=10))

# Read from the tail (latest records)
result = await client.stream.read("events", StreamReadOptions(tail=True, count=10))

# Blocking read (long polling): wait up to 30 s for records after `last`
result = await client.stream.read("events", StreamReadOptions(start=last, block_ms=30000))
```

A read of a stream that doesn't exist (never created or appended to, or
deleted) raises `NotFoundError`, while one that exists with nothing to read is
empty. A blocking read (`block_ms` > 0) of a stream not created yet waits for
its first append instead. A consumer that may start before its stream exists
catches `NotFoundError` and starts again. `StaleNotFoundError` (a
`NotFoundError`) is a not found from a node that may be behind: the stream may
exist but this node hasn't seen it yet, so read again rather than treat it as
gone.

### Consumer Groups

Consumer groups let many consumers work through a stream, each record leased
to one consumer at a time. A group read leases up to 100 records to its
consumer: the group's ready records first (those whose lease ran out, or that
were nacked), then the stream's records it hasn't read yet. Each record stays
leased until it is acked, nacked, or its lease runs out; one whose lease runs
out is read again, with `deliveries` one higher, so delivery is at least once.
A record nacked or expired `max_deliver` times (5 by default) is dead and
isn't read again.

A group holds at most its cap of records and bytes (ready, leased and dead
together), and a shard's queues and groups together their cap of bytes. A
read that can take nothing new for either raises `GroupHeldFullError` (an
`OverloadedError`, reason `GROUP_HELD_FULL`; the message says which cap).
Reading again won't help until room is made, so the client doesn't retry it.
At the group's cap, acks and nacks make room, but dead records count too and
stay until they are requeued or deleted, the group is deleted, or a trim of
the stream cuts them. At the
shard's cap, this group's own acks free room, as do other groups and queues on
the shard draining.

A group's lease (`ack_timeout_ms`, 5 s to 12 h, 30 s by default) and
`max_deliver` (1 to 255) are fixed when it is created; the first read of a
group that doesn't exist creates it at the defaults. A group name is at most
256 bytes.

```python
from flo import StreamGroupCreateOptions, StreamGroupNackOptions, StreamGroupReadOptions

await client.stream.group_create(
    "events", "processors", StreamGroupCreateOptions(ack_timeout_ms=60_000, max_deliver=3)
)

got = await client.stream.group_read(
    "events", "processors", "worker-1", StreamGroupReadOptions(count=10, block_ms=30000)
)
done, failed = [], []
for record in got.records:  # each carries its deliveries, this one included
    try:
        process(record.payload)
        done.append(record)
    except Exception:
        failed.append(record)

# Ack, nack and touch name the read's delivery: pass the read's result, and
# the records (all of the read's when None).
if done:
    result = await client.stream.group_ack("events", "processors", got, done)
if failed:
    await client.stream.group_nack(
        "events", "processors", got, failed, StreamGroupNackOptions(delay_ms=1000, error="boom")
    )
```

A report the server can't apply to a record (its lease ran out and it was
read again, another consumer holds it, or it was acked already) still
succeeds: that record comes back in `result.refused` with why, and
`result.lost` lists the ones that aren't `GONE` (acked, which is done).
Resending an ack is safe. A report to a group that isn't there (deleted, say)
raises `NotFoundError`; it isn't answered record by record. A handler that
needs longer than the lease calls `group_touch` at least every half lease:
with half the lease or less left, the lease runs a full lease from now, up to
12 h from the read.

A nack's `error` is at most 1024 bytes (`ValidationError` past that).
`StreamGroupNackOptions(abandon=True)` hands records back unstarted: ready at
once, the delivery counted but no failure, and it takes no `dead`, `delay_ms`
or `error`. Abandon never dead-letters, so a consumer that abandons on every
error cycles a poison record forever: abandon only the records it never
started (it is stopping), and nack the ones that failed.

```python
info = await client.stream.group_info("events", "processors")  # ready, leased, dead
pending = await client.stream.group_pending("events", "processors")  # leased now
groups = await client.stream.group_list("events")
members = await client.stream.group_members("events", "processors")  # consumers holding records
await client.stream.group_delete("events", "processors")
```

A group's dead letters list a page at a time, oldest dead first, each with its
deliveries, failures, when it died and its last error; requeue and delete
take them by id or `all`, as a queue's do (`NOT_DEAD` for one that isn't).

```python
from flo import GroupDlqDeleteOptions, GroupDlqListOptions

page = await client.stream.group_dlq_list("events", "processors", GroupDlqListOptions(limit=50))
await client.stream.group_dlq_requeue("events", "processors", [d.id for d in page.dead])
await client.stream.group_dlq_delete(
    "events", "processors", options=GroupDlqDeleteOptions(all=True, dry_run=True)
)
```

`group_steal` is an operator's command: it takes records another consumer
holds and has left idle for at least `min_idle_ms` (idle is the time since
its holder last read, stole or touched it), each with a new delivery and
lease, its failures kept. Name each record with the deliveries its holder has
(a read's records, or `group_pending`'s entries). The result is a delivery,
acked, nacked or touched as a read's; records it didn't take come back in
`refused` (`NOT_IDLE` for one touched within the idle time). A read takes
expired records by itself, so a steal is for records whose holder is stuck
but still touching them, or to move work sooner than the lease. A steal
naming no records is answered at once, after the group and consumer checks:
nothing stolen and a lease of zeros.

```python
pending = await client.stream.group_pending("events", "processors", "worker-1")
stolen = await client.stream.group_steal("events", "processors", "worker-2", pending, 60_000)
await client.stream.group_ack("events", "processors", stolen)
```

### Stream Settings

An append creates a stream with no settings. `create` gives one its
partitions and retention (records older than `retention_age_s`, or past
`retention_count`, are trimmed); `alter` changes its retention, each setting
given replacing the stream's, on a stream an append made as on one a create
made. `info` answers the settings.

In an alter, a bound left at 0 stays as it is; `clear_retention_age` and
`clear_retention_count` drop it, so the stream keeps records of any age, or
any number. Setting and clearing the same bound in one alter raises
`ValidationError` before anything is sent. Only an alter clears: a create
has no clear. The server refuses (`BadRequestError`) a `retention_count` of
2**64-1, which it keeps to mean "cleared", and a `retention_age_s` over 100
years.

Once a stream has settings, from a create or an alter, a create that names
the same ones succeeds (a retry), and one that names others raises
`ConflictError` ("the stream exists with other settings"): after an alter, a
create must name the settings as altered. A create of a stream an append made
and nothing altered gives it the settings named. A create whose name hashes
as another stream's raises `ConflictError` too; choose another name.

```python
from flo import StreamAlterOptions, StreamCreateOptions

await client.stream.create("events", StreamCreateOptions(retention_age_s=86_400))
await client.stream.alter("events", StreamAlterOptions(retention_count=1_000_000))
# Keep records of any age from now on:
await client.stream.alter("events", StreamAlterOptions(clear_retention_age=True))
info = await client.stream.info("events")
print(info.retention_age_s, info.retention_count)
```

## Time-Series Operations

Every time and window is Unix nanoseconds, a Python `int`. A point's
measurement is the request key; its field defaults to `value`, and its tags
(`"k=v,k2=v2"` or a dict) name the series.

### Write

```python
import time
from flo import TSWriteOptions

r = await client.ts.write("cpu", 0.42, TSWriteOptions(tags={"host": "a"}, time_ns=time.time_ns()))
print(r.time_ns)  # the point's time, in ns

# No time (or 0): the server's time, answered in r.time_ns.
await client.ts.write("cpu", 0.40, TSWriteOptions(tags={"host": "a"}))
```

A time before 1970 is refused (`BadRequestError`), and a value that isn't
finite is refused before it is sent.

### Read

`ts.read` answers one page: the points of every series that matches the
field and tag filter, merged by time and then by write order, oldest first or
`TSOrder.NEWEST_FIRST`, at most `limit` (1..4096, 4096 by default), within
`from_ns`..`to_ns` (inclusive) when given. Ask again with the page's cursor
until it is `None`; a short page doesn't mean the last one. A page goes on
strictly after the cursor (before it, newest first), so a point there for the
whole read is read exactly once. The cursor is opaque bytes.

```python
from flo import TSOrder, TSReadOptions

opts = TSReadOptions(tags="host=a", limit=1000)
while True:
    page = await client.ts.read("cpu", opts)
    for p in page.points:
        print(p.time_ns, p.value)
    if page.cursor is None:
        break
    opts.cursor = page.cursor

# Or let the iterator page: every point, newest first.
async for p in client.ts.iter_points("cpu", TSReadOptions(order=TSOrder.NEWEST_FIRST)):
    print(p.time_ns, p.value)

# The latest point.
latest = await client.ts.read("cpu", TSReadOptions(limit=1, order=TSOrder.NEWEST_FIRST))
```

A tag filter that isn't `key=value` pairs, or a cursor that isn't one a page
answered, is refused (`BadRequestError`), as is an empty measurement name. A
read that matches no series of the field (a measurement never written, or a
tag filter no series has) raises `NotFoundError`; a series with no points in
the range is an empty page. A refusal on any page, `NotFoundError` included,
is raised from `iter_points` rather than ending it; a reader that may start
before its series exists catches `NotFoundError` and starts again. As for
streams, `StaleNotFoundError` means the series may exist but this node hasn't
seen it yet: read again.

`datetime` helpers convert at the edges, to the microsecond (`datetime` holds
no finer): `ns_from_datetime(dt)` takes an aware `datetime`, and
`datetime_from_ns(ns)` and `TSPoint.time` give one in UTC. The ns `int` stays
the exact value.

### Query and info

```python
from datetime import timedelta
from flo import TSAggregation, TSQueryOptions

# One value per 5-minute window; each bucket's start is Unix ns.
buckets = await client.ts.query("cpu", TSQueryOptions(
    from_ns=start_ns, to_ns=end_ns, window=timedelta(minutes=5), aggregation=TSAggregation.MAX))
for b in buckets:
    print(b.start_ns, b.value)

info = await client.ts.info("cpu")
print(info.series, info.points, info.oldest_ns, info.newest_ns)
```

A query's window is an `int` of ns or a `timedelta` (exact to its
microsecond); without one, the server's minute. Windows start at multiples of
the width from the epoch, and only windows holding a point are answered. A
range holding points in more than 1024 windows is refused (`BadRequestError`,
with the server's text): widen the window or narrow the range. `ts.info` of a
measurement with no series raises `NotFoundError`.

### FloQL

```python
series = await client.ts.floql("cpu[1h] | avg()")
for s in series:
    for p in s.points:
        print(s.key, p.time_ns, p.value)
```

In the query text, a bare number in a range is epoch milliseconds and
durations (`5m`, `30s`) are as FloQL writes them; the answer's times are ns.
FloQL doesn't page: an answer of more than 4096 raw points is refused
(`BadRequestError`, with the server's text). Aggregate them, narrow the
query, or page through them with `ts.read`.

## Processing

```python
job_id = await client.processing.submit(open("pipeline.yaml").read())
status = await client.processing.status(job_id)
print(status.status, status.runtime.records_in, status.runtime.late_points)
```

The server refuses a job whose `name` is over 4096 bytes when it parses the
definition. Likewise `workflow.create` and `workflow.sync` are refused for a
workflow whose `version` is over 256 bytes, and `workflow.create` and
`workflow.start` for a name over 256 bytes (`BadRequestError`). A workflow
step calling an action whose name is longer than that fails.

## Workflow Runs

```python
from flo import RunHistoryOptions

status = await client.workflow.status(run_id)
print(status["status"], status.get("output"), status["output_truncated"])

# A run's history a page at a time, oldest first
opts = RunHistoryOptions(limit=100)
while True:
    page = await client.workflow.history(run_id, opts)
    for event in page.events:
        print(event.timestamp_ms, event.type, event.detail)
    if not page.has_more:
        break
    opts = RunHistoryOptions(limit=100, cursor=page.cursor)
```

An ended run's status has an empty `input`, and its `output` is only the
first 256 bytes; with `output_truncated` the whole is the history's
`workflow_output` event.

`workflow.history` and `action.history` answer the same `RunHistoryPage`.
`limit` is 1..1000 (a `ValidationError` otherwise); left `None`, the server
answers up to 100. `newest_first=True` reads back from the cursor. An event's
`extra` is, for an action's `action_settled`, the outcome its worker named,
and for its deliveries, retried failures and hand-backs `"truncated"` when
`detail` is only the first 256 bytes; it is empty otherwise. A gap shows as a
`history_lost` or `history_missing` event naming the events it stands for.
The server may hold a history read up to 5 s while the run's history catches
up.

A TS source reads its field up to its `lateness_ms` window behind the
field's newest point (30 s by default, at most a day; 0 reads with no
window), so it lags by up to the window. A point that arrives later than
that is never read by the source, and is counted: `runtime.late_points`
says at least that many of the job's source points came in more than
`runtime.late_edge_ms` behind their field's newest. The server counts at
fixed edges (0 s, 1 s, 5 s, 15 s, 30 s, 1 m, 5 m, 1 h), against the smallest
at or above the job's largest window. Both are `None` for a job with no TS
source, or a window past an hour.

## Action Operations

Actions are registered tasks that can be invoked and executed by workers.

### Register an Action

```python
from flo import ActionRegisterOptions, ActionType

# Register a user-based action (executed by external workers)
await client.action.register(
    "process-image",
    ActionType.USER,
    ActionRegisterOptions(timeout_ms=60000, max_attempts=3)
)
```

`timeout_ms` is the lease: how long a worker holds a run without completing,
failing or touching it. The server takes 5000 to 43200000 ms (0 is its
default, 300000). A name over 256 bytes is refused (`BadRequestError`).

### Invoke an Action

```python
from flo import ActionInvokeOptions

# Invoke an action
result = await client.action.invoke(
    "process-image",
    b'{"image_url": "https://example.com/image.jpg"}',
)
print(f"Run ID: {result.run_id}")

# Route the run only to workers registered with matching labels
result = await client.action.invoke(
    "process-image",
    b'{"image_url": "https://example.com/image.jpg"}',
    ActionInvokeOptions(labels={"gpu": True}),
)
```

### Check Action Status

```python
status = await client.action.status(result.run_id)
print(f"Status: {status.status.name}, attempt {status.attempt}")
if status.output is not None:
    print(f"Output: {status.output!r}")
if status.error_message is not None:
    print(f"Error: {status.error_message}")
if status.outcome is not None:  # None for success
    print(f"Outcome: {status.outcome}")
if status.held is not None:  # why a past-due lease isn't ended yet
    print(f"Held: {status.held}")

# output and error_message are their first 256 bytes; the history has the whole
if status.output_truncated:
    page = await client.action.history(result.run_id)
    settled = next(e for e in page.events if e.type == "action_settled")
    print(f"Whole output: {settled.detail!r}")

# An action's definition, its runs by status and its completed runs' latency
info = await client.action.info("process-image")
print(info.pending, info.running, info.completed, info.latency_p95_ms)
```

`info.latency_count` counts the worker-completed runs, among the action's
newest 10,000 runs, that the latencies are of (they are `None` while
`latency_count` is 0); `latency_sampled` says older runs weren't read.

### List and Delete Runs

```python
from flo import ActionListRunsOptions

# An action's runs a page at a time, newest first
opts = ActionListRunsOptions(limit=100)  # 1..1024; None is the server's 100
while True:
    page = await client.action.list_runs("process-image", opts)
    for run in page.runs:
        print(run.run_id, run.status.name, run.created_at_ms, run.completed_at_ms)
    if page.cursor is None:
        break
    opts.after = page.cursor
```

A page can hold fewer runs than `limit`, even none, while more follow: read
on until `cursor` is `None`.

Run history is kept until it is deleted. `client.action.run_delete(run_id)`
and `client.workflow.run_delete(run_id)` delete an ended run and its history;
a deleted action run's id may then name a new run, and a deleted workflow
run's id and idempotency key may start one. A run that hasn't ended is
refused `BadRequestError` with `reason == Reason.RUN_LIVE`: delete an action
run once it ends, cancel a workflow run first. A run the server doesn't hold,
a delete resent after it applied included, is `NotFoundError`.

### List and Delete Actions

```python
from flo import ActionListOptions

# List the namespace's actions a page at a time
opts = ActionListOptions(limit=100)
while True:
    page = await client.action.list(opts)
    for action in page.actions:
        print(action.name, action.version, action.timeout_ms)
    if page.cursor is None:
        break
    opts = ActionListOptions(limit=100, cursor=page.cursor)

# Only actions whose names start with a prefix (needs the next server
# release; the current one lists every action)
page = await client.action.list(ActionListOptions(prefix="process-"))

# Delete an action
await client.action.delete("process-image")
```

## Worker Operations

Workers execute tasks for registered actions.

### Register a Worker

```python
# Register a worker that handles specific task types
await client.worker.register(
    "worker-1",
    ["process-image", "resize-image"]
)
```

### Inspect a Worker

```python
# Its row (as client.worker.list shows it), its metadata and its processes
info = await client.worker.info("worker-1")
print(info.worker.status, info.worker.machine_id)
print(info.metadata)  # bytes as registered, or None; decode it if you know it's text
for p in info.processes:  # p.kind: ProcessKind.ACTION or STREAM_CONSUMER
    print(p.name, p.kind.name, p.run_count, p.fail_count, p.last_run_at_ms)
```

List the namespace's workers a page at a time, optionally only those that run an action:

```python
from flo import WorkerListOptions

opts = WorkerListOptions(limit=100, action="process-image")
while True:
    page = await client.worker.list(opts)
    for w in page.workers:
        print(w.worker_id, w.status)
    if page.cursor is None:
        break
    opts = WorkerListOptions(limit=100, action="process-image", cursor=page.cursor)
```

The server allows at most 1024 processes per worker and refuses a registration past its limits; the refusal comes back as a `BadRequestError` carrying its reason (`OUT_OF_RANGE` for too many processes, `FIELD_TOO_LONG` for a process name, the processes together or a machine id too long) and message.

### Await and Process Tasks

A task is one delivery of a run. Its `run`, `deliveries`, `term` and `index`
name the delivery, and every report on it (complete, fail, touch) names them
back; a report for a delivery the run has moved on from raises
`StaleReportError`. A report resent after it applied answers ok.

```python
from flo import WorkerAwaitOptions, WorkerFailOptions

# Wait up to 30 s for a run of either action; the same request_key on a
# retried await gets the task the first one took
result = await client.worker.await_task(
    "worker-1",
    ["process-image", "resize-image"],
    WorkerAwaitOptions(block_ms=30000, request_key=b"poll-1"),
)

if result.task:
    task = result.task
    print(f"Got task {task.task_id}, attempt {task.attempt}, lease {task.lease_ms} ms")

    try:
        output = process(task.input)
        await client.worker.complete("worker-1", task, output)
    except Exception as e:
        # Ready again after delay_ms while attempts are left; retry=False
        # fails the run now, abandoned=True hands it back with no attempt spent
        await client.worker.fail("worker-1", task, str(e), WorkerFailOptions(delay_ms=1000))
```

### Keep a Task

```python
# With half its lease or less left, a touch runs the lease a full lease from
# now (up to 12 h from its delivery); with more left it changes nothing.
# Touch at least every half lease.
expires_at_ms = await client.worker.touch("worker-1", task)
```

### Worker Lifecycle Example

```python
import asyncio
from flo import ActionRegisterOptions, FloClient

async def run_worker():
    async with FloClient("localhost:9000", namespace="myapp") as client:
        # Create an action worker from the client
        worker = client.new_action_worker(concurrency=5, auto_touch=True)

        @worker.action("process-image", ActionRegisterOptions(timeout_ms=60000))
        async def process_image(ctx):
            data = ctx.json()
            result = await do_processing(data)
            return ctx.to_bytes({"status": "done"})

        await worker.start()

asyncio.run(run_worker())
```

The worker registers each action with the server when it starts, with exactly the options given (when none: the server's 300 s lease and 3 attempts). Registering replaces the action's settings, so workers that register one action with different options leave it with whichever registered last.

A run whose handler goes past its lease without touching it is taken back and run again, by this worker or another. `auto_touch=True` touches each task every sixth of its lease, counted from when the task arrived, while the handler runs; it's off by default. A hold ends 12 h after its delivery whatever the touches. Without it, call `await ctx.touch()` from long handlers. The worker also stops any handler after its own `action_timeout` (300 s by default) whatever the action's `timeout_ms`, and fails the run with retry, so raise it for actions that run longer.

Delivery is at-least-once: a result lost to a dropped connection is resent, and one that never arrives lets the lease run out, so a handler may see the same task or record again. A handler that raises (`asyncio.CancelledError` included) or runs past `action_timeout` fails the run with retry, so it runs again until its attempts are spent; raise `NonRetryableError` to fail it for good.

`worker.stop()` takes no new tasks and doesn't cancel running handlers: they finish (up to `action_timeout`), their results are sent, and the worker deregisters before `start()` returns. While the worker is stopping, a handler's cancellation abandons its run: the run is handed back untried and spends no attempt.

Both workers register in the worker registry and heartbeat every 30 s, reporting the handlers they are running. One the server removed after missed heartbeats registers again, with the same options, when its next heartbeat is answered not found.

`worker.drain()` stops taking work and lets the running handlers finish, heartbeats going on; the server is told, so it assigns the worker nothing more, and `start()` returns once the last handler has reported. A drain started on the server does the same. Neither waits out `block_ms`: `drain()` interrupts the worker's own poll connection, so an action worker's held await and a stream worker's held read end at once. A drain started on the server answers an action worker's held await at once, refused as `WORKER_DRAINING`; it doesn't wake a stream worker's held group read, so a stream worker learns of it from its next heartbeat (every 30 s) and only then interrupts its read and leaves. `worker.stop()` ends polling at once, also mid-reconnect or mid-drain; running handlers still finish, and a stream worker hands back (abandons) the records of its last batch it hasn't started, as it does if its task is cancelled: they are ready again at once, and spend none of their attempts. A record whose handler is cancelled while the worker stops (or whose task the worker's cancellation cuts short) is abandoned the same way, so a rolling restart doesn't dead-letter it at `max_deliver` 1; a handler that raises, `CancelledError` included, while the worker isn't stopping is nacked. Either one before or during `start()` ends that run, and a worker can be started again afterwards.

`await worker.close()` stops the worker. close() waits up to 30 s (timeout=) for the running loop to send its completes, acks and hand-backs, then closes the client; anything unsent is redelivered when its lease expires.

A stream worker whose read is answered not found fails `start()` with `NotFoundError` rather than reading on as if the stream were empty. A worker that may start before its stream exists catches it and starts again.

### StreamWorker Example

```python
import asyncio
from flo import FloClient, StreamContext

async def process_event(ctx: StreamContext) -> None:
    event = ctx.json()
    print(f"Got event: {event}")
    # Return normally → auto-ack
    # Raise an exception → auto-nack (redelivery)

async def run_stream_worker():
    async with FloClient("localhost:9000", namespace="myapp") as client:
        worker = client.new_stream_worker(
            stream="events",
            group="processors",
            handler=process_event,
            concurrency=5,
            ack_timeout_ms=60_000,  # creates the group with this lease
            auto_touch=True,        # keeps a record while its handler runs
        )
        await worker.start()

asyncio.run(run_stream_worker())
```

A worker's complete, fail, ack or nack refused overloaded without being run
(once the client's own retries are spent) is sent again with a capped backoff
until the server takes it or answers otherwise, and logged each time. A
complete or fail that ends a run a workflow step called is refused so while
the server's queue of writes to the workflow's shard is full; meanwhile the
run's lease doesn't run out, and `action.status` says why in `held`. An ack's
or nack's lease keeps running, so a long overload can deliver the records
again. A stopping worker gives up on it after a couple of seconds.

A stream worker acks each record its handler returns from and nacks each one
its handler raises on, naming the read's delivery. A record whose handler runs
past the group's lease is read again elsewhere unless `auto_touch=True`, which
touches it every sixth of the lease (at least 100 ms apart) counted from when
its read came in, together with the rest of that read's records not yet acked
or nacked, those still waiting for a handler slot included. A touch refused as
overloaded or unavailable, or lost with the connection, is tried again at the
next interval; one refused as conflict, not found or bad request stops. Each
touch answer's expiry, as the server places it, can bring the next touch
forward, so the worker's clock needn't agree with the server's. The worker learns the lease when it creates the group or
finds it listed; until then (a group its first read makes) it paces by the
shortest lease a group may have, 5 s. With `ack_timeout_ms` or `max_deliver` set, the worker
creates the group at start and fails if it exists with other settings; with
neither, it takes the group as it is. A worker that loses its connection
reconnects and reads on: the records it held come back once their lease runs
out.

## Configuration

### Client Options

```python
client = FloClient(
    "localhost:9000",
    namespace="myapp",      # Default namespace for all operations
    timeout_ms=5000,        # Connection and operation timeout
    debug=True,             # Enable debug logging
    retry=RetryPolicy(),    # Retries of refused, not-run requests (the default)
    api_key=key,            # Key to present (default: FLO_API_KEY)
)
```

A call that times out or is cancelled drops the connection; call `reconnect()` before reusing the client (workers do this themselves).

### Namespaces

Each operation can override the default namespace:

```python
from flo import GetOptions, PutOptions, EnqueueOptions

# Use client's default namespace
await client.kv.put("key", b"value")

# Override namespace for this operation
await client.kv.put("key", b"value", PutOptions(namespace="other"))
await client.kv.get("key", GetOptions(namespace="other"))
await client.queue.enqueue("tasks", payload, EnqueueOptions(namespace="other"))
```

## Error Handling

```python
from flo import (
    FloError,
    NotFoundError,
    ConflictError,
    ConnectionFailedError,
)

try:
    await client.kv.put("key", b"new", PutOptions(cas_version=1))
except ConflictError:
    print("CAS version mismatch - value was modified")
except ConnectionFailedError:
    print("Failed to connect to server")
except FloError as e:
    print(f"Flo error: {e}")
```

A call that times out (`RequestTimeoutError`, also an `asyncio.TimeoutError`) or is cancelled drops the connection; call `reconnect()` before reusing the client (workers do this themselves).

### Error Types

| Error | Description |
|-------|-------------|
| `NotFoundError` | Key or resource not found |
| `NoNamespaceError` | Status `NO_NAMESPACE` (14), not a `NotFoundError`: a read, list or scan in a namespace that was never created (a write creates it), or the key has no role on it |
| `BadRequestError` | Invalid request parameters |
| `ConflictError` | CAS version mismatch, a failed condition, and the like (the reason says which) |
| `StaleReportError` | A `ConflictError` with reason `STALE_REPORT`: an action complete, fail or touch for a delivery the run has moved on from (the message says how) |
| `UnauthorizedError` | The server asks for a key and the client has none (reason `NO_KEY`), or its key doesn't work there (`BAD_KEY`) |
| `ForbiddenError` | Status `FORBIDDEN` (16): the key's role on the namespace is too low for the request |
| `InvalidApiKeyError` | `api_key` or `FLO_API_KEY` isn't a Flo key |
| `KeyOffLoopbackError` | The client has a key and the server isn't on this machine; nothing was sent |
| `OverloadedError` | Server is overloaded, and the client's retries ran out |
| `QueueFullError` | An `OverloadedError` with reason `QUEUE_FULL`: an enqueue found the queue, or its shard's queues and groups, at their caps, and the client's retries ran out |
| `GroupHeldFullError` | An `OverloadedError` with reason `GROUP_HELD_FULL`: a group read took nothing new because the group is at its cap (records out and dead together) or the shard's queues and groups are at theirs. Never retried |
| `UnavailableError` | No leader, or the shard isn't taking writes or is offline, and the client's retries ran out (the message says why, and whether an operator must act first) |
| `StaleNotFoundError` | A `NotFoundError` from a node that may be behind (a halted or read-blocked shard, or a follower that couldn't reach the leader): `kv.get` or `kv.json_get` found no key, or `stream.read`, `ts.read` or `ts.iter_points` no stream or series, but it may exist. Read again rather than treat it as gone |
| `LimitError` | Status `LIMIT` (15): the node or shard is at one of its limits; `reason` says which. It didn't run. Retried only for `START_RATE` and `STARTS_BUSY` (see below) |
| `OutcomePendingError` | The write committed but hasn't applied: its shard halted at or before it (reason `SHARD_HALTED`, ran `UNKNOWN`; the message says whether it applies when the shard resumes). Never retried |
| `InternalServerError` | Server internal error; not retryable (may mean committed but not applied) |
| `GenericServerError` | Any other error status, including one this SDK doesn't know (`status_code` carries it) |
| `ConnectionFailedError` | Failed to connect |
| `RequestTimeoutError` | No response within the timeout |
| `InvalidChecksumError` | Response CRC32C mismatch |

A refusal's `reason` (and `ran`) that this SDK doesn't know decodes as a
`Reason` named `UNKNOWN_<n>` that keeps its number; the error still carries
the server's message.

### Retries

When the server refuses a request as `overloaded` or `unavailable` and says it
didn't run it (`error.ran == Ran.NO`), the client sends it again itself, as a
new request, after a jittered wait. Because the server never ran it, this is
safe for writes too. That covers a leader that isn't ready yet (reason
`LEADER_UNKNOWN`), including a node catching up after a restart, and a
stream read whose records are still being read back from disk, and a full
queue (`QUEUE_FULL`). Any other refusal, or one that may have run, comes
straight back, `GROUP_HELD_FULL` included.

`UnavailableError` with ran `NO` is routine, not a fault: a first read of
records that left the warm store is answered so while the shard reads them
back from disk. A group read refused this way leased nothing, so sending the
same one again is safe; the stream worker's read loop does so with a backoff,
without logging an error.

A `LimitError` comes straight back: the node or shard is at one of its limits,
and retrying won't clear it. Deleting something, or the operator raising the
limit, does. The exceptions are reasons `START_RATE`, a run started faster
than the start rate allows, and `STARTS_BUSY`, a shard starting runs as fast as
it may. They pass in moments, as does `KEYS_BEHIND`, a server still reading its
keys: the client retries these three for up to 5 seconds, or its timeout if
shorter, whatever `max_attempts` is (1 still turns retrying off), then raises
the refusal. For a worker, start() fails with the limit error; a limit hit while running is logged and backed off.
The poll and touch loops log it once per reason, at error, and back off (up
to 30 s) until it clears. A stream worker's read loop does the same for
`GroupHeldFullError`, until the group or the shard has room again.

Two refusals from a halted shard are never retried, and come back after one
attempt for the caller to decide:

- `OutcomePendingError`: the write committed, so resending it would write it
  twice, or halt the shard again.
- `UnavailableError` with `error.reason == Reason.SHARD_HALTED`: the shard
  takes no writes until an operator repairs it. The reason tells it apart from
  a leader change.

A halted shard still answers reads, from its state just before the entry it
halted at, and so does one blocked reading its next entry from disk (it holds
that entry unapplied and retries the read). Such a read succeeds; its result says so with `stale=True` (on
`GetResult`, `GetJsonResult`, each `MGetEntry`, `ScanResult`, `HistoryResult`,
`ExistsResult`, and the raw response). It is not an error. A key absent on
such an answer is absent only as of that entry, so `kv.get` and `kv.json_get`
raise `StaleNotFoundError` (a `NotFoundError` with `stale` True) instead of
returning `None`; `kv.history` returns an empty page with `stale=True`, and
`kv.exists` and `kv.mget` entries say `stale` too. A refusal from a halted
shard carries `error.stale` as well. Reads other than KV ones (streams,
queues, workers and the rest) don't surface the flag yet; they drop it this
release.

| `RetryPolicy` field | Default | |
|---|---|---|
| `max_attempts` | 4 | Tries in all, the first included; 1 turns retrying off |
| `initial_backoff_ms` | 50 | Ceiling of the first wait, in ms; it doubles each retry |
| `max_backoff_ms` | 1000 | Largest ceiling, in ms |

Each wait is uniform between 0 and its ceiling, so with the defaults a refused
request is given back after at most about 350 ms of waiting. A negative backoff
counts as 0, and a `max_backoff_ms` below `initial_backoff_ms` as
`initial_backoff_ms`. The request goes again on the same connection; the server
routes it afresh. Other calls on the client are not held up by the wait.

The action and stream workers use their client's policy, and wait the same way
between failed polls, from 100 ms up to 5 s, starting again from 100 ms after a
poll that succeeds; `stop()` cuts the wait short. A stream worker retries a
group create refused this way instead of stopping.

Workers are the exception to the halted-shard rule: registering, polling and
creating a group are safe to repeat, so on `SHARD_HALTED` either worker's
registration at start and poll, and a stream worker's group create, keep
trying, waiting from 100 ms up to 30 s, logging each refusal at
warning with the server's message. A worker started during a halt comes up,
and one running through it resumes, by itself once the shard is repaired; no
restart is needed. They wait only on a write the shard refused without running it
(`UNAVAILABLE`, ran `NO`); an `OutcomePendingError` (an action registration or
group create that committed but hasn't applied) ends `start()` after one try,
with the server's message, since sending it again could halt the shard again.
Results and acks the shard refuses are not resent.

```python
from flo import FloClient, RetryPolicy

# Up to 8 tries, waiting at most 2 s between them
client = FloClient("localhost:9000", retry=RetryPolicy(
    max_attempts=8, initial_backoff_ms=100, max_backoff_ms=2000,
))

# No retries
client = FloClient("localhost:9000", retry=RetryPolicy(max_attempts=1))
```

## Requirements

- Python 3.10+
- asyncio

## License

Apache-2.0 - see [LICENSE](LICENSE) for details.
