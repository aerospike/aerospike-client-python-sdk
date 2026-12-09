# Transactions

Multi-record transactions group several record operations into a single
atomic unit. Writes become visible together at commit, or are rolled back
together on abort.

## Server Requirements

Transactions require the target namespace to be configured for
**strong consistency**. On an AP namespace the transaction
APIs raise immediately; on an SC namespace the server allocates a
transaction monitor record and tracks the write set.

## Async

Use `Session.transaction()` as a context manager. The returned
[`TransactionalSession`](../api/transactional-session.md) auto-attaches
the transaction to every operation — application code never sees the
`Txn` object itself. On clean exit the transaction commits; on any
exception it aborts.

```python
from aerospike_sdk import ClusterDefinition, Behavior, DataSet

async with ClusterDefinition("localhost", 3100).connect() as cluster:
    session = cluster.create_session(Behavior.DEFAULT)
    accounts = DataSet.of("test_sc", "accounts")

    async with session.transaction() as tx:
        await tx.upsert(accounts.id("A")).bin("bal").add(-10).execute()
        await tx.upsert(accounts.id("B")).bin("bal").add(10).execute()
```

If anything inside the `with` raises, the transaction is aborted and the
exception propagates. If the abort itself fails, the original exception still
propagates, with the abort failure attached as a note. The block runs once: a transient conflict such as
`MRT_BLOCKED` surfaces as an exception rather than a retry, because Python
cannot re-execute a `with` body. Use
[`do_in_transaction`](#txn-retry) when you want the
SDK to retry for you.

### Commit and Abort Status

To finalize inside the block, call `commit()` or `abort()` explicitly. Both
return a [`TxnStatus`](../api/txn-status.md): `COMMITTED` or `ABORTED` when
everything finished, or an `*_ABANDONED` status when the outcome stands but the
client left cleanup to the server:

```python
from aerospike_sdk import TxnStatus

async with session.transaction() as tx:
    await tx.upsert(accounts.id("A")).bin("bal").add(-10).execute()
    await tx.upsert(accounts.id("B")).bin("bal").add(10).execute()
    status = await tx.commit()

if status is TxnStatus.ROLL_FORWARD_CLOSE_ABANDONED:
    log.info("committed; the server will finish closing the transaction")
```

`ROLL_FORWARD_CLOSE_ABANDONED` is still a successful commit: the writes are
durable. A commit that leaves the writes provisional raises `CommitError`
instead of returning a status (see [Errors](#txn-errors)).

Either call finalizes the session. An operation started on it afterwards
raises `TransactionError` with `ResultCode.TXN_ALREADY_COMMITTED` or
`ResultCode.TXN_ALREADY_ABORTED` rather than running outside the transaction,
so a write that was meant to be transactional cannot slip through after an
abort. Start a new `session.transaction()` for further work.

(txn-retry)=
### Retrying on Transient Conflicts

Strong-consistency transactions can fail with transient conflicts when
concurrent writers touch the same record
(`MRT_BLOCKED`, `MRT_VERSION_MISMATCH`), and on a failed commit. Use
`do_in_transaction` to retry the whole block automatically:

```python
async def transfer(tx):
    await tx.upsert(accounts.id("A")).bin("bal").add(-10).execute()
    await tx.upsert(accounts.id("B")).bin("bal").add(10).execute()
    return "ok"

result = await session.do_in_transaction(
    transfer,
    max_attempts=5,
    sleep_between_retries=0.01,
)
```

Non-transient errors raised inside the callable abort the transaction
and re-raise without retry. A commit that fails in doubt is never retried by
re-running the block; see [When a Commit Fails In Doubt](#txn-in-doubt).

## Sync

The synchronous API mirrors the async surface exactly — just drop the
`async`/`await`:

```python
from aerospike_sdk import Behavior, DataSet
from aerospike_sdk.sync import ClusterDefinition

with ClusterDefinition("localhost", 3100).connect() as cluster:
    session = cluster.create_session(Behavior.DEFAULT)
    accounts = DataSet.of("test_sc", "accounts")

    with session.transaction() as tx:
        tx.upsert(accounts.id("A")).bin("bal").add(-10).execute()
        tx.upsert(accounts.id("B")).bin("bal").add(10).execute()
```

`do_in_transaction` is available on the
[sync `Session`](../api/sync/session.md) as well, with a
`time.sleep`-based retry loop.

## Reads Inside a Transaction

Reads issued inside `transaction` participate in the transaction
and see a consistent snapshot of the write set:

```python
async with session.transaction() as tx:
    stream = await tx.query(accounts.id("A")).execute()
    current = (await stream.first_or_raise()).record.bins["bal"]
    if current >= 10:
        await tx.upsert(accounts.id("A")).bin("bal").add(-10).execute()
```

Dataset queries are the exception. The server has no transaction support
on the query path, so a query over a dataset — filtered or not — always
reads previously committed state: it does not see the transaction's own
writes, and the rows it returns are not protected against concurrent
modification at commit. The SDK logs a warning on the
`aerospike_sdk.query` logger when a dataset query starts inside a
transaction. Querying for keys and then writing those keys
transactionally is still a valid pattern; call `.with_txn(None)` on the
query to confirm that is intended and silence the warning.

(txn-background-tasks)=
## Background Tasks

Background tasks write, and the server applies them to every matching record
outside any transaction, so their writes would escape the commit and abort.
Starting one inside a transaction therefore raises `RuntimeError` instead of
warning: `tx.background_task()` refuses outright, and there is no per-call
opt-out. Start the task from a non-transactional session:

```python
task = await (
    session.background_task()
    .update(accounts)
    .bin("audited").set_to(True)
    .execute()
)
```

(txn-in-doubt)=
## When a Commit Fails In Doubt

Most commit failures end the transaction: it is finalized, and the session
will not accept another `commit()` or `abort()`.

One does not. If the roll-forward *mark* may or may not have reached the
server — an in-doubt outcome, `commit_error_type` `MARK_ROLL_FORWARD_ABANDONED`
with `in_doubt` set — the server may still be committing the transaction. The
session keeps it open, and calling `commit()` again is the only way to resolve
it from the client side:

```python
tx = session.transaction()
await tx.__aenter__()
try:
    await tx.upsert(key).put({"balance": 100}).execute()
    await tx.commit()
except CommitError as exc:
    if exc.in_doubt:
        await tx.commit()      # the transaction is still open; retry resolves it
    else:
        raise
```

`abort()` is **refused** from that point and raises: rolling back could discard
writes the server is in the middle of committing. The refusal does not finalize
the session either, so the commit path stays available afterwards.

A `with` block that exits while a transaction is in this state leaves it alone
rather than attempting an abort it knows will be refused — which also keeps the
original `CommitError` from being replaced by the refusal. Handling the retry
means calling `commit()` explicitly, inside the block.

`do_in_transaction` handles it for you. It re-issues only the commit, never the
block, since the first commit may still land and re-running the block could
apply its writes twice. The re-issues come out of the attempts the block left
over, with the same pause between them, and stop early if the transaction has
expired. If the commit is still in doubt when the attempts run out, the
`CommitError` is raised. Implicit batch-write transactions behave the same way.

## Tuning the Verify and Roll Phases

A commit runs two system phases: *verify* re-reads every record the
transaction touched to confirm its version, and *roll* moves the records
forward on commit (or back on abort). Both are batch commands with their own
timeouts and retries — out of the box they use generous defaults (10 s total,
3 s socket, 5 retries, 1 s between attempts, master replica; verify reads
linearized) because giving up mid-commit is far more expensive than a slow
one.

Tune them per behavior with the ``system_txn_verify`` / ``system_txn_roll``
scopes — from code:

```python
from datetime import timedelta
from aerospike_sdk import Behavior
from aerospike_sdk.policy import Settings

patient = Behavior.DEFAULT.derive_with_changes(
    "patient_commits",
    system_txn_verify=Settings(total_timeout=timedelta(seconds=30)),
    system_txn_roll=Settings(max_retries=8),
)

async with client.create_session(patient).transaction() as tx:
    ...
```

or from the [SDK config file](dynamic-sdk-config.md) with the same block
names. The resolved values are inspectable via
`Behavior.get_txn_verify_settings()` / `get_txn_roll_settings()`, and apply
to explicit transactions (``transaction()`` sessions and
``do_in_transaction``). Implicit batch-write transactions (below) run on the
built-in defaults.

## One Transaction, One Namespace

A transaction is scoped to a single namespace: the first command binds it, and
every later command must use the same one. The client checks this before
sending anything, and the two shapes differ because the intent does:

```python
# Explicit transaction: the whole call is rejected.
async def op(tx):
    await tx.upsert([users.id(1), orders.id(2)]).put({"v": 1}).execute()

await session.do_in_transaction(op)      # raises AerospikeError
# Error -1: Namespace must be the same for all commands in the Transaction.
# orig: users_ns new: orders_ns
```

You asked for atomicity, and a batch spanning namespaces cannot provide it, so
the constraint fails the submitted call rather than reporting row by row. The
error carries ``ResultCode.CLIENT_ERROR`` and is raised whatever ``on_error``
strategy the call was given: there are no per-key outcomes to report, because
nothing was sent. Nothing is written — there is no partial commit.

``execute()`` raises at the call. ``stream()`` returns first and raises on the
first iteration, the same place any batch-wide failure surfaces for a lazy
stream.

An **implicit** batch-write transaction is different: you did not ask for one,
so a mixed-namespace batch simply does not get wrapped, and each key is judged
on its own.

```python
# No explicit transaction: no MRT is applied, and each key reports separately.
stream = await session.upsert([users.id(1), orders.id(2)]).put({"v": 1}).execute()
```

(txn-implicit-batch-write)=
## Implicit Batch-Write Transactions

A multi-key write batch against a strong-consistency namespace is
automatically wrapped in a transaction when it is not already inside one,
so its writes commit atomically — all keys land together, or none do:

```python
# No explicit transaction, SC namespace, MRT-capable cluster:
# implicitly runs inside a transaction and commits on success.
await session.upsert(customers.ids(1, 2, 3, 4, 5)) \
    .put({"fixed": True, "pendingCosts": 0}) \
    .execute()
```

The wrap fires only when **all** of the following hold; otherwise the
batch executes exactly as before:

- the batch contains writes (multi-key `upsert`/`insert`/`update`/
  `replace`/`delete`/`touch`/UDF, or a chain whose segments span
  multiple keys with write verbs) and targets more than a single key,
- every key's namespace is strong-consistency,
- no explicit transaction is active and the operation was not opted out
  with `with_txn(None)`,
- `implicit_batch_write_transactions` is enabled (the default).

Transient conflicts and failed commits are retried with a fresh
transaction using the same settings-driven loop as explicit
transactions. All three knobs live in
[`TransactionSettings`](../api/system-settings.md) and can come from the
[SDK config file](dynamic-sdk-config.md) (hot-reloaded, effective on the
next operation) or `with_system_settings(...)`:

```python
from aerospike_sdk.policy import SystemSettings, TransactionSettings

settings = SystemSettings(
    transactions=TransactionSettings(
        implicit_batch_write_transactions=False,   # default True
        # number_of_attempts=10,                   # attempts, first try included
        # sleep_between_attempts=timedelta(milliseconds=20),
    ),
)
```

Two caveats. The lazy streaming terminal (`stream`) never wraps —
an implicit commit would have to wait for the stream to drain; use the
buffered `execute()` or an explicit transaction when atomicity is
required. And because the wrap inherits full transaction semantics, a
batch whose commit cannot be verified (for example, deleting
already-tombstoned records) raises `CommitFailedError` instead of
returning per-key soft errors — opt out with `with_txn(None)` for
cleanup-style deletes that do not need atomicity.

## Nesting

Calling `do_in_transaction` on a transactional session joins the transaction
already in progress rather than starting a second one, so the whole block stays
atomic. The outermost call owns the commit and the retrying.

```python
async def audit(tx):
    await tx.upsert(log_key).put({"event": "transfer"}).execute()

async def transfer(tx):
    await tx.upsert(src).put({"balance": 90}).execute()
    await tx.do_in_transaction(audit)      # joins; does not open a second txn

await session.do_in_transaction(transfer)
```

Retry counts and the pause between attempts come from the cluster's
`TransactionSettings` (10 attempts, 20 ms apart, by default) unless
`do_in_transaction` is given explicit `max_attempts` /
`sleep_between_retries`. The same settings drive the implicit transactions the
SDK opens for batch writes, so both get identical treatment.

A version mismatch is retried immediately: the record changed, but nothing is
left locked. A blocked record or a failed commit waits first, for the
configured pause +/- 50% (5 ms becomes anywhere from 3 ms to 7 ms), so
transactions that collided do not retry in lockstep. A pause of `0` never
waits.

(txn-errors)=
## Errors

| Error | Meaning |
|-------|---------|
| `CommitError` | The commit's verify or roll phase failed. `commit_error_type` names the stage, and `verify_records` / `roll_records` carry the per-key outcomes when available, so you can tell whether anything landed. The `in_doubt` flag — carried by every `AerospikeError`, see [Error Handling](error-handling.md) — indicates whether writes may have reached the server. `do_in_transaction` re-runs the block after a clean verify or mark-roll-forward failure, and re-issues only the commit after one in doubt. An abandoned roll-forward (`commit_error_type` `ROLL_FORWARD_ABANDONED`) is **not** retried: those writes are still provisional and the server will eventually commit them. Retrying would open a second transaction on the same keys. `TxnStatus.ROLL_FORWARD_CLOSE_ABANDONED` is still a successful commit — the writes are durable and only monitor cleanup was left to the server. |
| `MRT_BLOCKED` | Another transaction has one of the records locked. Retry after a pause. |
| `MRT_VERSION_MISMATCH` | A non-transactional write raced with the transaction. Retry immediately. |
| `MRT_EXPIRED` | Transaction monitor TTL elapsed before commit. |
| `MRT_TOO_MANY_WRITES` | Exceeded the per-transaction write limit. |

See Also:
- [`TransactionalSession`](../api/transactional-session.md) — async API reference
- [`TransactionalSession`](../api/sync/transactional-session.md) — sync API reference
- [`TxnStatus`](../api/txn-status.md) — commit and abort outcomes
- [`Session.transaction`](../api/session.md) / [`Session.do_in_transaction`](../api/session.md)
