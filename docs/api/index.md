# API Reference

The Aerospike Python SDK is organized into three layers:

## Async API

The primary API. All operations are `async`/`await`.

| Class | Description |
|-------|-------------|
| [`ClusterDefinition`](cluster-definition.md) | Entry point — configure seeds/auth/TLS, then `connect()` |
| [`AsyncPool`](async-pool.md) | Multi-loop async pool — N event loops × N cluster members for parallel async work (free-threaded Python) |
| [`Cluster`](cluster.md) | Live cluster connection returned by `ClusterDefinition.connect()` |
| [`Node`](node.md) | One server node: address, version, and per-node info commands |
| [`Session`](session.md) | Scoped reads and writes with a fixed `Behavior` |
| [`QueryBuilder`](query.md) | Build and execute read queries (point, set, batch) |
| [`WriteSegmentBuilder`](write-segment.md) | Build and execute writes (upsert, insert, update, replace, delete) |
| [`RowWriteBuilder`](row-write.md) | Tabular writes: a bin schema, then one row per record |
| [`CdtReadBuilder`](cdt-read.md) | Read operations on list and map CDTs |
| [`CdtWriteBuilder`](cdt-write.md) | Write operations on list and map CDTs |
| [`StringOperation`](string-builder.md) | Server-side string operation factory + flag types |
| [Operation builders](operations.md) | `MapOperation`, `ListOperation` and the other factories for `add_operation()`, with their policy and flag types |
| [`IndexBuilder`](index-builder.md) | Create and drop secondary indexes |
| [`IndexTask`](index-task.md) | Handle returned by index creation; wait until the index is built |
| [`DropIndexTask`](drop-index-task.md) | Handle returned by dropping an index; wait for cluster-wide completion |
| [`BackgroundTaskSession`](background.md) | Server-side background jobs (update, delete, touch, UDF) |
| [`ExecuteTask`](execute-task.md) | Handle returned by a background job; wait for cluster-wide completion |
| [`UdfFunctionBuilder`](udf.md) | Foreground UDF execution |
| [`RegisterTask`](register-task.md) | Handle returned by UDF registration; wait for cluster-wide completion |
| [`UdfRemoveTask`](udf-remove-task.md) | Handle returned by UDF removal; wait for cluster-wide completion |
| [`TaskStatus`](task-status.md) | State reported by a task's `query_status` |
| [`InfoCommands`](info.md) | Aerospike info protocol commands |
| [`TransactionalSession`](transactional-session.md) | Multi-record transactions |
| [`TxnStatus`](txn-status.md) | Outcome of a transaction commit or abort |

## Sync API

Synchronous wrappers for the async API. Same functionality, no `async`/`await`.

| Class | Description |
|-------|-------------|
| [`ClusterDefinition`](sync/cluster-definition.md) | Sync entry point — configure, then `connect()` |
| [`Cluster`](sync/cluster.md) | Sync cluster handle |
| [`Node`](sync/node.md) | Sync server node view |
| [`Session`](sync/session.md) | Sync session |
| [`QueryBuilder`](sync/query.md) | Sync query builder |
| [`WriteSegmentBuilder`](sync/write-segment.md) | Sync write builder (upsert, insert, update, replace, delete) |
| [`RowWriteBuilder`](sync/row-write.md) | Sync tabular writes |
| [`IndexBuilder`](sync/index-builder.md) | Sync secondary index builder |
| [`BackgroundTaskSession`](sync/background.md) | Sync server-side background jobs |
| [`UdfFunctionBuilder`](sync/udf.md) | Sync foreground UDF execution |
| [`InfoCommands`](sync/info.md) | Sync info protocol commands |
| [`TransactionalSession`](sync/transactional-session.md) | Sync multi-record transactions |
| [`RecordStream`](sync/record-stream.md) | Sync iterator over query results |

## Core

Shared types used by both async and sync APIs.

| Class | Description |
|-------|-------------|
| [`DataSet`](dataset.md) | Namespace + set pair, key factory |
| [`Key`](key.md) | One record's identity: namespace, set, user key, and digest |
| [`HllConfig`](hll-config.md) | HyperLogLog bin precision (index + minhash bit counts) |
| [`SortedMap`](sorted-map.md) | Declares a map bin key-ordered on a plain write |
| [`GeoJSON`](geojson.md) | A geospatial value, for use inside a list, a map, or a `put` dict |
| [`RecordResult`](record-result.md) | Single result from a query or batch |
| [`OperationResult`](operation-result.md) | Typed-accessor wrapper around a single operation's value |
| [`RecordStream`](record-stream.md) | Async iterator over query results |
| [`Behavior`](behavior.md) | Policy presets (timeouts, consistency) |
| [`Selector`](selector.md) | Names a combination of operations for the `on` entries of a derived `Behavior` |
| [Policy enums](policy-enums.md) | `Replica`, `ReadModeAP`, `ReadModeSC`, `CommitLevel`: values of the enum-typed `Settings` fields |
| [`ClusterDefinition`](cluster-definition.md) | Cluster connection configuration |
| [`SystemSettings`](system-settings.md) | Global system-level tunables |
| [Seed discovery, address translation](discovery.md) | Seed candidate providers, address translators, and their settings |
| [`ErrorStrategy`](error-strategy.md) | Error handling strategies |
| [`Exceptions`](exceptions.md) | Exception hierarchy |
| [`ResultCode`](result-code.md) | Server and client result codes carried on every error and record result |
| [`ErrorDetailVerbosity`](error-detail-verbosity.md) | How much server error detail to request: subcode, message, expression trace |
| [`ExpressionTrace`](expression-trace.md) | Structured expression build trace on `AerospikeError` (verbosity 3) |
| [`QueryHint`](query-hint.md) | Query optimization hints |
| [`Vector`, `BinDataType`, `Order`](vector.md) | Vector bin values, distance metrics, and Top-K order key types |
| [`Metrics`](metrics.md) | Metrics policy, snapshot, and derived latency views |
| [`SdkLoggers`](loggers.md) | Stable logger names for operator tuning |

## Expressions

| Class / Function | Description |
|-----------------|-------------|
| [`Exp`](exp.md) | Programmatic expression builder |
| [`PreparedAel`](prepared-ael.md) | AEL template that binds parameters as typed literals |

String AEL for `.where()` is compiled on the server (field 43) — see the
[AEL guide](../guide/expression-ael.md).

```{toctree}
:hidden:
:maxdepth: 1

async-pool
cluster
node
session
query
write-segment
row-write
cdt-read
cdt-write
string-builder
operations
index-builder
index-task
drop-index-task
background
execute-task
udf
register-task
udf-remove-task
task-status
info
transactional-session
txn-status
sync/cluster
sync/node
sync/session
sync/query
sync/write-segment
sync/row-write
sync/transactional-session
sync/record-stream
sync/cluster-definition
sync/index-builder
sync/background
sync/info
sync/udf
dataset
key
hll-config
sorted-map
geojson
record-result
operation-result
record-stream
behavior
selector
policy-enums
cluster-definition
system-settings
discovery
error-strategy
error-detail-verbosity
expression-trace
exceptions
result-code
query-hint
vector
metrics
loggers
exp
prepared-ael
```
