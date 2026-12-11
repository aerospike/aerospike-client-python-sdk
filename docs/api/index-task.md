# IndexTask

The handle returned by
{meth}`IndexBuilder.create() <aerospike_sdk.aio.operations.index.IndexBuilder.create>`
and its sync equivalent. The server builds a secondary index after `create()`
returns, and a query through an index that is still building can miss records
that are already written, so wait on the task before the first such query.

```python
task = await (
    session.index(users)
    .on_bin("email")
    .named("email_idx")
    .string()
    .create()
)
await task.wait_till_complete(timeout=60)

# Sync surface
task = sync_session.index(users).on_bin("age").named("age_idx").integer().create()
task.wait_till_complete_blocking(timeout=60)
```

`wait_till_complete` returns `True` once every node has finished building the
index and raises `TimeoutError` if the budget elapses first. `query_status`
returns the current state as a {class}`~aerospike_sdk.TaskStatus`.
{class}`~aerospike_sdk.DropIndexTask`, returned when an index is dropped, has
the same four methods.

```{eval-rst}
.. autoclass:: aerospike_sdk.IndexTask
   :members:
   :undoc-members:
   :show-inheritance:
```
