# DropIndexTask

The handle returned by
{meth}`IndexBuilder.drop() <aerospike_sdk.aio.operations.index.IndexBuilder.drop>`,
{meth}`Session.drop_index() <aerospike_sdk.aio.session.Session.drop_index>` and
their sync equivalents. It has the same four methods as
{class}`~aerospike_sdk.IndexTask`: wait on it before creating a replacement
index under the same name.

```python
task = await session.drop_index(users, "email_idx")
await task.wait_till_complete(timeout=30)

# Sync surface
task = sync_session.drop_index(users, "email_idx")
task.wait_till_complete_blocking(timeout=30)
```

`wait_till_complete` returns `True` once the index is gone from every node
and raises `TimeoutError` if the budget elapses first. `query_status` returns
the current state as a {class}`~aerospike_sdk.TaskStatus`.

```{eval-rst}
.. autoclass:: aerospike_sdk.DropIndexTask
   :members:
   :undoc-members:
   :show-inheritance:
```
