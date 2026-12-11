# ExecuteTask

The handle returned by
{meth}`BackgroundOperationBuilder.execute() <aerospike_sdk.aio.background.BackgroundOperationBuilder.execute>`,
{meth}`BackgroundUdfBuilder.execute() <aerospike_sdk.aio.background.BackgroundUdfBuilder.execute>`
and their sync equivalents. The server runs a background job on every node
after `execute()` returns, so wait on the task before reading the records the
job changes.

```python
task = await (
    session.background_task()
    .update(users)
    .bin("visits").add(1)
    .execute()
)
await task.wait_till_complete(timeout=60)

# Sync surface
task = sync_session.background_task().delete(users).where("$.expired == true").execute()
task.wait_till_complete_blocking(timeout=60)
```

`wait_till_complete` returns `True` once every node reports the job done and
raises `TimeoutError` if the budget elapses first. `query_status` returns the
current state as a {class}`~aerospike_sdk.TaskStatus`. `task_id` is the id the
server's job listing (`query-show`) reports for this job.

```{eval-rst}
.. autoclass:: aerospike_sdk.ExecuteTask
   :members:
   :undoc-members:
   :show-inheritance:
```
