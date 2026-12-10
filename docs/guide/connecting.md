# Connecting to a Cluster

## Basic Connection

`ClusterDefinition` is the entry point for every connection. Connect it to
obtain a `Cluster`, then create sessions from that cluster:

::::{tab-set}

:::{tab-item} Async
```python
from aerospike_sdk import ClusterDefinition

async with ClusterDefinition("localhost", 3000).connect() as cluster:
    session = cluster.create_session()
    # ... use session ...
```
:::

:::{tab-item} Sync
```python
from aerospike_sdk.sync import ClusterDefinition

with ClusterDefinition("localhost", 3000).connect() as cluster:
    session = cluster.create_session()
    # ... use session ...
```
:::

::::

The `Cluster` returned by `connect()` supports the context-manager protocol,
which automatically closes the connection on exit.

## Multiple Seeds and IPv6

To seed from more than one node, pass a list of `Host`. An IPv6 address is
given bare, without brackets:

```python
from aerospike_sdk import ClusterDefinition, Host

cluster_def = ClusterDefinition(hosts=[
    Host("10.0.0.1", 3000),
    Host("fd00::2", 3000),
    Host("db3.example.com", 4333, tls_name="db3"),
])
```

`Host.parse_hosts` builds the same list from a comma-separated string, such as
one read from configuration. Each entry is `host[:tls_name][:port]`, with an
IPv6 address in brackets, and entries without a port take the default:

```python
hosts = Host.parse_hosts("10.0.0.1,[fd00::2]:3000,db3.example.com:db3:4333", 3000)
```

With a single field after the host, an all-digit value is the port and
anything else is the TLS name. Malformed entries, including an IPv6 address
without brackets, raise `ValueError` rather than producing a wrong host.

## Sync usage

The same surface is available without asyncio — no `async`/`await`, no event
loop — useful for sync codebases or when a dependency forbids asyncio. Connect
through the sync `ClusterDefinition` and every builder chain reads the same,
minus the `await`:

```python
from aerospike_sdk import Behavior, DataSet
from aerospike_sdk.sync import ClusterDefinition


def main():
    with ClusterDefinition("localhost", 3000).connect() as cluster:
        session = cluster.create_session(Behavior.DEFAULT)
        users = DataSet.of("test", "users")

        # High-level key-value writes
        session.upsert(users.id(1)).put({"name": "Alice", "age": 28, "country": "UK"}).execute()
        session.upsert(users.id(2)).put({"name": "Bob", "age": 35, "country": "US"}).execute()

        # Filtered query with AEL — same builder API as async
        results = (
            session.query(users)
            .where("$.age > 25 and $.country == 'US'")
            .execute()
        )
        for row in results:
            if row.is_ok and row.record is not None:
                print(row.record.bins)


main()
```

The sync surface is an independent synchronous implementation that calls PNC's
blocking entry points directly — there is no per-call event loop and no
per-thread loop runner. Sessions, behaviors, builders, and AEL filters are
identical to the async surface.

## Advanced Configuration

`ClusterDefinition` exposes a fluent builder for credentials, alternate-access,
IP mapping, TLS, rack awareness, and more. Credentials come in four forms:
`with_native_credentials` (internal users), `with_external_credentials`
(LDAP and similar, password sent under TLS), `with_external_insecure_credentials`
(the same without TLS, for trusted networks only), and
`with_certificate_credentials` (PKI). Client-wide connection limits and
timeouts, including `tend_timeout` and `login_timeout`, are
[`SystemSettings`](../api/system-settings.md) passed through `with_system_settings`:

```python
from aerospike_sdk import ClusterDefinition

cluster_def = (
    ClusterDefinition("localhost", 3000)
    .with_native_credentials("username", "password")
    .using_services_alternate()
    .ip_map({"10.0.0.1": "3.72.54.187"})
)

async with cluster_def.connect() as cluster:
    session = cluster.create_session()
    # ...
```

### Alternate access addresses

`using_services_alternate()` makes peer discovery follow each node's
`alternate-access-address` rather than its standard service address. Enable it
only against a cluster that publishes those addresses. Against one that does
not, a seed whose peers list names other nodes is refused, and `connect()`
raises `AlternateAddressMissingError` when that leaves no seed to connect
through. A peer with no alternate address is skipped and logged.

The setting **defaults to on** whenever `AEROSPIKE_USE_SERVICES_ALTERNATE` is
truthy in the environment, so pass `False` explicitly to force it off
regardless of the environment:

```python
cluster_def = ClusterDefinition("localhost", 3000).using_services_alternate(False)
```

### Discovered seeds and translated addresses

To find seed hosts from DNS, AWS EC2 tags or your own code instead of listing
them, use `with_seed_discovery()`. For a client outside the cluster's network,
where the addresses nodes advertise are not reachable, use
`with_address_translation()`, the general form of `ip_map()`. See
[Seed Discovery and Address Translation](discovery.md).

### TLS

Server-side TLS with CA certificate verification:

```python
cluster_def = (
    ClusterDefinition("localhost", 4333)
    .with_tls_config(tls_name="myTlsName", ca_file="/path/to/ca.pem")
    .with_native_credentials("username", "password")
    .using_services_alternate()
)

async with cluster_def.connect() as cluster:
    session = cluster.create_session()
    # ... use session ...
```

With `ca_file`, only the CAs in that file are trusted, so a cluster signed by a
private CA does not also accept certificates from public ones. Without it, the
server is verified against public CA roots compiled into the client. These are
fixed when the client is built and do not follow OS certificate updates; pass
`ca_file` to control trust yourself.

Mutual TLS (mTLS) with client certificate authentication:

```python
cluster_def = (
    ClusterDefinition("localhost", 4333)
    .with_tls_config(
        tls_name="myTlsName",
        ca_file="/path/to/ca.pem",
        client_cert_file="/path/to/client-cert.pem",
        client_key_file="/path/to/client-key.pem",
    )
    .with_native_credentials("username", "password")
    .using_services_alternate()
)

async with cluster_def.connect() as cluster:
    session = cluster.create_session()
    # ... use session ...
```

:::{note}
The `tls_name` must match the server's configured TLS name for certificate
validation. It is applied to every host that has no `tls_name` of its own.
Each `with_tls_config()` call replaces any earlier TLS settings.
:::

The client offers TLS 1.3 and TLS 1.2, and each connection uses the newest
version the server allows: TLS 1.3 where the server's `protocols` setting
includes `TLSv1.3`, and TLS 1.2 everywhere else. The client never offers TLS
1.0 or 1.1, which are deprecated on the server and removed in Database 9.0.0.

To restrict the handshake, pass `protocols=["TLSv1.3"]` or a list of
cipher-suite names in `ciphers=`. An empty list raises `ValueError` right away;
omit the argument to allow the defaults. At connect, an unknown name or a
combination that leaves no usable suite (TLS 1.2 with only TLS 1.3 suites, for
example) raises `ValueError`. A client limited to a version the server does
not allow fails to connect with `ConnectionError`.

Under TLS 1.3 a server checks the client's certificate after the client's side
of the handshake is over, and reports a certificate it refuses (one on its
`cert-blacklist`, say) on the first read of the connection. When the client
presents a certificate over TLS 1.3 and does not log in, it therefore confirms
each new connection with one info request before a command uses it. A refused
certificate fails the connection, as it does under TLS 1.2, and no write is
reported in doubt for it. Commands go on over the connections the client
already has and wait for one when none is free. The cost is one round trip
when a connection is opened; commands on pooled connections pay nothing.

For certificate (PKI) authentication, pass `client_cert_file` and
`client_key_file` here and call `with_certificate_credentials()`; connect
refuses PKI without a client certificate.

An encrypted client key (`BEGIN ENCRYPTED PRIVATE KEY`) takes its password as
`client_key_password`. The key must use PBES2 with AES, keyed by
PBKDF2-HMAC-SHA-2 or scrypt, which OpenSSL 1.1 and later write by default;
re-encrypt an older key with `openssl pkcs8 -topk8 -v2 aes-256-cbc`. A missing
or wrong password, a password for a plain key, or a key keyed by PBKDF2-HMAC-SHA1
raises `ValueError` at connect; a key under any other unsupported scheme, such as
3DES, cannot be parsed and fails the connect with `AerospikeError`.

To refuse particular server certificates before they expire, list their serial
numbers in `revoked_serials=`; a listed certificate fails the connection even
when it is otherwise valid. For development and testing only,
`trust_all_certificates=True` accepts a server certificate from any issuer,
expired or not, so no `ca_file` is needed. The certificate must still carry the
TLS name and `revoked_serials` still applies, but the server is not
authenticated, so never use it in production.

TLS for the login exchange only, with cleartext data connections, for trusted
networks where data-plane encryption is not worth its cost:

```python
cluster_def = (
    ClusterDefinition("localhost", 4333)
    .with_tls_config(
        tls_name="myTlsName", ca_file="/path/to/ca.pem", for_login_only=True,
    )
    .with_native_credentials("username", "password")
    .using_services_alternate()
)
```

The credential exchange runs over TLS; that connection is then closed, and
every later connection is opened in cleartext at the node's cleartext service
address. No socket is ever downgraded. The node must advertise a cleartext
service port, and credentials are required: login-only without authentication
would only mean "no TLS at all", so the client refuses it.

### Rack Awareness

```python
cluster = await (
    ClusterDefinition("localhost", 3000)
    .preferring_racks(1, 2)
    .connect()
)
```

### Application Identifier

Tag this client's traffic with an application identifier via `app_id`. The
server records it (as part of the client's user-agent), letting operators
attribute load per calling application. It is separate from the client-library
identifier the SDK reports automatically.

```python
cluster = await (
    ClusterDefinition("localhost", 3000)
    .app_id("billing-service")
    .connect()
)
```

Metrics snapshots carry the same identifier, so client-side latency and errors
join to the server's view of the same application. Leave it unset and the
user-agent reports `not-set`, while the snapshot reports the authenticated user
if there is one, falling back to `not-set` as well — the snapshot's field is
never empty. The authenticated-user fallback applies to metrics only; it is not
repeated in the user-agent, where the server already knows the connection's
user. See {doc}`metrics`.

### SDK Configuration File

Connection pool sizing, circuit-breaker thresholds, tend interval, and named
operation-policy behaviors can also come from a YAML file (the
`AEROSPIKE_SDK_CONFIG_URL` environment variable), read at `connect()` and
hot-reloaded on change. See [Dynamic SDK Configuration](dynamic-sdk-config.md).

## Checking Server Capabilities

Every feature works on every supported server (8.2.0 and later), but a cluster
in the middle of a rolling upgrade can briefly include nodes on an older
build. You can guard a feature before using it there, rather than letting a
call fail at runtime. The `Cluster` reports a feature as supported
only when *every* connected node supports it, so you always guard against the
cluster's least-capable node.

```python
async with ClusterDefinition("localhost", 3000).connect() as cluster:
    if cluster.supports_string_operations():
        await session.upsert(key).bin("s").str_append("!").execute()
    else:
        ...  # fall back

    version = cluster.server_version()   # minimum Version across the cluster
    if version is not None and (version.major, version.minor, version.patch) >= (8, 2, 0):
        ...
```

The probes are `supports_ael()`, `supports_query_operations()`,
`supports_string_operations()`, `supports_query_selection()`, and
`server_version()` (the minimum version across all nodes, or `None` if the
cluster reports no nodes). They read the client's own view of the cluster, so
they are plain methods on both the async and sync `Cluster`, and the answer
reflects current cluster membership.

## Inspecting Cluster Nodes

`server_version()` gives the cluster minimum. To see each node, list them with
`nodes()`, or look one up by name with `get_node()`. Each
[`Node`](../api/node.md) reports its name, address, and version, and can run an
info command against that node alone:

```python
async with ClusterDefinition("localhost", 3000).connect() as cluster:
    print(f"{cluster.cluster_name}: {cluster.node_names()}")

    versions = {node.name: str(node.version) for node in cluster.nodes()}
    if len(set(versions.values())) > 1:
        print(f"rolling upgrade in progress: {versions}")

    node = cluster.get_node("BB9D4EB574A8DA6")
    print(await node.info("statistics"))
```

`cluster.cluster_name` is the name the servers report, or `None` when they have none
configured. If you connected with `ClusterDefinition.cluster_name(...)`, it is the
same name, since nodes reporting any other name are rejected. Unknown names
passed to `get_node()` raise `InvalidNodeError`.

These reads come from the client's own view of the cluster, so they are plain
methods on both the async and sync `Cluster`. Only `Node.info()` goes to the
server, and it is the one you `await` on the async side.

For an info command on every node at once, with parsed results, use
[`InfoCommands`](../api/info.md) and its `*_per_node` variants.

## Sessions

A **Session** binds a connected cluster to a set of policy defaults via a
[`Behavior`](../api/behavior.md). All reads and writes go through a session.

```python
from aerospike_sdk import Behavior

session = cluster.create_session(Behavior.DEFAULT)
fast_session = cluster.create_session(Behavior.READ_FAST)
consistent_session = cluster.create_session(Behavior.STRICTLY_CONSISTENT)

# or derive from a session you already hold; the original is unchanged
fast_session = session.session_for(Behavior.READ_FAST)
```

:::{tip}
Create different sessions for different workloads. A "fast read" session with
short timeouts and a "batch import" session with longer timeouts can coexist
on the same cluster.
:::

## Behaviors

Predefined behaviors:

| Behavior | Description |
|----------|-------------|
| `Behavior.DEFAULT` | Balanced defaults |
| `Behavior.READ_FAST` | Low-latency reads |
| `Behavior.STRICTLY_CONSISTENT` | Strong consistency mode |
| `Behavior.FAST_RACK_AWARE` | Prefer local rack for reads |

Custom behaviors via derivation:

```python
from datetime import timedelta

from aerospike_sdk.policy import Settings

my_behavior = Behavior.DEFAULT.derive_with_changes(
    "generous-timeouts",
    all=Settings(total_timeout=timedelta(seconds=5), max_retries=3),
)
```

Each change names the operations it applies to: `all=` covers every
operation, and narrower scopes such as `reads=`, `reads_batch=`, or
`writes_sc=` override it for their operations.

Building one directly, as `Behavior(name, {Scope.ALL: Settings(...)})`, derives
from `Behavior.DEFAULT` too unless you pass a `parent`, so every behavior keeps
the defaults beneath its own changes.

The fields that choose among server behaviors take a member of an enum from
`aerospike_sdk.policy`, in the scope the setting applies to. Commit level is
an AP setting, so it goes in `writes_ap=`:

```python
from aerospike_sdk.policy import CommitLevel, Settings

fast_writes = Behavior.DEFAULT.derive_with_changes(
    "fast-writes",
    writes_ap=Settings(commit_level=CommitLevel.COMMIT_MASTER),
)
```

`Replica`, `ReadModeAP` and `ReadModeSC` are set the same way; see
[Policy enums](../api/policy-enums.md).

### Targeting a combination

Each keyword covers one dimension: a kind of operation, a shape, a
retryability or a namespace mode. To change settings for a combination, such
as retryable single-key writes on AP namespaces and nothing else, pass `on=` a
list of `(selector, Settings)` pairs:

```python
from datetime import timedelta

from aerospike_sdk.policy import CommitLevel, Selector, Settings

critical_writes = Behavior.DEFAULT.derive_with_changes(
    "critical-writes",
    on=[
        (Selector.writes().retryable().point().ap(), Settings(
            total_timeout=timedelta(seconds=5),
            max_retries=4,
            commit_level=CommitLevel.COMMIT_ALL,
        )),
        (Selector.writes().non_retryable().point().ap(), Settings(
            total_timeout=timedelta(seconds=5),
            max_retries=0,
            commit_level=CommitLevel.COMMIT_ALL,
        )),
    ],
)
```

A [`Selector`](../api/selector.md) starts from `Selector.reads()`,
`Selector.writes()` or `Selector.all()` and narrows with `point()`, `batch()`,
`query()`, `ap()`, `sc()` and, for writes, `retryable()` or `non_retryable()`,
in any order. `Selector.txn_verify()` and `Selector.txn_roll()` name the two
transaction phases.

The settings of a derived behavior resolve in three steps, later winning on
each field a step sets:

1. The parent behavior's settings.
2. The keywords, in a fixed order whatever order you write them in: `all`,
   then `reads` / `writes`, then mode, then retryability, then shape.
3. The `on` entries whose selector matches, from first to last.

So an `on` entry overrides any keyword in the same call, and among `on`
entries the one listed later wins, however broad it is. List the general case
first and the exception after it. A selector may appear more than once; every
entry applies.

An `on` entry that sets a field its selector cannot reach raises `ValueError`
when the behavior is created, for example `commit_level` on a read selector.

(retryable-writes)=
### Retryable and non-retryable writes

`writes_retryable=` and `writes_non_retryable=` split writes by whether a
retry after an in-doubt attempt is safe. A write resolves the retryable
scope when every operation it carries is idempotent; one operation that is
not takes the whole write to the non-retryable scope. `Behavior.DEFAULT`
gives retryable writes two retries and non-retryable writes none.

| Write | Scope |
|-------|-------|
| `set_to`, `put`, `remove_bin`, `session.put`, `put_many` | retryable |
| `delete`, `touch`, reads mixed into a write | retryable |
| `add`, `append`, `prepend` | non-retryable |
| Any list, map, bit, HLL, string, or expression modify | non-retryable |
| UDF | non-retryable |
| `insert` | non-retryable |
| Any write with `ensure_generation_is` | non-retryable |
| `add_operation(op)` | by the operation's own `is_idempotent` |
| Batch | each row by its own operations; the batch-level retry budget is retryable only when every row is |
| Background job | by its operations; a UDF job is non-retryable |

An insert and a generation check take a write off the retryable scope
whatever its operations are. If a first attempt reached the server and only
its reply was lost, a retry would fail a write that succeeded: an insert
with `KEY_EXISTS_ERROR`, a generation check with `GENERATION_ERROR`.

```python
critical = Behavior.DEFAULT.derive_with_changes(
    "critical-writes",
    writes_retryable=Settings(max_retries=4),
)
```

## DataSets

A `DataSet` represents a namespace + set pair and is a convenient key factory:

```python
from aerospike_sdk import DataSet

users = DataSet.of("test", "users")

key = users.id(42)                       # single key
keys = users.ids(1, 2, 3)               # list of keys
digest_key = users.id_from_digest(b"...")  # key from raw digest
```

Pass datasets to session methods to avoid repeating namespace/set strings:

```python
stream = await session.query(users).execute()
await session.upsert(users.id(1)).put({"name": "Alice"}).execute()
```
