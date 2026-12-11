# Seed Discovery and Address Translation

Two connect-time settings for clusters whose addresses are not fixed or not
directly reachable:

- **Seed discovery** finds the seed hosts at connect, and keeps finding them
  while the client runs, from DNS, AWS EC2 tags, or a provider you write.
- **Address translation** rewrites the addresses nodes advertise to each
  other before the client connects to them, for clients outside the
  cluster's network (Kubernetes, NAT, a load balancer port per node).

Both are set on the `ClusterDefinition` or in the
[SDK config file](dynamic-sdk-config.md), and both are read at `connect()`.

## Seed discovery

```python
from aerospike_sdk import ClusterDefinition, DnsRecordType, DnsSeedCandidateProvider

cluster_def = ClusterDefinition(hosts=[]).with_seed_discovery(
    DnsSeedCandidateProvider(
        ["_aerospike._tcp.prod.example.com"], record_type=DnsRecordType.SRV,
    ),
)

async with cluster_def.connect() as cluster:
    ...
```

The provider's hosts combine with the hosts the definition was created with,
per `merge_policy`:

| `merge_policy` | Seeds tried |
|---|---|
| `MERGE` (default) | the definition's, then the provider's |
| `REPLACE` | both at connect; afterwards each refresh's hosts replace the list |
| `DISCOVERY_ONLY` | the provider's, falling back to the definition's when it returns none |

Create the definition with `hosts=[]` to rely on the provider alone. A refresh
that fails keeps the previous seeds, so a provider error never empties a
running client's seed list. A refresh that returns no host is an answer, not a
failure, and is merged like any other: under `MERGE` and `DISCOVERY_ONLY` the
definition's hosts remain, and under `REPLACE` the client has no seed until a
later refresh returns hosts. A client that is already connected keeps its
nodes either way; seeds matter only when it has to find the cluster again.
When the provider fails at connect, or returns no host, and no seed is left to
try, `connect()` raises `SeedDiscoveryError`.

### Providers

| Provider | Finds seeds from | Refreshes |
|---|---|---|
| `StaticSeedCandidateProvider` | a fixed list | never |
| `DnsSeedCandidateProvider` | A or SRV records | in either execution mode |
| `AwsEc2TagSeedCandidateProvider` | running EC2 instances matching tag filters | in thread mode only |
| a `SeedCandidateProvider` subclass | your code | in thread mode only |

`DnsSeedCandidateProvider` sends its queries to `servers`, or else to the
`nameserver` entries of `/etc/resolv.conf`, or on Windows to the DNS servers
of the network adapters.

The AWS provider signs its own `DescribeInstances` request. It resolves
credentials from `credentials=`, or else the environment, the shared profile,
EKS web identity, ECS, and the instance metadata service, in that order. A
`credentials_hook` replaces that chain. The hook is called on the refreshing
task, so it must return credentials obtained elsewhere rather than call AWS
itself:

```python
from aerospike_sdk import AwsCredentials, AwsEc2TagSeedCandidateProvider

provider = AwsEc2TagSeedCandidateProvider(
    "us-west-2",
    {"tag:aerospike-cluster": ["prod"]},
    credentials_hook=lambda: AwsCredentials(
        role.access_key_id, role.secret_access_key, role.session_token, role.expiration,
    ),
)
```

A provider of your own subclasses `SeedCandidateProvider`. Each refresh runs
on a thread of its own, so `refresh_seed_candidates` may block. `connect()`
waits at most `refresh_timeout` for the first refresh, then goes on with the
seeds the cluster definition was created with, or fails if there are none.
`needs_periodic_refresh` must be cheap and return the same value every time:
the SDK calls it whenever it resolves its settings.

```python
from datetime import timedelta

from aerospike_sdk import ClusterDefinition, Host, SeedCandidateProvider


class RegistryProvider(SeedCandidateProvider):
    def __init__(self, registry):
        self.registry = registry

    def refresh_seed_candidates(self, ctx):
        return [Host(node.address, node.port) for node in self.registry.lookup("aerospike")]

    def needs_periodic_refresh(self):
        return True


cluster_def = ClusterDefinition("10.0.0.1", 3000).with_seed_discovery(
    RegistryProvider(registry), refresh_timeout=timedelta(seconds=5),
)
```

### Execution mode

The `execution_mode` argument chooses where the periodic refreshes run:

- `DiscoveryExecutionMode.THREAD`, the default, runs them on a background task
  of the client, apart from the cluster tend. A refresh may take up to
  `refresh_timeout`.
- `DiscoveryExecutionMode.TEND` runs them on the cluster tend task. A refresh
  must finish within `tend_refresh_deadline`, so that it cannot hold up the
  tend.

A built-in provider's own `timeout` (2 s by default for DNS, 5 s for AWS tags,
for the first refresh as for every later one) may not exceed the limit
of the mode it runs in, or `connect()` fails. In tend mode, lower it to fit
the deadline:

```python
from aerospike_sdk import ClusterDefinition, DiscoveryExecutionMode, DnsSeedCandidateProvider

cluster_def = ClusterDefinition(hosts=[]).with_seed_discovery(
    DnsSeedCandidateProvider(["seeds.prod.example.com"], timeout=80),
    execution_mode=DiscoveryExecutionMode.TEND,
)
```

The AWS provider runs in thread mode only: `TEND` with it raises
`AerospikeError` with `ResultCode.PARAMETER_ERROR`. So does a
`SeedCandidateProvider` subclass whose `needs_periodic_refresh()` returns
`True`, because a call into Python cannot be held to the tend deadline. A
subclass that is called once, at connect, is accepted in either mode.

In thread mode a periodic refresh that takes longer than `refresh_timeout` is
logged, and its result is still used.

| Setting | Default | Applies to |
|---|---|---|
| `execution_mode` | `THREAD` | every periodic provider |
| `refresh_interval` | 30 s | every periodic provider; at least the tend interval |
| `refresh_timeout` | 10 s | refreshes in thread mode; the single refresh of a subclass called once, in either mode |
| `tend_refresh_deadline` | 100 ms | refreshes in tend mode; at most half the tend interval |

## Address translation

```python
from aerospike_sdk import ClusterDefinition, PortMapAddressTranslator, TranslationMissMode

cluster_def = ClusterDefinition("lb.example.com", 30001).with_address_translation(
    PortMapAddressTranslator({
        "10.0.0.1:3000": "lb.example.com:30001",
        "10.0.0.2:3000": "lb.example.com:30002",
    }),
    on_miss=TranslationMissMode.STRICT,
)
```

| Translator | Rewrites |
|---|---|
| `StaticMapAddressTranslator` | advertised host to host, keeping the port; what `ip_map()` builds |
| `PortMapAddressTranslator` | advertised `host:port` to `host:port` |
| `PassThroughAddressTranslator` | nothing |

A translator replaces `ip_map()`. `on_miss` decides what happens to an
address the translator has no mapping for: `PASS_THROUGH` (the default)
connects to it as advertised, `STRICT` skips that node. A seed is held to the
same rule: under `STRICT` the translator needs a mapping for each seed's own
advertised address, or `connect()` raises `AddressTranslationError` when no
seed is left. Calling `with_address_translation(on_miss=...)` without a
translator keeps `ip_map()`.

## DNS lookups

The client resolves seed, peer and node hostnames with the system resolver,
so `/etc/hosts` and the `resolv.conf` search list apply. It puts no time limit
of its own on a lookup: a slow resolver holds up the cluster tend, or
`connect()` while it seeds, for as long as the system is configured to wait.
The tend and connection timeouts cover connecting to an address, not finding
it.

Bound lookups in the resolver configuration:

- On a host, set `options timeout:` (seconds per attempt) and `attempts:` in
  `/etc/resolv.conf`, for example `options timeout:1 attempts:2`.
- On Kubernetes, set the same options in the pod's `dnsConfig`:

```yaml
dnsConfig:
  options:
    - name: timeout
      value: "1"
    - name: attempts
      value: "2"
```

`DnsSeedCandidateProvider` is a separate path: it sends its own queries and
bounds them with its `timeout`.

## In the SDK config file

Both settings have a block in each `system:` profile. Times are written with
a unit, like every other time in the file:

```yaml
system:
  production:
    discovery:
      provider: dns              # static (default), dns or aws-tags
      merge_policy: discovery_only
      execution_mode: tend       # thread (default) or tend
      refresh_interval: 30s
      refresh_timeout: 10s
      tend_refresh_deadline: 100ms
      dns:
        names: [_aerospike._tcp.prod.example.com]
        record_type: srv         # a (default) or srv
        port: 3000
        tls_name: prod
        timeout: 80ms
        servers: ["10.0.0.53:53"]
    translation:
      provider: port-map         # static-map (default), port-map or pass-through
      on_miss: strict            # pass_through (default) or strict
      port_map:
        "10.0.0.1:3000": "lb.example.com:30001"
```

The AWS provider takes an `aws` block instead of `dns`:

```yaml
    discovery:
      provider: aws-tags
      aws:
        region: us-west-2
        filters:
          "tag:aerospike-cluster": [prod]
        address_field: private_ip  # private_ip, public_ip, private_dns or public_dns
        port: 3000
        timeout: 80ms
```

The file layers over the code per field, like every other `system:` setting:
a block that sets only `merge_policy` keeps the provider passed in code.
`provider: static` clears a provider set in code. In `translation`, a
`static_map` without `provider` means `static-map`; `provider: static-map`
without a map restores `ip_map()`; and a block with neither keeps the
translator from code and sets only `on_miss`.

An invalid value is handled like any other in the file: it is skipped with a
warning and the rest of the file applies. A provider or translator is one
setting with its option block, so an invalid option skips the whole provider
rather than build half of one. An `execution_mode` its provider does not run
in is skipped the same way. Unknown keys warn, and fail the connect under
`with_strict_config()`.

Both blocks are read at connect. A reloaded file that changes them logs a
warning that the change takes effect when the client reconnects.

## Errors

| Exception | Result code | Raised when |
|---|---|---|
| `SeedDiscoveryError` | `SEED_DISCOVERY_FAILED` | the provider fails at connect, or returns no host, and no seed is left |
| `AddressTranslationError` | `TRANSLATION_MISS`, `TRANSLATION_COLLISION` | a translation failure reaches the caller |
| `AlternateAddressMissingError` | `ALTERNATE_ADDRESS_MISSING` | alternate services are on and a seed that has peers publishes no alternate address |

All three are `ConnectionError` subclasses. A translation miss under `STRICT`, or
two nodes translated to one address, skips the node and logs why, so for a
peer these failures show in the log rather than as an exception. For a seed,
`connect()` raises the miss when it leaves no seed to connect to.
