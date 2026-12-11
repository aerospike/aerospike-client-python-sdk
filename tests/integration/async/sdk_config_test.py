# Copyright 2025-2026 Aerospike, Inc.
#
# Portions may be licensed to Aerospike, Inc. under one or more contributor
# license agreements WHICH ARE COMPATIBLE WITH THE APACHE LICENSE, VERSION 2.0.
#
# Licensed under the Apache License, Version 2.0 (the "License"); you may not
# use this file except in compliance with the License. You may obtain a copy of
# the License at http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
# WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
# License for the specific language governing permissions and limitations under
# the License.

"""SDK config file integration coverage (async).

The async side owns a distinct hot-reload implementation (an ``asyncio.Task``
poller rather than the sync daemon thread) and its own ClusterDefinition
wiring, so both are exercised here; parse/precedence behavior is shared
loader code covered by the unit and sync suites.
"""

import asyncio
import contextlib
import dataclasses
import logging
import os

import pytest

from aerospike_sdk import Behavior, ClusterDefinition, DataSet
from aerospike_sdk.exceptions import AerospikeError, InvalidArgumentError, ResultCode
from aerospike_sdk.metrics import MetricsPolicy
from aerospike_sdk.policy import get_behavior
from aerospike_sdk.policy.system_settings import MetricsSettings
from tests.integration.namespace import general_namespace
from tests.integration.general_auth import apply_general_auth

_IMPLICIT_TRUE = """
system:
  DEFAULT:
    transactions:
      implicit_batch_write_transactions: true
"""
_IMPLICIT_FALSE = """
system:
  DEFAULT:
    connections:
      maximum_connections_per_node: 88
    transactions:
      implicit_batch_write_transactions: false
"""


def _host_port(aerospike_host: str) -> tuple[str, int]:
    if ":" in aerospike_host:
        host, port_str = aerospike_host.split(":", 1)
        return host, int(port_str)
    return aerospike_host, 3000


def _write(tmp_path, name: str, text: str) -> str:
    path = tmp_path / name
    path.write_text(text)
    return str(path)


@contextlib.contextmanager
def _sdk_config_env(path: str):
    prev = os.environ.get("AEROSPIKE_SDK_CONFIG_URL")
    os.environ["AEROSPIKE_SDK_CONFIG_URL"] = path
    try:
        yield
    finally:
        if prev is None:
            os.environ.pop("AEROSPIKE_SDK_CONFIG_URL", None)
        else:
            os.environ["AEROSPIKE_SDK_CONFIG_URL"] = prev


def _bump_mtime(path: str) -> None:
    stat = os.stat(path)
    os.utime(path, (stat.st_atime, stat.st_mtime + 2))


async def test_config_reaches_client_and_operates(aerospike_host, tmp_path):
    """File settings land on the async client and the client operates."""
    host, port = _host_port(aerospike_host)
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", _IMPLICIT_FALSE)):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False
            assert client._policy.max_conns_per_node == 88

            session = cluster.create_session(Behavior.DEFAULT)
            key = DataSet.of(general_namespace(), "sdkconf_it_async").id("k1")
            await session.upsert(key).put({"n": 1}).execute()
            stream = await session.query(key).execute()
            result = await stream.first_or_raise()
            assert result.record.bins == {"n": 1}


async def test_hot_reload_swaps_on_async_client(aerospike_host, tmp_path):
    """The asyncio poller swaps the settings holder when the file changes."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", _IMPLICIT_TRUE)
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is True

            with open(path, "w") as fh:
                fh.write(_IMPLICIT_FALSE)
            _bump_mtime(path)

            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5.0
            while loop.time() < deadline:
                if not client._sdk_settings.transactions.implicit_batch_write_transactions:
                    break
                await asyncio.sleep(0.2)
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False


async def test_metrics_hot_reload_applies_the_whole_policy(aerospike_host, tmp_path):
    """Flipping metrics.enabled in the file turns collection on without a reconnect.

    The re-apply has to go through the cluster, not just the client: enabling
    collection is only part of it, and a policy the cluster never saw leaves
    the histogram shape missing from the exported snapshot.
    """
    host, port = _host_port(aerospike_host)
    off = "system:\n  DEFAULT:\n    metrics:\n      enabled: false\n"
    on = (
        "system:\n  DEFAULT:\n    metrics:\n      enabled: true\n"
        "      extended:\n        operational:\n          enabled: true\n"
        "          latency_unit: microseconds\n          latency_columns: 24\n"
    )
    path = _write(tmp_path, "sdk.yaml", off)
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is False

            with open(path, "w") as fh:
                fh.write(on)
            _bump_mtime(path)

            loop = asyncio.get_running_loop()
            deadline = loop.time() + 8.0
            while loop.time() < deadline:
                if cluster.metrics_enabled():
                    break
                await asyncio.sleep(0.2)
            assert cluster.metrics_enabled() is True

            session = cluster.create_session()
            ds = DataSet.of(general_namespace(), "metrics_reload")
            for i in range(3):
                await session.upsert(ds.id(i)).put({"n": i}).execute()

            document = cluster.metrics_snapshot().to_canonical_dict()
            # Present only if the cluster took the policy, not just the flag.
            assert document["latency_columns"] == 24
            assert document["latency_unit"] == "microseconds"


async def test_usage_counters_enable_from_the_config_file(aerospike_host, tmp_path):
    """``metrics.extended.usage.enabled`` switches the counters on at connect.

    The counters are recorded by this SDK rather than the client core, so the
    flag is honored here without the client core being told anything.
    """
    host, port = _host_port(aerospike_host)
    yaml_text = (
        "system:\n  DEFAULT:\n    metrics:\n      enabled: true\n"
        "      extended:\n        usage:\n          enabled: true\n"
    )
    path = _write(tmp_path, "sdk.yaml", yaml_text)
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            session = cluster.create_session()
            ds = DataSet.of(general_namespace(), "usage_from_file")
            for i in range(3):
                await session.upsert(ds.id(i)).put({"n": i}).execute()

            usage = cluster.metrics_snapshot().usage
            assert usage, "usage counters should be populated"
            assert any(name.startswith("feature.") for name in usage)


async def test_behaviors_section_defines_usable_behavior(aerospike_host, tmp_path):
    """A file-defined behavior is registered at connect and drives real ops."""
    host, port = _host_port(aerospike_host)
    yaml_text = (
        "behaviors:\n"
        "  cfg-reads:\n"
        "    all_operations:\n"
        "      abandon_call_after: 5s\n"
        "      maximum_number_of_call_attempts: 2\n"
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", yaml_text)):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            behavior = get_behavior("cfg-reads")
            assert behavior is not None

            session = cluster.create_session(behavior)
            assert session._cached_read_policy.total_timeout == 5_000
            assert session._cached_read_policy.max_retries == 1

            key = DataSet.of(general_namespace(), "sdkconf_bhv_async").id("k1")
            await session.upsert(key).put({"n": 1}).execute()
            stream = await session.query(key).execute()
            result = await stream.first_or_raise()
            assert result.record.bins == {"n": 1}


async def test_behaviors_hot_reload_updates_live_session(aerospike_host, tmp_path):
    """Editing a behavior in the file updates an already-created session."""
    host, port = _host_port(aerospike_host)
    yaml_text = "behaviors:\n  cfg-hot:\n    all_operations:\n      abandon_call_after: 5s\n"
    path = _write(tmp_path, "sdk.yaml", yaml_text)
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            session = cluster.create_session(get_behavior("cfg-hot"))
            assert session._cached_read_policy.total_timeout == 5_000

            with open(path, "w") as fh:
                fh.write(yaml_text.replace("5s", "12s"))
            _bump_mtime(path)

            loop = asyncio.get_running_loop()
            deadline = loop.time() + 5.0
            while loop.time() < deadline:
                if session._cached_read_policy.total_timeout == 12_000:
                    break
                await asyncio.sleep(0.2)
            assert session._cached_read_policy.total_timeout == 12_000


async def test_named_profile_selected_by_cluster_name(aerospike_host, tmp_path):
    """A ``system.<cluster-name>`` profile layers over ``DEFAULT`` at connect.

    Requires the server to have a configured cluster name (validated on the
    wire by ``cluster_name``); skips when the server has none.
    """
    host, port = _host_port(aerospike_host)
    async with apply_general_auth(ClusterDefinition(host, port)).connect() as probe:
        cluster_name = probe.cluster_name
    if not cluster_name:
        pytest.skip("server has no cluster-name configured")

    yaml_text = (
        "system:\n"
        "  DEFAULT:\n"
        "    transactions:\n"
        "      implicit_batch_write_transactions: true\n"
        f"  {cluster_name}:\n"
        "    transactions:\n"
        "      implicit_batch_write_transactions: false\n"
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", yaml_text)):
        async with (
            apply_general_auth(ClusterDefinition(host, port))
            .cluster_name(cluster_name)
            .connect()
        ) as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False


async def test_server_reported_name_selects_its_block(aerospike_host, tmp_path):
    """A `system.<clusterName>` block applies without the name being declared.

    Deliberately keyed on `metrics.enabled` alone: it means the same thing at
    every layer of the config schema, so this test does not move when the
    histogram keys do.
    """
    host, port = _host_port(aerospike_host)
    async with apply_general_auth(ClusterDefinition(host, port)).connect() as probe:
        reported = probe.cluster_name
    if not reported:
        pytest.skip("cluster reports no name")

    yaml_text = (
        "system:\n"
        "  DEFAULT:\n"
        "    metrics:\n"
        "      enabled: false\n"
        f"  {reported}:\n"
        "    metrics:\n"
        "      enabled: true\n"
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", yaml_text)):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is True   # DEFAULT says false


async def test_an_undeclared_name_that_matches_nothing_leaves_default(
    aerospike_host, tmp_path
):
    """Discovery only selects a block that exists; otherwise DEFAULT stands."""
    host, port = _host_port(aerospike_host)
    yaml_text = (
        "system:\n"
        "  DEFAULT:\n"
        "    metrics:\n"
        "      enabled: true\n"
        "  no-such-cluster:\n"
        "    metrics:\n"
        "      enabled: false\n"
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", yaml_text)):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is True


async def test_connect_time_settings_in_a_discovered_block_are_reported(
    aerospike_host, tmp_path, caplog
):
    """A discovered block whose settings are already spent says so.

    Selection happens after the connection is open, so the block's
    connection-shaping settings cannot take effect. Applying half of it
    silently would be worse than not applying it at all -- the operator has to
    be told which half, and how to get the rest.
    """

    host, port = _host_port(aerospike_host)
    async with apply_general_auth(ClusterDefinition(host, port)).connect() as probe:
        reported = probe.cluster_name

    profile = reported or "some-other-cluster"
    yaml_text = (
        "system:\n"
        "  DEFAULT:\n"
        "    transactions:\n"
        "      implicit_batch_write_transactions: true\n"
        f"  {profile}:\n"
        "    transactions:\n"
        "      implicit_batch_write_transactions: false\n"
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", yaml_text)):
        with caplog.at_level(logging.WARNING):
            async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
                settings = cluster._sdk_client._sdk_settings
    if reported:
        assert f"system.{profile}" in caplog.text
        assert "cannot take effect on a connected client" in caplog.text
        assert "transactions" in caplog.text
        # Reported, not applied: the value stays what the connection was built with.
        assert settings.transactions.implicit_batch_write_transactions is True
    else:
        assert "cannot take effect" not in caplog.text


async def test_the_file_owns_the_switch_it_sets(aerospike_host, tmp_path):
    """While the file sets ``metrics.enabled``, the API refuses to flip it."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      enabled: false\n")
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            with pytest.raises(InvalidArgumentError) as info:
                cluster.enable_metrics()
            assert info.value.result_code == ResultCode.PARAMETER_ERROR
            assert cluster.metrics_enabled() is False

    path = _write(tmp_path, "on.yaml", "system:\n  DEFAULT:\n    metrics:\n      enabled: true\n")
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is True
            with pytest.raises(AerospikeError):
                cluster.disable_metrics()
            assert cluster.metrics_enabled() is True


async def test_a_file_silent_on_enabled_leaves_the_switch_to_code(aerospike_host, tmp_path):
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      labels:\n        owner: ops\n")
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            cluster.enable_metrics()
            assert cluster.metrics_enabled() is True
            cluster.disable_metrics()
            assert cluster.metrics_enabled() is False


async def test_file_metrics_keys_layer_over_the_code_policy(aerospike_host, tmp_path):
    """Applied when code enables, re-applied on reload, and dropped keys fall back to code."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      labels:\n        owner: ops\n")
    with _sdk_config_env(path):
        async with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            cluster.enable_metrics(MetricsPolicy(labels={"team": "billing"}))
            assert cluster.metrics_snapshot().to_canonical_dict()["labels"] == {"owner": "ops"}

            client = cluster._sdk_client
            client._apply_sdk_settings(dataclasses.replace(
                client._sdk_settings, metrics=MetricsSettings(latency_columns=4),
            ))
            doc = cluster.metrics_snapshot().to_canonical_dict()
            assert doc["labels"] == {"team": "billing"}
            assert doc["latency_columns"] == 4
            assert cluster.metrics_enabled() is True
