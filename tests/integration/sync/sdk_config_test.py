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

"""SDK config file integration coverage (sync).

Connects with ``AEROSPIKE_SDK_CONFIG_URL`` pointing at generated YAML and
asserts the resolved settings reach the client, precedence holds, fail-soft
never blocks a connect, and hot-reload swaps settings on a live client.
"""

import contextlib
import dataclasses
import logging
import os
import time

import pytest

from aerospike_sdk import Behavior, DataSet
from aerospike_sdk.exceptions import AerospikeError, InvalidArgumentError, ResultCode
from aerospike_sdk.metrics import MetricsPolicy
from aerospike_sdk.policy import SystemSettings, TransactionSettings
from aerospike_sdk.policy.system_settings import MetricsSettings
from aerospike_sdk.sync import ClusterDefinition
from tests.integration.namespace import general_namespace
from tests.integration.general_auth import apply_general_auth

_IMPLICIT_FALSE_MAXCONNS = """
system:
  DEFAULT:
    connections:
      maximum_connections_per_node: 77
    transactions:
      implicit_batch_write_transactions: false
"""
_IMPLICIT_TRUE = """
system:
  DEFAULT:
    transactions:
      implicit_batch_write_transactions: true
"""
_IMPLICIT_FALSE = """
system:
  DEFAULT:
    transactions:
      implicit_batch_write_transactions: false
"""
_MALFORMED = "system: [unbalanced : bracket\n"


def _host_port(seed: str) -> tuple[str, int]:
    """Split the fixture-routed seed; reading AEROSPIKE_HOST directly would
    bypass the SC-leg routing that ``aerospike_host`` applies."""
    host, _, port = seed.partition(":")
    return host, int(port or 3000)


def _write(tmp_path, name: str, text: str) -> str:
    path = tmp_path / name
    path.write_text(text)
    return str(path)


@contextlib.contextmanager
def _sdk_config_env(path: str | None):
    """Set (or clear) AEROSPIKE_SDK_CONFIG_URL for the duration of a connect."""
    prev = os.environ.get("AEROSPIKE_SDK_CONFIG_URL")
    if path is None:
        os.environ.pop("AEROSPIKE_SDK_CONFIG_URL", None)
    else:
        os.environ["AEROSPIKE_SDK_CONFIG_URL"] = path
    try:
        yield
    finally:
        if prev is None:
            os.environ.pop("AEROSPIKE_SDK_CONFIG_URL", None)
        else:
            os.environ["AEROSPIKE_SDK_CONFIG_URL"] = prev


def _round_trip(cluster) -> dict:
    session = cluster.create_session(Behavior.DEFAULT)
    key = DataSet.of(general_namespace(), "sdkconf_it").id("k1")
    session.upsert(key).put({"n": 1}).execute()
    return session.query(key).execute().first_or_raise().record.bins


def _bump_mtime(path: str) -> None:
    stat = os.stat(path)
    os.utime(path, (stat.st_atime, stat.st_mtime + 2))


def test_config_reaches_client_and_policy(aerospike_host, tmp_path):
    """File settings land on the client holder and the built ClientPolicy."""
    host, port = _host_port(aerospike_host)
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", _IMPLICIT_FALSE_MAXCONNS)):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False
            assert client._policy.max_conns_per_node == 77
            assert _round_trip(cluster) == {"n": 1}


def test_file_wins_over_programmatic_per_field(aerospike_host, tmp_path):
    """The file wins only for fields it provides; others keep programmatic values."""
    host, port = _host_port(aerospike_host)
    programmatic = SystemSettings(
        max_connections_per_node=50,
        conn_pools_per_node=2,
        transactions=TransactionSettings(number_of_attempts=9),
    )
    with _sdk_config_env(_write(tmp_path, "sdk.yaml", _IMPLICIT_FALSE_MAXCONNS)):
        with (
            apply_general_auth(ClusterDefinition(host, port))
            .with_system_settings(programmatic)
            .connect()
        ) as cluster:
            client = cluster._sdk_client
            assert client._policy.max_conns_per_node == 77
            assert client._policy.conn_pools_per_node == 2
            settings = client._sdk_settings
            assert settings.transactions.implicit_batch_write_transactions is False
            assert settings.transactions.number_of_attempts == 9


def test_missing_file_fail_soft_defaults_apply(aerospike_host, tmp_path):
    """A missing config file never blocks a connect; hard defaults apply."""
    host, port = _host_port(aerospike_host)
    with _sdk_config_env(str(tmp_path / "nope.yaml")):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is True
            assert _round_trip(cluster) == {"n": 1}


def test_malformed_file_fail_soft_programmatic_wins(aerospike_host, tmp_path):
    """A malformed file is ignored; programmatic settings still apply."""
    host, port = _host_port(aerospike_host)
    programmatic = SystemSettings(
        transactions=TransactionSettings(implicit_batch_write_transactions=False),
    )
    with _sdk_config_env(_write(tmp_path, "bad.yaml", _MALFORMED)):
        with (
            apply_general_auth(ClusterDefinition(host, port))
            .with_system_settings(programmatic)
            .connect()
        ) as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False
            assert _round_trip(cluster) == {"n": 1}


def test_hot_reload_swaps_transactions(aerospike_host, tmp_path):
    """Rewriting the file swaps the live settings holder within the poll cadence."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", _IMPLICIT_TRUE)
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is True

            with open(path, "w") as fh:
                fh.write(_IMPLICIT_FALSE)
            _bump_mtime(path)

            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if not client._sdk_settings.transactions.implicit_batch_write_transactions:
                    break
                time.sleep(0.2)
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False


def test_hot_reload_broken_file_keeps_last_good(aerospike_host, tmp_path):
    """A file that stops parsing mid-run keeps the last-good settings."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", _IMPLICIT_FALSE)
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            client = cluster._sdk_client
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False

            with open(path, "w") as fh:
                fh.write(_MALFORMED)
            _bump_mtime(path)

            # Give the poller time to see the broken file; settings must hold.
            time.sleep(2.5)
            assert client._sdk_settings.transactions.implicit_batch_write_transactions is False


def test_server_reported_name_selects_its_block(aerospike_host, tmp_path):
    """The sync connect path selects on the discovered name too.

    `sync` builds its cluster through its own `_create`, so the adoption step
    is wired separately from the async one and needs its own proof.
    """
    host, port = _host_port(aerospike_host)
    with apply_general_auth(ClusterDefinition(host, port)).connect() as probe:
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
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is True   # DEFAULT says false


def test_connect_time_settings_in_a_discovered_block_are_reported(
    aerospike_host, tmp_path, caplog
):
    """Selection lands after connect, so connection settings are already spent."""
    host, port = _host_port(aerospike_host)
    with apply_general_auth(ClusterDefinition(host, port)).connect() as probe:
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
            with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
                settings = cluster._sdk_client._sdk_settings
    if reported:
        assert f"system.{profile}" in caplog.text
        assert "cannot take effect on a connected client" in caplog.text
        assert settings.transactions.implicit_batch_write_transactions is True
    else:
        assert "cannot take effect" not in caplog.text


def test_the_file_owns_the_switch_it_sets(aerospike_host, tmp_path):
    """While the file sets ``metrics.enabled``, the API refuses to flip it."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      enabled: false\n")
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            with pytest.raises(InvalidArgumentError) as info:
                cluster.enable_metrics()
            assert info.value.result_code == ResultCode.PARAMETER_ERROR
            assert cluster.metrics_enabled() is False

    path = _write(tmp_path, "on.yaml", "system:\n  DEFAULT:\n    metrics:\n      enabled: true\n")
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            assert cluster.metrics_enabled() is True
            with pytest.raises(AerospikeError):
                cluster.disable_metrics()
            assert cluster.metrics_enabled() is True


def test_a_file_silent_on_enabled_leaves_the_switch_to_code(aerospike_host, tmp_path):
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      labels:\n        owner: ops\n")
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
            cluster.enable_metrics()
            assert cluster.metrics_enabled() is True
            cluster.disable_metrics()
            assert cluster.metrics_enabled() is False


def test_file_metrics_keys_layer_over_the_code_policy(aerospike_host, tmp_path):
    """Applied when code enables, re-applied on reload, and dropped keys fall back to code."""
    host, port = _host_port(aerospike_host)
    path = _write(tmp_path, "sdk.yaml", "system:\n  DEFAULT:\n    metrics:\n      labels:\n        owner: ops\n")
    with _sdk_config_env(path):
        with apply_general_auth(ClusterDefinition(host, port)).connect() as cluster:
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
