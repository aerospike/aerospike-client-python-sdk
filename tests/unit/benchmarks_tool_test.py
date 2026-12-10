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

from __future__ import annotations

import argparse
import random
from types import SimpleNamespace

import pytest

from aerospike_sdk.exceptions import ResultCode
from benchmarks.config import (
    WorkloadKind,
    build_arg_parser,
    config_from_args,
    describe_batch,
    parse_latency_arg,
    parse_workload_arg,
)
from benchmarks.record_spec import first_integer_bin, parse_bin_spec
from benchmarks.stats import latency_column_labels, latency_threshold_ms
from benchmarks.workers import _batch_outcome, _batch_write_rows
from benchmarks._env import client_policy_from_config, cluster_def_from_config


def test_parse_bin_spec() -> None:
    fields = parse_bin_spec("I1,S4,B8")
    assert [f.name for f in fields] == ["b0", "b1", "b2"]
    assert fields[0].kind == "int"
    assert fields[1].kind == "str" and fields[1].size == 4
    assert fields[2].kind == "bytes" and fields[2].size == 8


def test_parse_bin_spec_invalid() -> None:
    with pytest.raises(ValueError):
        parse_bin_spec("")


def test_first_integer_bin() -> None:
    assert first_integer_bin(parse_bin_spec("I1")) == "b0"
    with pytest.raises(ValueError):
        first_integer_bin(parse_bin_spec("S8"))


def test_latency_thresholds_shift_1() -> None:
    assert latency_threshold_ms(1, 1) == 1.0
    assert latency_threshold_ms(2, 1) == 2.0
    assert latency_threshold_ms(3, 1) == 4.0
    labels = latency_column_labels(7, 1)
    assert labels[0] == "<=1ms"
    assert labels[1] == ">1ms"
    assert labels[2] == ">2ms"


def test_latency_labels_shift_3() -> None:
    labels = latency_column_labels(4, 3)
    assert len(labels) == 4
    assert labels[2] == ">8ms"
    assert labels[3] == ">64ms"


def test_parse_latency_arg() -> None:
    assert parse_latency_arg("7,1") == (7, 1, "columns")
    assert parse_latency_arg("ycsb") == (7, 1, "ycsb")
    assert parse_latency_arg("YCSB") == (7, 1, "ycsb")
    with pytest.raises(argparse.ArgumentTypeError):
        parse_latency_arg("1")


def test_parse_workload_variants() -> None:
    assert parse_workload_arg("I")[0] == WorkloadKind.INSERT
    k, r, ra, wa = parse_workload_arg("RU,80,60,30")
    assert k == WorkloadKind.READ_UPDATE and r == 80 and ra == 60 and wa == 30
    k2, r2, _, _ = parse_workload_arg("RR,25")
    assert k2 == WorkloadKind.READ_REPLACE and r2 == 25


def test_config_from_args_seed() -> None:
    p = build_arg_parser()
    ns = p.parse_args(["--seed", "0", "-d", "1"])
    cfg = config_from_args(ns)
    assert cfg.seed != 0


def _cfg_for(argv: list[str]):
    return config_from_args(build_arg_parser().parse_args([*argv, "-d", "1"]))


@pytest.mark.parametrize("argv,expected", [
    (["--no-services-alternate"], False),
    (["--services-alternate"], True),
    ([], True),  # neither form passed: the env var decides
])
def test_services_alternate_agrees_across_bench_client_paths(
    argv: list[str], expected: bool, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both bench client shapes must resolve services-alternate identically.

    The single-client modes build a ``ClientPolicy`` directly while the
    AsyncPool mode builds a ``ClusterDefinition``. If either ignored
    ``--no-services-alternate``, that mode would fail to connect to a cluster
    that publishes no alternate addresses while every other mode ran.
    """

    monkeypatch.setenv("AEROSPIKE_USE_SERVICES_ALTERNATE", "true")
    cfg = _cfg_for(argv)

    direct = client_policy_from_config(cfg)
    pooled = cluster_def_from_config(cfg)._get_policy(None)

    assert direct.use_services_alternate is expected
    assert pooled.use_services_alternate == direct.use_services_alternate


def test_conn_pools_per_node_reaches_the_pool_path() -> None:
    """``--conn-pools-per-node`` must land on the pool path too.

    If only the direct-client policy saw it, tuning it while benchmarking an
    AsyncPool would silently measure nothing.
    """

    cfg = _cfg_for(["--conn-pools-per-node", "8"])
    assert client_policy_from_config(cfg).conn_pools_per_node == 8
    assert cluster_def_from_config(cfg)._get_policy(None).conn_pools_per_node == 8


@pytest.mark.parametrize("argv", [
    ["-w", "RMU", "--batch-size", "64"],
    ["-w", "I", "--batch-size", "64"],
    ["--batch-writes"],
])
def test_batch_flags_rejected_outside_batch_read_workloads(argv: list[str]) -> None:
    with pytest.raises(SystemExit):
        _cfg_for(argv)


def test_describe_batch() -> None:
    assert describe_batch(_cfg_for(["-w", "RU,50"])) is None
    assert describe_batch(_cfg_for(["-w", "RR,50", "--batch-size", "64"])) == (
        "Batch: 64 keys per read; writes single-key; TPS counts one op per batch call."
    )
    line = describe_batch(_cfg_for([
        "--batch-size", "8", "--batch-writes", "--batch-count", "records",
    ]))
    assert line == "Batch: 8 keys per read; writes batched; TPS counts one op per record."


def _row(code: ResultCode) -> SimpleNamespace:
    return SimpleNamespace(is_ok=code == ResultCode.OK, result_code=code)


def test_batch_outcome_counts_calls_and_records() -> None:
    clean = [_row(ResultCode.OK), _row(ResultCode.KEY_NOT_FOUND_ERROR)]
    failed = [*clean, _row(ResultCode.TIMEOUT)]

    assert _batch_outcome(clean, per_record=False) == (1, 0)
    assert _batch_outcome(failed, per_record=False) == (0, 1)
    assert _batch_outcome(clean, per_record=True) == (2, 0)
    assert _batch_outcome(failed, per_record=True) == (2, 1)


class _RowsRecorder:
    def __init__(self, dataset: object) -> None:
        self.dataset = dataset
        self.names: tuple[str, ...] = ()
        self.rows: list[tuple] = []

    def bins(self, *names: str) -> "_RowsRecorder":
        self.names = names
        return self

    def row(self, kid: int, *values: object) -> "_RowsRecorder":
        self.rows.append((kid, *values))
        return self


@pytest.mark.parametrize("all_bins,width", [(True, 3), (False, 1)])
def test_batch_write_rows_gives_every_key_its_own_values(all_bins: bool, width: int) -> None:
    fields = parse_bin_spec("S16,S16,S16")
    rows = _batch_write_rows(_RowsRecorder, "ds", [5, 9], fields, all_bins, random.Random(1))

    assert rows.dataset == "ds"
    assert len(rows.names) == width
    assert [r[0] for r in rows.rows] == [5, 9]
    assert all(len(r) == width + 1 for r in rows.rows)
    assert rows.rows[0][1:] != rows.rows[1][1:]
