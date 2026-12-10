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

"""Integration tests for TLS connections through the SDK API."""

import os
import socket
import ssl

import pytest

from aerospike_sdk import (
    Behavior,
    ClusterDefinition,
    ConnectionError,
    DataSet,
    Host,
)
from aerospike_sdk.sync import ClusterDefinition as SyncClusterDefinition


def _tls_host_env():
    """TLS host from environment."""
    return os.environ.get("AEROSPIKE_TLS_HOST") or os.environ.get("AEROSPIKE_HOST_TLS")


def _parse_host_port(host_str: str, default_port: int = 4333) -> tuple[str, int]:
    parts = host_str.split(":")
    return parts[0], int(parts[1]) if len(parts) > 1 else default_port


# ---------------------------------------------------------------------------
# Shared env helpers
# ---------------------------------------------------------------------------

TLS_CA = os.environ.get("AEROSPIKE_TLS_CA_FILE")
TLS_NAME = os.environ.get("AEROSPIKE_TLS_NAME")
TLS_CERT = os.environ.get("AEROSPIKE_TLS_CLIENT_CERT_FILE")
TLS_KEY = os.environ.get("AEROSPIKE_TLS_CLIENT_KEY_FILE")
TLS_USER = os.environ.get("AEROSPIKE_USER", "admin")
TLS_PASS = os.environ.get("AEROSPIKE_PASSWORD", "admin")
# The versions the TLS server's ``protocols`` setting allows, comma-separated.
# Unset, the tests that depend on what the server refuses are skipped.
TLS_SERVER_PROTOCOLS = [
    name.strip()
    for name in os.environ.get("AEROSPIKE_TLS_SERVER_PROTOCOLS", "").split(",")
    if name.strip()
]
TLS_VERSIONS = ("TLSv1.2", "TLSv1.3")

USERS = DataSet.of("test", "tls_smoke")

def _tls_login_host_env():
    """A TLS node with security and a cleartext service port, for login-only TLS."""
    return os.environ.get("AEROSPIKE_HOST_TLS_LOGIN")


def _ca_exists():
    return TLS_CA is not None and os.path.isfile(TLS_CA)

def _client_cert_exists():
    return TLS_CERT is not None and os.path.isfile(TLS_CERT)

skip_no_tls = pytest.mark.skipif(
    not _tls_host_env() or not _ca_exists(),
    reason="TLS host not set or CA file missing — TLS server not available",
)

skip_no_pki = pytest.mark.skipif(
    not _tls_host_env() or not _ca_exists() or not _client_cert_exists(),
    reason="TLS host/CA/client-cert not set or files missing — PKI not available",
)


# ============================================================================
# ClusterDefinition — TLS via chainable builder
# ============================================================================


@skip_no_tls
class TestTlsClusterDefinition:
    """TLS connections through ClusterDefinition's chainable builder."""

    @pytest.fixture
    def host_port(self):
        return _parse_host_port(_tls_host_env())

    async def test_basic_tls_connection(self, host_port):
        """ClusterDefinition + with_tls_config() connects over TLS."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")

        hostname, port = host_port
        cd = (
            ClusterDefinition(hostname, port)
            .with_tls_config(tls_name=TLS_NAME, ca_file=TLS_CA)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )
        cluster = await cd.connect()
        try:
            assert cluster.is_connected
            session = cluster.create_session(Behavior.DEFAULT)
            assert session is not None
        finally:
            await cluster.close()

    async def test_tls_with_host_tls_name(self, host_port):
        """Host objects carry per-host tls_name."""
        if not TLS_CA or not TLS_NAME:
            pytest.skip("AEROSPIKE_TLS_CA_FILE or AEROSPIKE_TLS_NAME not set")

        hostname, port = host_port
        cd = (
            ClusterDefinition(hosts=[Host(hostname, port, tls_name=TLS_NAME)])
            .with_tls_config(ca_file=TLS_CA)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )
        cluster = await cd.connect()
        try:
            assert cluster.is_connected
        finally:
            await cluster.close()

    async def test_tls_read_write(self, host_port):
        """Basic put/get over TLS."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")

        hostname, port = host_port
        cd = (
            ClusterDefinition(hostname, port)
            .with_tls_config(tls_name=TLS_NAME, ca_file=TLS_CA)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )
        cluster = await cd.connect()
        try:
            session = cluster.create_session(Behavior.DEFAULT)
            key = USERS.id("tls_rw")
            await session.upsert(key).bin("v").set_to(42).execute()
            stream = await session.query(key).execute()
            result = await stream.first_or_raise()
            assert result.record.bins["v"] == 42
            await session.delete(key).execute()
        finally:
            await cluster.close()


# ============================================================================
# ClusterDefinition — PKI (client certificate)
# ============================================================================


@skip_no_pki
class TestPkiClusterDefinition:
    """PKI (mutual TLS) connections through ClusterDefinition."""

    @pytest.fixture
    def host_port(self):
        return _parse_host_port(_tls_host_env())

    async def test_pki_connection(self, host_port):
        """Connect with a client cert + key."""
        if not all([TLS_CA, TLS_CERT, TLS_KEY]):
            pytest.skip("TLS certificate files not configured")

        hostname, port = host_port
        cd = (
            ClusterDefinition(hostname, port)
            .with_tls_config(
                tls_name=TLS_NAME,
                ca_file=TLS_CA,
                client_cert_file=TLS_CERT,
                client_key_file=TLS_KEY,
            )
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )
        cluster = await cd.connect()
        try:
            assert cluster.is_connected
        finally:
            await cluster.close()


# ============================================================================
# Env-driven TLS config — conditional client auth, async + sync definitions
# ============================================================================


@skip_no_tls
class TestTlsEnvDrivenDefinition:
    """TLS with the full env-driven knob set.

    Unlike the fixed-shape classes above, client cert/key are applied only
    when both are set — mirroring how a deployment-driven config would
    toggle mutual TLS from the environment.
    """

    def _definition(self, cd):
        """Apply CA (always) and client cert/key (when both set) to ``cd``."""
        client_auth = (
            {"client_cert_file": TLS_CERT, "client_key_file": TLS_KEY}
            if TLS_CERT and TLS_KEY else {}
        )
        return (
            cd.with_tls_config(tls_name=TLS_NAME, ca_file=TLS_CA, **client_auth)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )

    async def test_async_sdk_cluster_tls(self):
        """Async definition with env-driven TLS config."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")

        hostname, port = _parse_host_port(_tls_host_env())
        cd = self._definition(ClusterDefinition(hostname, port))
        async with cd.connect() as cluster:
            assert cluster.is_connected
            session = cluster.create_session(Behavior.DEFAULT)
            key = USERS.id("fc_tls")
            await session.upsert(key).bin("v").set_to(1).execute()
            stream = await session.query(key).execute()
            result = await stream.first_or_raise()
            assert result.record.bins["v"] == 1
            await session.delete(key).execute()

    def test_sync_sdk_cluster_tls(self):
        """Sync definition with env-driven TLS config."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")

        hostname, port = _parse_host_port(_tls_host_env())
        cd = self._definition(SyncClusterDefinition(hostname, port))
        with cd.connect() as cluster:
            assert cluster.is_connected
            session = cluster.create_session(Behavior.DEFAULT)
            key = USERS.id("sfc_tls")
            session.upsert(key).bin("v").set_to(2).execute()
            stream = session.query(key).execute()
            result = stream.first_or_raise()
            assert result.record.bins["v"] == 2
            session.delete(key).execute()


@skip_no_tls
class TestTlsTransportOptions:
    """Protocol and cipher restrictions against a live server.

    The unit tests prove these options reach rustls, by way of an invalid name
    being rejected. They cannot prove a *valid* restriction still negotiates: a
    config that pins a version builds fine and only fails at the handshake.
    So these cover the direction the unit tests cannot: a supported
    restriction still completes a round trip over a real connection, and a
    version the server refuses fails the connect. Refusing an invalid name
    needs no server and lives with the unit tests.
    """

    @pytest.fixture
    def host_port(self):
        return _parse_host_port(_tls_host_env())

    def _definition(self, host_port, restrictions):
        hostname, port = host_port
        return (
            ClusterDefinition(hostname, port)
            .with_tls_config(tls_name=TLS_NAME, ca_file=TLS_CA, **restrictions)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )

    async def _round_trip(self, host_port, restrictions, key_name):
        cluster = await self._definition(host_port, restrictions).connect()
        try:
            session = cluster.create_session(Behavior.DEFAULT)
            key = USERS.id(key_name)
            await session.delete(key).execute()
            await session.upsert(key).put({"v": 1}).execute()
            stream = await session.query(key).execute()
            record = (await stream.first_or_raise()).record_or_raise()
            assert record.bins["v"] == 1
            await session.delete(key).execute()
        finally:
            await cluster.close()

    async def test_supported_protocol_still_connects(self, host_port):
        """Pinning a version the server speaks must not break the handshake."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")
        await self._round_trip(
            host_port, {"protocols": ["TLSv1.2"]}, "tls_proto",
        )

    async def test_supported_cipher_still_connects(self, host_port):
        """Same for a single suite, narrowed from the provider default."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")
        await self._round_trip(
            host_port,
            {"ciphers": ["TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"]},
            "tls_cipher",
        )

    async def test_protocol_and_cipher_together(self, host_port):
        """Both restrictions at once, since they build the config by
        different paths -- ciphers go through a rebuilt crypto provider."""
        if not TLS_CA:
            pytest.skip("AEROSPIKE_TLS_CA_FILE not set")
        await self._round_trip(
            host_port,
            {
                "protocols": ["TLSv1.2"],
                "ciphers": ["TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384"],
            },
            "tls_both",
        )

    async def test_a_version_the_server_refuses_fails_the_connect(self, host_port):
        """A restriction that was dropped on the way down would connect here."""
        refused = [v for v in TLS_VERSIONS if v not in TLS_SERVER_PROTOCOLS]
        if not TLS_SERVER_PROTOCOLS or not refused:
            pytest.skip(
                "AEROSPIKE_TLS_SERVER_PROTOCOLS is unset, or the server allows "
                "every version the client offers"
            )
        with pytest.raises(ConnectionError, match=r"(?i)protocol ?version|incompatible"):
            cluster = await self._definition(
                host_port, {"protocols": refused},
            ).connect()
            await cluster.close()

    async def test_both_versions_connect_to_whichever_the_server_allows(self, host_port):
        """Naming both leaves the choice to the server, as the default does."""
        await self._round_trip(
            host_port, {"protocols": list(TLS_VERSIONS)}, "tls_either",
        )


@skip_no_tls
class TestTlsServerCertificateChecks:
    """Trust-all and revoked serials against the live server's certificate."""

    @pytest.fixture
    def host_port(self):
        return _parse_host_port(_tls_host_env())

    @staticmethod
    def _server_serial(host_port) -> int:
        """The serial number of the certificate the TLS node presents."""
        context = ssl.create_default_context(cafile=TLS_CA)
        context.check_hostname = False
        # Test CAs often lack the critical flags strict mode insists on.
        context.verify_flags &= ~ssl.VERIFY_X509_STRICT
        with socket.create_connection(host_port, timeout=5) as raw:
            with context.wrap_socket(raw) as tls:
                return int(tls.getpeercert()["serialNumber"], 16)

    def _definition(self, host_port, **tls):
        hostname, port = host_port
        return (
            ClusterDefinition(hostname, port)
            .with_tls_config(tls_name=TLS_NAME, **tls)
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )

    async def test_trust_all_connects_without_a_ca_file(self, host_port):
        cluster = await self._definition(host_port, trust_all_certificates=True).connect()
        try:
            assert cluster.is_connected
        finally:
            await cluster.close()

    async def test_an_unlisted_serial_still_connects(self, host_port):
        serial = self._server_serial(host_port)
        cluster = await self._definition(
            host_port, ca_file=TLS_CA, revoked_serials=[serial + 1],
        ).connect()
        try:
            assert cluster.is_connected
        finally:
            await cluster.close()

    async def test_a_revoked_serial_refuses_the_server(self, host_port):
        """Refused under trust-all too: revocation is not part of the trust check."""
        serial = self._server_serial(host_port)
        for tls in ({"ca_file": TLS_CA}, {"trust_all_certificates": True}):
            with pytest.raises(ConnectionError):
                cluster = await self._definition(
                    host_port, revoked_serials=[serial], **tls,
                ).connect()
                await cluster.close()


@pytest.mark.skipif(
    not _tls_login_host_env() or not _ca_exists(),
    reason="AEROSPIKE_HOST_TLS_LOGIN and AEROSPIKE_TLS_CA_FILE required",
)
class TestTlsForLoginOnly:
    """TLS for the login exchange only: the data connections are cleartext.

    The falsifier is the port the client ends up on. The node advertises a
    TLS service port and a cleartext one; after a login-only connect the
    single node is reached on the cleartext port, and without the flag it
    stays on the TLS port.
    """

    @pytest.fixture
    def host_port(self):
        """Skip when nothing listens on the configured node.

        Only the TCP connect is probed: a node that is up but fails the TLS
        handshake or login must still fail the test, not skip it.
        """
        hostname, port = _parse_host_port(_tls_login_host_env())
        try:
            socket.create_connection((hostname, port), timeout=1).close()
        except OSError as e:
            pytest.skip(f"login-only TLS node {hostname}:{port} not reachable: {e}")
        return hostname, port

    def _definition(self, cls, hostname, port, for_login_only):
        return (
            cls(hostname, port)
            .with_tls_config(
                tls_name=TLS_NAME, ca_file=TLS_CA, for_login_only=for_login_only,
            )
            .with_native_credentials(TLS_USER, TLS_PASS)
            .using_services_alternate()
        )

    async def test_async_data_connections_move_to_the_cleartext_port(self, host_port):
        hostname, tls_port = host_port
        cluster = await self._definition(ClusterDefinition, hostname, tls_port, True).connect()
        try:
            nodes = cluster.nodes()
            assert len(nodes) == 1
            assert nodes[0].host[1] != tls_port, f"node still on the TLS port {tls_port}"
            key = DataSet.of("test", "tls_login").id("k")
            session = cluster.create_session()
            await session.upsert(key).put({"n": 1}).execute()
            stream = await session.query(key).execute()
            result = await stream.first()
            assert result.record_or_raise().bins["n"] == 1
        finally:
            await cluster.close()

    async def test_async_without_the_flag_the_node_stays_on_the_tls_port(self, host_port):
        hostname, tls_port = host_port
        cluster = await self._definition(ClusterDefinition, hostname, tls_port, False).connect()
        try:
            nodes = cluster.nodes()
            assert nodes[0].host[1] == tls_port
        finally:
            await cluster.close()

    def test_sync_data_connections_move_to_the_cleartext_port(self, host_port):
        hostname, tls_port = host_port
        with self._definition(SyncClusterDefinition, hostname, tls_port, True).connect() as cluster:
            nodes = cluster.nodes()
            assert len(nodes) == 1
            assert nodes[0].host[1] != tls_port, f"node still on the TLS port {tls_port}"
            key = DataSet.of("test", "tls_login").id("k_sync")
            session = cluster.create_session()
            session.upsert(key).put({"n": 2}).execute()
            result = session.query(key).execute().first()
            assert result.record_or_raise().bins["n"] == 2

    def test_sync_without_the_flag_the_node_stays_on_the_tls_port(self, host_port):
        hostname, tls_port = host_port
        with self._definition(SyncClusterDefinition, hostname, tls_port, False).connect() as cluster:
            nodes = cluster.nodes()
            assert nodes[0].host[1] == tls_port
