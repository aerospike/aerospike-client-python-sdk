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

"""Tests for the SDK exception hierarchy, factory, and dependency converter."""

import aerospike_native
import aerospike_sdk
import pytest
from aerospike_native import Operation, SubCode
from aerospike_native.exceptions import _RC_TO_CLS
from aerospike_sdk.operations_shared import _SingleKeyWriteSegmentBase
from aerospike_sdk.exceptions import (
    AddressTranslationError,
    AerospikeError,
    AlternateAddressMissingError,
    AuthenticationError,
    AuthorizationError,
    BackoffError,
    BinError,
    BinExistsError,
    BinNotFoundError,
    BinOpInvalidError,
    BinTypeError,
    CapacityError,
    CommitError,
    ConnectionError,
    _convert_pnc_exception,
    ElementError,
    ElementExistsError,
    ElementNotFoundError,
    FilteredOutError,
    GenerationError,
    IndexAlreadyExistsError,
    IndexNotFoundError,
    InvalidArgumentError,
    InvalidNamespaceError,
    InvalidNodeError,
    BatchError,
    KeyBusyError,
    QueryError,
    QueryTerminatedError,
    QuotaError,
    RecordExistsError,
    RecordNotFoundError,
    RecordTooBigError,
    _result_code_to_exception,
    ResultCode,
    SecondaryIndexError,
    SecurityError,
    SeedDiscoveryError,
    SerializationError,
    TimeoutError,
    TransactionError,
    UdfError,
    _RC_TO_TYPE,
)
# The dependency-converter tests construct real PNC exceptions. PSDK's own
# AerospikeError/ConnectionError/TimeoutError shadow the PNC names, so pull
# the PNC types via the Pnc* aliases the exceptions module already binds.
from aerospike_sdk.exceptions import (
    PncAerospikeError,
    PncConnectionError,
    PncInvalidNodeError,
    PncServerError,
    PncTimeoutError,
    PncUDFBadResponse,
    PncValueError,
)


class TestReExportedConstructorErrors:
    """A type the SDK re-exports from its dependency validates in its own
    constructor, where no SDK call wraps the error. Its rejections must be the
    built-in ``ValueError`` so callers never meet the dependency's own types."""

    @pytest.mark.parametrize(
        "build",
        [
            lambda: aerospike_sdk.Vector([]),
            lambda: aerospike_sdk.Vector([1.0, float("nan")]),
            lambda: aerospike_sdk.Vector([0.0] * 65537),
            lambda: aerospike_sdk.Vector.from_wire_bytes(b"\x01\x03"),
        ],
        ids=["empty", "nan", "oversized", "malformed-bytes"],
    )
    def test_vector_rejection_is_a_builtin_value_error(self, build):
        with pytest.raises(ValueError) as exc_info:
            build()
        assert not isinstance(exc_info.value, PncAerospikeError)


class TestExceptionHierarchy:
    """Verify the inheritance tree matches the design."""

    def test_base_is_exception(self):
        assert issubclass(AerospikeError, Exception)

    def test_direct_subclasses(self):
        direct = [
            TimeoutError,
            ConnectionError,
            InvalidNodeError,
            InvalidNamespaceError,
            SecurityError,
            GenerationError,
            QuotaError,
            SerializationError,
            QueryTerminatedError,
            BackoffError,
            # Record-level errors are flat (not grouped under a record base).
            RecordNotFoundError,
            RecordExistsError,
            RecordTooBigError,
            FilteredOutError,
            # Family base classes.
            BinError,
            ElementError,
            CapacityError,
            SecondaryIndexError,
            TransactionError,
        ]
        for cls in direct:
            assert issubclass(cls, AerospikeError), f"{cls.__name__} should be a subclass of AerospikeError"

    def test_security_subtree(self):
        assert issubclass(AuthenticationError, SecurityError)
        assert issubclass(AuthorizationError, SecurityError)
        assert issubclass(AuthenticationError, AerospikeError)
        assert issubclass(AuthorizationError, AerospikeError)

    def test_bin_subtree(self):
        for cls in (BinExistsError, BinNotFoundError, BinTypeError, BinOpInvalidError):
            assert issubclass(cls, BinError)
            assert issubclass(cls, AerospikeError)

    def test_element_subtree(self):
        for cls in (ElementNotFoundError, ElementExistsError):
            assert issubclass(cls, ElementError)
            assert issubclass(cls, AerospikeError)

    def test_capacity_subtree(self):
        assert issubclass(KeyBusyError, CapacityError)
        assert issubclass(KeyBusyError, AerospikeError)

    def test_index_subtree(self):
        for cls in (IndexNotFoundError, IndexAlreadyExistsError):
            assert issubclass(cls, SecondaryIndexError)
            assert issubclass(cls, AerospikeError)

    def test_commit_is_transaction(self):
        """CommitError specializes TransactionError so both catch it."""
        assert issubclass(CommitError, TransactionError)
        assert issubclass(CommitError, AerospikeError)

    def test_secondary_index_does_not_shadow_builtin(self):
        """The index error is deliberately not named IndexError (a builtin)."""
        assert SecondaryIndexError is not IndexError
        assert not issubclass(SecondaryIndexError, IndexError)

    def test_invalid_argument_is_also_a_builtin_value_error(self):
        """A refused argument is caught by either family's handler."""
        assert issubclass(InvalidArgumentError, AerospikeError)
        assert issubclass(InvalidArgumentError, ValueError)

    def test_not_cross_linked(self):
        """Typed siblings should not be subclasses of each other."""
        assert not issubclass(GenerationError, SecurityError)
        assert not issubclass(TimeoutError, ConnectionError)
        assert not issubclass(QuotaError, SecurityError)
        assert not issubclass(RecordExistsError, RecordNotFoundError)
        assert not issubclass(BinExistsError, BinNotFoundError)
        assert not issubclass(ElementExistsError, ElementNotFoundError)


class TestAerospikeErrorFields:
    """Verify base exception carries the expected attributes."""

    def test_defaults(self):
        err = AerospikeError("boom")
        assert str(err) == "boom"
        assert err.result_code is None
        assert err.in_doubt is False

    def test_result_code(self):
        err = AerospikeError("fail", result_code=ResultCode.GENERATION_ERROR)
        assert err.result_code == ResultCode.GENERATION_ERROR

    def test_in_doubt(self):
        err = AerospikeError("maybe", in_doubt=True)
        assert err.in_doubt is True

    def test_fields_inherited(self):
        err = GenerationError("gen", result_code=ResultCode.GENERATION_ERROR, in_doubt=True)
        assert err.result_code == ResultCode.GENERATION_ERROR
        assert err.in_doubt is True


class TestCommitErrorFields:
    """CommitError carries extra MRT-related attributes."""

    def test_defaults(self):
        err = CommitError("txn failed")
        assert err.commit_error_type is None
        assert err.verify_records is None
        assert err.roll_records is None

    def test_extra_fields(self):
        err = CommitError(
            "txn failed",
            commit_error_type="VERIFY_FAIL",
            verify_records=["r1"],
            roll_records=["r2"],
            in_doubt=True,
        )
        assert err.commit_error_type == "VERIFY_FAIL"
        assert err.verify_records == ["r1"]
        assert err.roll_records == ["r2"]
        assert err.in_doubt is True


class TestResultCodeToException:
    """Verify the factory maps result codes to the correct exception type."""

    def test_generation_error(self):
        exc = _result_code_to_exception(ResultCode.GENERATION_ERROR, "gen mismatch")
        assert type(exc) is GenerationError
        assert exc.result_code == ResultCode.GENERATION_ERROR
        assert str(exc) == "gen mismatch"

    @pytest.mark.parametrize("code", [ResultCode.NOT_AUTHENTICATED, ResultCode.INVALID_USER])
    def test_authentication_error(self, code):
        exc = _result_code_to_exception(code, "auth fail")
        assert type(exc) is AuthenticationError

    @pytest.mark.parametrize("code", [
        ResultCode.ILLEGAL_STATE,
        ResultCode.USER_ALREADY_EXISTS,
        ResultCode.FORBIDDEN_PASSWORD,
        ResultCode.SECURITY_NOT_SUPPORTED,
        ResultCode.SECURITY_NOT_ENABLED,
        ResultCode.SECURITY_SCHEME_NOT_SUPPORTED,
    ])
    def test_security_error(self, code):
        exc = _result_code_to_exception(code, "sec fail")
        assert type(exc) is SecurityError

    @pytest.mark.parametrize("code", [ResultCode.TIMEOUT, ResultCode.QUERY_TIMEOUT])
    def test_timeout_error(self, code):
        exc = _result_code_to_exception(code, "timed out")
        assert type(exc) is TimeoutError

    def test_invalid_namespace_error(self):
        exc = _result_code_to_exception(ResultCode.INVALID_NAMESPACE, "bad ns")
        assert type(exc) is InvalidNamespaceError

    def test_query_terminated_error(self):
        exc = _result_code_to_exception(ResultCode.QUERY_ABORTED, "aborted")
        assert type(exc) is QueryTerminatedError

    @pytest.mark.parametrize("code,expected", [
        (ResultCode.KEY_NOT_FOUND_ERROR, RecordNotFoundError),
        (ResultCode.KEY_EXISTS_ERROR, RecordExistsError),
        (ResultCode.RECORD_TOO_BIG, RecordTooBigError),
        (ResultCode.FILTERED_OUT, FilteredOutError),
        (ResultCode.BIN_NAME_TOO_LONG, BinError),
        (ResultCode.BIN_EXISTS_ERROR, BinExistsError),
        (ResultCode.BIN_NOT_FOUND, BinNotFoundError),
        (ResultCode.BIN_TYPE_ERROR, BinTypeError),
        (ResultCode.OP_NOT_APPLICABLE, BinOpInvalidError),
        (ResultCode.ELEMENT_NOT_FOUND, ElementNotFoundError),
        (ResultCode.ELEMENT_EXISTS, ElementExistsError),
        (ResultCode.SERVER_MEM_ERROR, CapacityError),
        (ResultCode.DEVICE_OVERLOAD, CapacityError),
        (ResultCode.QUERY_QUEUE_FULL, CapacityError),
        (ResultCode.KEY_BUSY, KeyBusyError),
        (ResultCode.XDR_KEY_BUSY, KeyBusyError),
        (ResultCode.INDEX_NOT_FOUND, IndexNotFoundError),
        (ResultCode.INDEX_FOUND, IndexAlreadyExistsError),
        (ResultCode.INDEX_OOM, SecondaryIndexError),
        (ResultCode.MRT_EXPIRED, TransactionError),
        (ResultCode.MRT_BLOCKED, TransactionError),
    ])
    def test_targeted_subclass_mapping(self, code, expected):
        exc = _result_code_to_exception(code, "boom")
        assert type(exc) is expected
        assert exc.result_code == code

    def test_unmapped_code_falls_through(self):
        exc = _result_code_to_exception(ResultCode.PARAMETER_ERROR, "bad param")
        assert type(exc) is AerospikeError
        assert exc.result_code == ResultCode.PARAMETER_ERROR

    def test_client_refused_argument_is_typed(self):
        exc = _result_code_to_exception(
            ResultCode.PARAMETER_ERROR, "top_k must be in [1, 1000]; got 0",
            from_server=False,
        )
        assert type(exc) is InvalidArgumentError
        assert exc.result_code == ResultCode.PARAMETER_ERROR
        # Nothing was sent, so there is no server explanation to point at.
        assert exc.hint is None

    def test_other_client_codes_keep_their_types(self):
        exc = _result_code_to_exception(
            ResultCode.TXN_FAILED, "abort refused", from_server=False,
        )
        assert type(exc) is TransactionError

    def test_in_doubt_propagated(self):
        exc = _result_code_to_exception(ResultCode.GENERATION_ERROR, "gen", in_doubt=True)
        assert exc.in_doubt is True


class TestConvertPncException:
    """Verify PNC-to-PSDK exception conversion."""

    def test_server_error_mapped(self):
        pnc = PncServerError("gen mismatch", ResultCode.GENERATION_ERROR)
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is GenerationError
        assert pfc.result_code == ResultCode.GENERATION_ERROR
        assert pfc.in_doubt is False

    def test_server_error_in_doubt_propagated(self):
        pnc = PncServerError("write failed", ResultCode.SERVER_ERROR, True)
        pfc = _convert_pnc_exception(pnc)
        assert pfc.in_doubt is True

    def test_pnc_timeout(self):
        pnc = PncTimeoutError("timed out")
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TimeoutError
        assert pfc.in_doubt is False

    def test_pnc_timeout_in_doubt_propagated(self):
        pnc = PncTimeoutError("timed out")
        pnc.in_doubt = True
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TimeoutError
        assert pfc.in_doubt is True

    def test_pnc_connection(self):
        pnc = PncConnectionError("conn refused")
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is ConnectionError
        assert pfc.in_doubt is False

    def test_pnc_connection_in_doubt_propagated(self):
        pnc = PncConnectionError("conn reset mid-write")
        pnc.in_doubt = True
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is ConnectionError
        assert pfc.in_doubt is True

    def test_pnc_invalid_node(self):
        pnc = PncInvalidNodeError("node gone")
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is InvalidNodeError

    def test_pnc_udf_bad_response(self):
        pnc = PncUDFBadResponse("1000:Invalid value")
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is UdfError
        assert pfc.result_code == ResultCode.UDF_BAD_RESPONSE

    def test_pnc_generic_aerospike_error(self):
        pnc = PncAerospikeError("something broke")
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is AerospikeError
        assert pfc.in_doubt is False
        # A codeless client failure still gives callers a code to branch on.
        assert pfc.result_code == ResultCode.CLIENT_ERROR

    def test_pnc_generic_in_doubt_propagated(self):
        pnc = PncAerospikeError("batch failed over an in-doubt write")
        pnc.in_doubt = True
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is AerospikeError
        assert pfc.in_doubt is True

    def test_client_failure_keeps_its_client_code(self):
        pnc = PncConnectionError("no node reachable")
        pnc.result_code = ResultCode.SERVER_NOT_AVAILABLE
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is ConnectionError
        assert pfc.result_code == ResultCode.SERVER_NOT_AVAILABLE
        assert pfc.result_code == -8

    def test_retry_exhaustion_is_told_apart_from_a_slow_server(self):
        pnc = PncTimeoutError("gave up after 3 attempts")
        pnc.result_code = ResultCode.MAX_RETRIES_EXCEEDED
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TimeoutError
        assert pfc.client is True
        assert pfc.result_code == ResultCode.MAX_RETRIES_EXCEEDED

    def test_refused_abort_is_a_transaction_error(self):
        pnc = PncAerospikeError("Error -17: Transaction failed")
        pnc.result_code = ResultCode.TXN_FAILED
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TransactionError
        assert pfc.result_code == ResultCode.TXN_FAILED
        assert pfc.base_message == "Transaction failed"

    def test_client_cut_stream_is_a_terminated_query(self):
        pnc = PncAerospikeError("Error -4: Scan was terminated")
        pnc.result_code = ResultCode.SCAN_TERMINATED
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is QueryTerminatedError
        assert pfc.result_code == ResultCode.SCAN_TERMINATED

    def test_pnc_refused_argument_is_typed(self):
        pnc = PncValueError("Invalid argument: order_by supports at most two keys")
        pnc.result_code = ResultCode.PARAMETER_ERROR
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is InvalidArgumentError
        assert pfc.result_code == ResultCode.PARAMETER_ERROR
        assert "at most two keys" in str(pfc)
        assert pfc.hint is None

    def test_pnc_refused_argument_without_a_code_stays_generic(self):
        pfc = _convert_pnc_exception(PncValueError("unknown replica policy"))
        assert type(pfc) is AerospikeError
        assert pfc.result_code == ResultCode.CLIENT_ERROR

    def test_unknown_exception_wrapped(self):
        pfc = _convert_pnc_exception(RuntimeError("wat"))
        assert type(pfc) is AerospikeError
        assert "wat" in str(pfc)

    def test_cause_chaining(self):
        """Callers should use ``raise ... from`` for proper chaining."""
        pnc = PncServerError("gen fail", ResultCode.GENERATION_ERROR)
        pfc = _convert_pnc_exception(pnc)
        try:
            raise pfc from pnc
        except GenerationError as caught:
            assert caught.__cause__ is pnc


class TestRetryContextPropagation:
    """Retry/diagnostic context flows from PNC exceptions onto the base."""

    def test_defaults_when_pnc_lacks_fields(self):
        pfc = _convert_pnc_exception(PncTimeoutError("timed out"))
        assert pfc.node is None
        assert pfc.iteration is None
        assert pfc.base_message is None
        assert pfc.sub_exceptions == ()

    def test_client_side_fields_propagated(self):
        pnc = PncTimeoutError("Error 9: retried out")
        pnc.node = "BB9020011AC4202"
        pnc.iteration = 3
        pnc.base_message = "Client Timeout: Timeout after 3 tries"
        pnc.sub_exceptions = [PncTimeoutError("attempt 1"), PncTimeoutError("attempt 2")]

        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TimeoutError
        assert pfc.node == "BB9020011AC4202"
        assert pfc.iteration == 3
        assert pfc.base_message == "Client Timeout: Timeout after 3 tries"
        assert len(pfc.sub_exceptions) == 2
        # Prior attempts are converted into this hierarchy too.
        assert all(isinstance(s, TimeoutError) for s in pfc.sub_exceptions)
        assert all(isinstance(s, AerospikeError) for s in pfc.sub_exceptions)

    def test_server_error_fields_propagated(self):
        pnc = PncServerError(
            "fail", ResultCode.GENERATION_ERROR, True, 2, "conflict", None,
            "BB9020011AC4202", 4, "Generation error", None,
        )
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is GenerationError
        assert pfc.node == "BB9020011AC4202"
        assert pfc.iteration == 4
        assert pfc.base_message == "Generation error"
        assert pfc.sub_exceptions == ()
        assert pfc.sub_code == 2
        assert pfc.server_message == "conflict"

    def test_server_error_sub_exceptions_converted(self):
        pnc = PncServerError(
            "fail", ResultCode.TIMEOUT, False, None, None, None,
            None, 2, None, [PncTimeoutError("attempt 1")],
        )
        pfc = _convert_pnc_exception(pnc)
        assert len(pfc.sub_exceptions) == 1
        assert isinstance(pfc.sub_exceptions[0], TimeoutError)


class TestTimeoutProvenance:
    """The client/server discriminator on TimeoutError."""

    def test_default_is_server(self):
        assert TimeoutError("t").client is False

    def test_pnc_client_timeout_sets_client_true(self):
        pfc = _convert_pnc_exception(PncTimeoutError("deadline"))
        assert type(pfc) is TimeoutError
        assert pfc.client is True

    def test_server_timeout_code_keeps_client_false(self):
        pnc = PncServerError("timeout", ResultCode.TIMEOUT, True)
        pfc = _convert_pnc_exception(pnc)
        assert type(pfc) is TimeoutError
        assert pfc.client is False

    def test_query_timeout_is_server_side(self):
        pfc = _result_code_to_exception(ResultCode.QUERY_TIMEOUT, "qt")
        assert type(pfc) is TimeoutError
        assert pfc.client is False


class TestSubsystemTypedMappings:
    """Result-code coverage added with the subsystem classes."""

    def test_udf_query_batch_quota(self):
        expected = {
            ResultCode.UDF_BAD_RESPONSE: UdfError,
            ResultCode.QUERY_GENERIC: QueryError,
            ResultCode.SCAN_ABORT: QueryError,
            ResultCode.QUERY_NETIO_ERR: QueryError,
            ResultCode.QUERY_DUPLICATE: QueryError,
            ResultCode.QUERY_ABORTED: QueryTerminatedError,
            ResultCode.BATCH_DISABLED: BatchError,
            ResultCode.BATCH_QUEUES_FULL: CapacityError,
            ResultCode.BATCH_MAX_REQUESTS_EXCEEDED: CapacityError,
            ResultCode.QUOTA_EXCEEDED: QuotaError,
            ResultCode.QUOTAS_NOT_ENABLED: QuotaError,
            ResultCode.INVALID_QUOTA: QuotaError,
        }
        for code, cls in expected.items():
            assert type(_result_code_to_exception(code)) is cls, code

    def test_security_family_split(self):
        authn = [
            ResultCode.INVALID_PASSWORD, ResultCode.INVALID_CREDENTIAL,
            ResultCode.EXPIRED_PASSWORD, ResultCode.NOT_AUTHENTICATED,
            ResultCode.INVALID_USER,
        ]
        authz = [ResultCode.ROLE_VIOLATION, ResultCode.NOT_ALLOWLISTED]
        flat = [
            ResultCode.EXPIRED_SESSION, ResultCode.INVALID_ROLE,
            ResultCode.ROLE_ALREADY_EXISTS, ResultCode.INVALID_PRIVILEGE,
            ResultCode.INVALID_ALLOWLIST,
        ]
        for code in authn:
            assert type(_result_code_to_exception(code)) is AuthenticationError, code
        for code in authz:
            assert type(_result_code_to_exception(code)) is AuthorizationError, code
        for code in flat:
            assert type(_result_code_to_exception(code)) is SecurityError, code
        # All of them are catchable as SecurityError.
        for code in authn + authz + flat:
            assert isinstance(_result_code_to_exception(code), SecurityError)

    def test_query_terminated_is_a_query_error(self):
        assert issubclass(QueryTerminatedError, QueryError)

    def test_discovery_and_translation_are_connection_errors(self):
        expected = {
            ResultCode.ALTERNATE_ADDRESS_MISSING: AlternateAddressMissingError,
            ResultCode.SEED_DISCOVERY_FAILED: SeedDiscoveryError,
            ResultCode.TRANSLATION_MISS: AddressTranslationError,
            ResultCode.TRANSLATION_COLLISION: AddressTranslationError,
        }
        for code, cls in expected.items():
            exc = _result_code_to_exception(code)
            assert type(exc) is cls, code
            assert isinstance(exc, ConnectionError), code


class TestTypedCoverageMatchesDependency:
    """Every result code the dependency types must be typed here too.

    Guards the two maps against drifting: a code PNC gives a dedicated
    subclass should never fall through to the bare base in this SDK.
    """

    def test_pnc_typed_codes_are_typed_here(self):
        untyped = [code for code in _RC_TO_CLS if code not in _RC_TO_TYPE]
        # PARAMETER_ERROR is deliberate: PNC types it (InvalidRequest) while
        # this SDK keeps it on the base pending a dedicated class decision.
        allowed = {ResultCode.PARAMETER_ERROR}
        assert set(untyped) <= allowed, f"codes typed by PNC but not here: {untyped}"


class TestSubCodeCatalogReExport:
    """The SubCode catalog is a re-export, never a hand-kept copy."""

    def test_identity(self):
        assert aerospike_sdk.SubCode is aerospike_native.SubCode

    def test_spec_named_families_present(self):
        for name in (
            "NONE", "OPNOT_CDT_INDEX_OUT_OF_BOUNDS", "PARAM_TTL_INVALID",
            "FORBID_TRUNCATED", "UNSUPP_FEAT_GENERIC",
        ):
            assert hasattr(aerospike_sdk.SubCode, name), name

class TestResultCodeGuidance:
    """Local guidance appended to codes whose cause is a known misconfiguration."""

    def test_bin_name_too_long_explains_the_limit(self):
        # The server names no bin, so the hint has to say what to look for.
        exc = _result_code_to_exception(ResultCode.BIN_NAME_TOO_LONG, "Code: BinNameTooLong")
        assert "15 bytes" in exc.hint
        assert "Code: BinNameTooLong" in str(exc)
        assert "15 bytes" in str(exc)

    def test_fail_forbidden_does_not_rank_causes(self):
        # The code covers several conditions; naming one would misdirect
        # whenever it is not that one.
        exc = _result_code_to_exception(ResultCode.FAIL_FORBIDDEN, "boom")
        assert "subcode" in exc.hint
        assert "clock skew" in exc.hint and "stop-writes" in exc.hint

    def test_bin_name_too_long_names_both_meanings(self):
        # Code 21 is also returned for too many bins, not just a long name.
        exc = _result_code_to_exception(ResultCode.BIN_NAME_TOO_LONG, "boom")
        assert "too many bins" in exc.hint

    def test_unsupported_feature_points_at_namespace_mode(self):
        exc = _result_code_to_exception(ResultCode.UNSUPPORTED_FEATURE, "boom")
        assert "strong-consistency" in exc.hint

    def test_bare_parameter_error_names_the_verbosity_setting(self):
        # The server validated the argument and has the reason; a bare code
        # means the request never asked for it, so the hint says how to.
        exc = _result_code_to_exception(ResultCode.PARAMETER_ERROR, "Code: ParameterError")
        assert "error_detail_verbosity" in exc.hint
        assert "MESSAGE" in exc.hint
        assert str(exc).startswith("Code: ParameterError\n")
        assert "error_detail_verbosity" in str(exc)

    def test_parameter_error_with_server_detail_carries_no_hint(self):
        # The server's own sentence is the explanation; pointing at the
        # setting that is already on would be noise.
        exc = _result_code_to_exception(
            ResultCode.PARAMETER_ERROR, "boom", sub_code=6,
            server_message="string_insert: CREATE_ONLY and UPDATE_ONLY flags are mutually exclusive",
        )
        assert exc.hint is None
        assert str(exc) == "boom"

    def test_parameter_error_with_detail_requested_but_empty_carries_no_hint(self):
        # SUBCODE verbosity returns sub_code 0 / '' when the server has nothing
        # to add; the setting is on, so there is nothing to suggest.
        exc = _result_code_to_exception(
            ResultCode.PARAMETER_ERROR, "boom", sub_code=0, server_message="",
        )
        assert exc.hint is None

    def test_parameter_error_explicit_hint_wins(self):
        exc = _result_code_to_exception(
            ResultCode.PARAMETER_ERROR, "boom", hint="bin 'x' is the problem",
        )
        assert exc.hint == "bin 'x' is the problem"
        assert "error_detail_verbosity" not in str(exc)

    def test_bare_parameter_error_hint_survives_the_pnc_boundary(self):
        pnc = PncServerError(
            "Code: ParameterError, In Doubt: false, Node: 10.0.0.4:3000",
            ResultCode.PARAMETER_ERROR, False, None, None, None,
            "BB9020011AC4202", 1, None, None,
        )
        exc = _convert_pnc_exception(pnc)
        assert exc.result_code == ResultCode.PARAMETER_ERROR
        assert "error_detail_verbosity" in exc.hint

    def test_client_side_parameter_error_carries_no_server_hint(self):
        # The client refused the argument itself; no server holds a reason,
        # so pointing at the server's verbosity setting would misdirect.
        pnc = PncValueError("Error 4: Invalid argument: vector must have at least 1 dimension")
        pnc.result_code = ResultCode.PARAMETER_ERROR
        exc = _convert_pnc_exception(pnc)
        assert type(exc) is InvalidArgumentError
        assert exc.result_code == ResultCode.PARAMETER_ERROR
        assert exc.hint is None
        assert str(exc) == "Error 4: Invalid argument: vector must have at least 1 dimension"

    def test_client_side_failure_keeps_an_explicit_hint(self):
        pnc = PncValueError("Error 4: Invalid argument: bad k")
        pnc.result_code = ResultCode.PARAMETER_ERROR
        exc = _convert_pnc_exception(pnc, hint="top_k(k) takes 1 to 1000")
        assert exc.hint == "top_k(k) takes 1 to 1000"

    def test_codes_without_guidance_carry_no_hint(self):
        # Guidance that restates the code name is noise; most codes get none.
        exc = _result_code_to_exception(ResultCode.KEY_NOT_FOUND_ERROR, "missing")
        assert exc.hint is None
        assert str(exc) == "missing"

    def test_explicit_hint_overrides_the_generic_text(self):
        exc = _result_code_to_exception(
            ResultCode.FAIL_FORBIDDEN, "boom", hint="bin 'x' is the problem"
        )
        assert exc.hint == "bin 'x' is the problem"
        assert "nsup-period" not in str(exc)

    def test_description_leads_when_there_is_no_message(self):
        # A bare code, as a batch or query row delivers it, renders as the
        # code's descriptive string with the guidance beneath it.
        exc = _result_code_to_exception(ResultCode.BIN_NAME_TOO_LONG, "")
        assert str(exc) == f"{ResultCode.BIN_NAME_TOO_LONG.description}\n{exc.hint}"
        assert exc.base_message == ResultCode.BIN_NAME_TOO_LONG.description

    def test_bare_code_message_is_the_description(self):
        exc = _result_code_to_exception(ResultCode.KEY_EXISTS_ERROR)
        assert str(exc) == "Key already exists"
        assert exc.base_message == "Key already exists"
        # An explicit message wins, and a supplied base message is kept.
        exc = _result_code_to_exception(
            ResultCode.KEY_EXISTS_ERROR, "Error 5: Key already exists", base_message="custom",
        )
        assert str(exc) == "Error 5: Key already exists"
        assert exc.base_message == "custom"

    def test_guidance_survives_the_pnc_boundary(self):
        # Real errors arrive as PNC exceptions, so the converter must carry it.
        pnc = PncServerError("Code: BinNameTooLong", ResultCode.BIN_NAME_TOO_LONG)
        converted = _convert_pnc_exception(pnc)
        assert converted.hint is not None
        assert "15 bytes" in converted.hint
        assert "15 bytes" in str(converted)


class TestBinNameHint:
    """The over-long-bin-name hint built from an operation list."""

    @staticmethod
    def _hint(*bin_names):
        # Exercise the shared helper against real operations without standing
        # up a segment: it reads only ``_ops``.
        class _Segment:
            _ops = [Operation.put(name, 1) for name in bin_names]
            _bin_name_hint = _SingleKeyWriteSegmentBase._bin_name_hint

        return _Segment()._bin_name_hint()

    def test_names_the_single_offender(self):
        hint = self._hint("ok", "a" * 16, "fine")
        assert repr("a" * 16) in hint
        assert "'ok'" not in hint and "'fine'" not in hint
        assert "15-byte" in hint

    def test_lists_offenders_sorted_and_pluralized(self):
        hint = self._hint("z" * 16, "y" * 18)
        assert hint.startswith("Bin names ")
        # Sorted, so the text is stable regardless of operation order.
        assert hint.index(repr("y" * 18)) < hint.index(repr("z" * 16))
        assert "exceed the" in hint

    def test_singular_wording_for_one_offender(self):
        hint = self._hint("a" * 16)
        assert hint.startswith("Bin name ")
        assert "exceeds the" in hint

    def test_boundary_length_is_not_an_offender(self):
        # 15 is legal; 16 is not.
        assert self._hint("a" * 15) is None
        assert self._hint("a" * 16) is not None

    def test_limit_counts_bytes_not_characters(self):
        # 14 characters, 17 bytes once encoded.
        name = "größe_über_max"
        assert len(name) <= 15 < len(name.encode())
        assert repr(name) in self._hint(name)

    def test_no_offenders_yields_no_hint(self):
        # Falls back to the generic guidance for the code.
        assert self._hint("ok", "fine") is None

    def test_duplicate_offenders_are_listed_once(self):
        hint = self._hint("a" * 16, "a" * 16)
        assert hint.count(repr("a" * 16)) == 1
        assert hint.startswith("Bin name ")

    def test_operations_without_a_bin_name_are_ignored(self):
        class _Segment:
            _ops = [Operation.touch(), Operation.get(), Operation.put("a" * 16, 1)]
            _bin_name_hint = _SingleKeyWriteSegmentBase._bin_name_hint

        hint = _Segment()._bin_name_hint()
        assert repr("a" * 16) in hint

    @staticmethod
    def _fast_error(pnc_exc, *bin_names):
        class _Segment:
            _ops = [Operation.put(name, 1) for name in bin_names]
            _bin_name_hint = _SingleKeyWriteSegmentBase._bin_name_hint
            _handle_fast_error = _SingleKeyWriteSegmentBase._handle_fast_error

        with pytest.raises(AerospikeError) as excinfo:
            _Segment()._handle_fast_error(pnc_exc, "upsert", None)
        return excinfo.value

    def test_client_side_refusal_carries_the_hint(self):
        # A name caught before sending arrives as a client parameter error,
        # not the server's bin-name code; the bin is still named.
        pnc = PncValueError("Invalid argument: Bin name is longer than 15 bytes")
        pnc.result_code = ResultCode.PARAMETER_ERROR
        exc = self._fast_error(pnc, "ok", "a" * 16)
        assert type(exc) is InvalidArgumentError
        assert repr("a" * 16) in exc.hint
        assert str(exc).endswith(exc.hint)

    def test_parameter_error_with_legal_names_gains_no_hint(self):
        pnc = PncValueError("Invalid argument: something else")
        pnc.result_code = ResultCode.PARAMETER_ERROR
        assert self._fast_error(pnc, "ok", "fine").hint is None


class TestSubCodeGuidance:
    """A subcode names the exact condition, so it outranks the per-code text."""

    def test_durability_violation_is_named_exactly(self):
        # The ticket's non-durable-delete-on-SC case, from the server's answer
        # rather than a client-side guess.
        exc = _result_code_to_exception(
            ResultCode.FAIL_FORBIDDEN, "boom",
            sub_code=SubCode.FORBID_DURABILITY_VIOLATION,
        )
        assert "durable delete" in exc.hint
        assert "clock skew" not in exc.hint

    def test_clock_skew_is_reported_as_a_cluster_problem(self):
        exc = _result_code_to_exception(
            ResultCode.FAIL_FORBIDDEN, "boom",
            sub_code=SubCode.FORBID_CLOCK_SKEW_STOP_WRITES,
        )
        assert "time synchronization" in exc.hint
        assert "durable delete" not in exc.hint

    def test_bin_count_subcode_corrects_the_generic_reading(self):
        # Same parent code as an over-long name, but a different cause.
        exc = _result_code_to_exception(
            ResultCode.BIN_NAME_TOO_LONG, "boom",
            sub_code=SubCode.BIN_NAME_COUNT_TOO_LARGE,
        )
        assert "too many bins" in exc.hint
        assert "15 bytes" not in exc.hint

    def test_same_subcode_integer_under_different_parents(self):
        # BIN_NAME_COUNT_TOO_LARGE and FORBID_XDR_FILTER_BLOCKED are both 1,
        # so the lookup must key on the pair, never the subcode alone.
        assert SubCode.BIN_NAME_COUNT_TOO_LARGE == SubCode.FORBID_XDR_FILTER_BLOCKED
        bins = _result_code_to_exception(
            ResultCode.BIN_NAME_TOO_LONG, "", sub_code=SubCode.BIN_NAME_COUNT_TOO_LARGE)
        xdr = _result_code_to_exception(
            ResultCode.FAIL_FORBIDDEN, "", sub_code=SubCode.FORBID_XDR_FILTER_BLOCKED)
        assert "too many bins" in bins.hint
        assert "XDR ship filter" in xdr.hint

    def test_unknown_subcode_falls_back_to_the_code_text(self):
        # New server subcodes must degrade, not blank out the guidance.
        exc = _result_code_to_exception(ResultCode.FAIL_FORBIDDEN, "boom", sub_code=9999)
        assert "subcode" in exc.hint

    def test_subcode_none_uses_the_code_text(self):
        exc = _result_code_to_exception(
            ResultCode.FAIL_FORBIDDEN, "boom", sub_code=SubCode.NONE)
        assert "subcode" in exc.hint

    def test_explicit_hint_still_wins_over_a_subcode(self):
        exc = _result_code_to_exception(
            ResultCode.BIN_NAME_TOO_LONG, "boom",
            sub_code=SubCode.BIN_NAME_COUNT_TOO_LARGE,
            hint="bin 'x' is too long",
        )
        assert exc.hint == "bin 'x' is too long"
