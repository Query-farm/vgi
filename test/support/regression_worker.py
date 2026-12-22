#!/usr/bin/env python3
"""Fixture for client bugs that no SDK fixture's shape reaches.

Catalog ``regress``, schema ``main``. Each function exists for one regression
test, which names it:

    cached_filter_echo(TABLE)      buffered passthrough: filter pushdown AND a cache ttl
    any_label(ANY)                 per_value scalar: "<type>:<value>"
    any_label_row(ANY)             the blended (LATERAL) form of any_label
    txn_nonce(x)                   per_value scalar, scope=transaction, random per call
    pv_nonce(x)                    per_value scalar, random per call
    ttl_nonce(x, ttl := n)         blended per_value nonce with a caller-chosen ttl
    dict_label(x)                  per_value scalar returning dictionary<int8, utf8>
    one_sided_stats()              x in 0..9 with only ``min`` reported
    unknown_string_stats()         strings whose length / unicode facts are not reported
    split_sample()                 split scan; one row per split: the sample % it was given
    sample_pct()                   the TABLESAMPLE percentage the worker was given
    const_type(v, const DOUBLE)    aggregate returning the Arrow type its constant arrived as

COPY format ``whoami`` reads one row: this process's ``--tag``. Secret type
``MixedCase`` has a redacted ``api_key``.

``--faults`` serves catalog ``faults`` instead. Its functions break the byte
stream or the process, so it must run as a bare command (never ``launch:``):

    stray_stdout()                 one good batch, then text on stdout between batches
    sum_dies_once(v)               BIGINT sum whose process dies once, after persisting an
                                   update and before replying
"""

from __future__ import annotations

import os
import sys
import tempfile
import uuid
from dataclasses import dataclass
from typing import Annotated, Any, ClassVar, cast

import pyarrow as pa
import pyarrow.compute as pc
from vgi_rpc import ArrowSerializableDataclass, ArrowType

from vgi import Worker
from vgi._test_fixtures.table_in_out import EchoBufferingFunction
from vgi.aggregate_function import AggregateFunction
from vgi.arguments import AnyArrow, Arg, ConstParam, Param, Returns
from vgi.cache_control import CACHE_SCOPE_TRANSACTION, CacheControl
from vgi.catalog import Catalog, Schema
from vgi.catalog.catalog_interface import ColumnStatistics
from vgi.catalog.secret_type import SecretTypeSpec
from vgi.copy_from_function import CopyFromFunction
from vgi.invocation import BindResponse
from vgi.protocol import PlanResponse, ScanSplit, VgiOutputCollector
from vgi.scalar_function import ScalarFunction
from vgi.table_function import (
    BindParams,
    InitParams,
    OutputCollector,
    ProcessParams,
    TableFunctionGenerator,
    bind_fixed_schema,
    init_single_worker,
)
from vgi.table_in_out_function import RowTransformFunction


def _pop_option(name: str, default: str) -> str:
    if name in sys.argv:
        at = sys.argv.index(name)
        value = sys.argv[at + 1]
        del sys.argv[at : at + 2]
        return value
    return default


TAG = _pop_option("--tag", "default")
FAULTS = "--faults" in sys.argv
if FAULTS:
    sys.argv.remove("--faults")


@dataclass(slots=True, frozen=True, kw_only=True)
class _NoArgs:
    pass


@dataclass(kw_only=True)
class _State(ArrowSerializableDataclass):
    step: int = 0


class _OneBatch(TableFunctionGenerator[Any, _State]):
    """Emits ``rows(params)`` once."""

    @classmethod
    def initial_state(cls, params: ProcessParams[Any]) -> _State:
        return _State()

    @classmethod
    def rows(cls, params: ProcessParams[Any]) -> dict[str, list[Any]]:
        raise NotImplementedError

    @classmethod
    def process(cls, params: ProcessParams[Any], state: _State, out: OutputCollector) -> None:
        if state.step:
            out.finish()
            return
        state.step = 1
        out.emit(pa.RecordBatch.from_pydict(cls.rows(params), schema=params.output_schema))


# --- result cache -----------------------------------------------------------


class _CachingCollector:
    """Adds a cache ttl to every emitted batch."""

    def __init__(self, inner: Any) -> None:
        self._out = inner

    def emit(self, batch: pa.RecordBatch, **kwargs: Any) -> None:
        self._out.emit(batch, cache_control=CacheControl(ttl=300), **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._out, name)


class CachedFilterEchoFunction(EchoBufferingFunction):
    class Meta(EchoBufferingFunction.Meta):
        name = "cached_filter_echo"
        description = "Buffered passthrough with filter pushdown and a cache ttl"

    @classmethod
    def finalize(cls, params: Any, finalize_state_id: bytes, state: Any, out: Any) -> None:
        super().finalize(params, finalize_state_id, state, _CachingCollector(out))


def _labels(column: pa.Array) -> list[str]:
    return [f"{column.type}:{v}" for v in column.to_pylist()]


class AnyLabelFunction(ScalarFunction):
    CACHE_CONTROL = CacheControl(ttl=300, per_value=True)

    class Meta:
        name = "any_label"
        description = "'<arrow type>:<value>' of any input"

    @classmethod
    def compute(cls, value: Annotated[pa.Array, Param(doc="Any value")]) -> Annotated[pa.StringArray, Returns()]:
        return pa.array(_labels(value), type=pa.string())


@dataclass(slots=True, frozen=True, kw_only=True)
class _AnyArgs:
    value: Annotated[AnyArrow, Arg(0, doc="Any value")]


class AnyLabelRowFunction(RowTransformFunction[_AnyArgs]):
    class Meta:
        name = "any_label_row"
        description = "Blended form of any_label"

    @classmethod
    def on_bind(cls, params: BindParams[_AnyArgs]) -> BindResponse:
        return BindResponse(output_schema=pa.schema([("label", pa.string())]))

    @classmethod
    def process(cls, params: Any, state: None, batch: pa.RecordBatch, out: OutputCollector) -> None:
        cast(VgiOutputCollector, out).emit(
            pa.record_batch({"label": _labels(batch.column(0))}, schema=params.output_schema),
            cache_control=CacheControl(ttl=300, per_value=True),
        )


def _nonces(n: int) -> pa.StringArray:
    nonce = uuid.uuid4().hex
    return pa.array([nonce] * n, type=pa.string())


class TxnNonceFunction(ScalarFunction):
    CACHE_CONTROL = CacheControl(ttl=300, per_value=True, scope=CACHE_SCOPE_TRANSACTION)

    class Meta:
        name = "txn_nonce"
        description = "A nonce per worker call, cacheable within one transaction"

    @classmethod
    def compute(cls, x: Annotated[pa.Int64Array, Param(doc="x")]) -> Annotated[pa.StringArray, Returns()]:
        return _nonces(len(x))


class PerValueNonceFunction(ScalarFunction):
    CACHE_CONTROL = CacheControl(ttl=300, per_value=True)

    class Meta:
        name = "pv_nonce"
        description = "A nonce per worker call, cacheable per value"

    @classmethod
    def compute(cls, x: Annotated[pa.Int64Array, Param(doc="x")]) -> Annotated[pa.StringArray, Returns()]:
        return _nonces(len(x))


@dataclass(slots=True, frozen=True, kw_only=True)
class _TtlArgs:
    x: Annotated[int, Arg(0, doc="Input column")]
    ttl: Annotated[int, Arg("ttl", default=300, doc="Advertised ttl in seconds")] = 300


class TtlNonceFunction(RowTransformFunction[_TtlArgs]):
    class Meta:
        name = "ttl_nonce"
        description = "Blended nonce per worker call with a caller-chosen ttl"

    @classmethod
    def on_bind(cls, params: BindParams[_TtlArgs]) -> BindResponse:
        return BindResponse(output_schema=pa.schema([("nonce", pa.string())]))

    @classmethod
    def process(cls, params: Any, state: None, batch: pa.RecordBatch, out: OutputCollector) -> None:
        cast(VgiOutputCollector, out).emit(
            pa.record_batch({"nonce": _nonces(batch.num_rows)}, schema=params.output_schema),
            cache_control=CacheControl(ttl=params.args.ttl, per_value=True),
        )


_DICT = pa.dictionary(pa.int8(), pa.string())


class DictLabelFunction(ScalarFunction):
    CACHE_CONTROL = CacheControl(ttl=300, per_value=True)

    class Meta:
        name = "dict_label"
        description = "'v<x>' as dictionary<int8, utf8>"

    @classmethod
    def compute(cls, x: Annotated[pa.Int64Array, Param(doc="x")]) -> Annotated[pa.Array, Returns(_DICT)]:
        return pa.array([f"v{v}" for v in x.to_pylist()], type=pa.string()).dictionary_encode().cast(_DICT)


# --- statistics and sampling ------------------------------------------------


@init_single_worker
@bind_fixed_schema
class OneSidedStatsFunction(_OneBatch):
    FunctionArguments = _NoArgs
    FIXED_SCHEMA: ClassVar[pa.Schema] = pa.schema([("x", pa.int64())])

    class Meta:
        name = "one_sided_stats"
        description = "x in 0..9; only the minimum is known"

    @classmethod
    def statistics(cls, params: BindParams[Any]) -> list[ColumnStatistics] | None:
        return [
            ColumnStatistics(
                column_name="x",
                min=pa.scalar(0, pa.int64()),
                max=pa.scalar(None, pa.int64()),
                has_null=False,
                has_not_null=True,
                distinct_count=None,
            )
        ]

    @classmethod
    def rows(cls, params: Any) -> dict[str, list[Any]]:
        return {"x": list(range(10))}


@init_single_worker
@bind_fixed_schema
class UnknownStringStatsFunction(_OneBatch):
    FunctionArguments = _NoArgs
    FIXED_SCHEMA: ClassVar[pa.Schema] = pa.schema([("s", pa.string())])

    class Meta:
        name = "unknown_string_stats"
        description = "Strings with min/max only: no length or unicode facts"

    @classmethod
    def statistics(cls, params: BindParams[Any]) -> list[ColumnStatistics] | None:
        return [
            ColumnStatistics(
                column_name="s",
                min=pa.scalar("a"),
                max=pa.scalar("z"),
                has_null=False,
                has_not_null=True,
                distinct_count=None,
            )
        ]

    @classmethod
    def rows(cls, params: Any) -> dict[str, list[Any]]:
        return {"s": ["a", "hello", "h\u00e9llo", "z"]}


def _sample(params: Any) -> float:
    pct = params.init_call.tablesample_percentage if params.init_call is not None else None
    return -1.0 if pct is None else pct


@init_single_worker
@bind_fixed_schema
class SamplePctFunction(_OneBatch):
    FunctionArguments = _NoArgs
    FIXED_SCHEMA: ClassVar[pa.Schema] = pa.schema([("pct", pa.float64())])

    class Meta:
        name = "sample_pct"
        description = "The TABLESAMPLE percentage this scan was given (-1: none)"
        sampling_pushdown = True

    @classmethod
    def rows(cls, params: Any) -> dict[str, list[Any]]:
        return {"pct": [_sample(params)] * 20}


@bind_fixed_schema
class SplitSampleFunction(_OneBatch):
    FunctionArguments = _NoArgs
    FIXED_SCHEMA: ClassVar[pa.Schema] = pa.schema([("pct", pa.float64())])

    class Meta:
        name = "split_sample"
        description = "The TABLESAMPLE percentage each split was given (-1: none)"
        sampling_pushdown = True
        supports_splits = True

    @classmethod
    def on_plan(cls, params: Any, request: Any) -> Any:
        return PlanResponse(splits=[ScanSplit(payload=bytes([i])) for i in range(3)], estimated_total_splits=3)

    @classmethod
    def on_split(cls, params: InitParams[Any], request: Any, payloads: list[bytes]) -> None:
        return None

    @classmethod
    def rows(cls, params: Any) -> dict[str, list[Any]]:
        return {"pct": [_sample(params)]}


# --- aggregates -------------------------------------------------------------


@dataclass(kw_only=True)
class _SumState(ArrowSerializableDataclass):
    total: Annotated[int, ArrowType(pa.int64())] = 0


class _SumBase(AggregateFunction[_SumState]):
    @classmethod
    def initial_state(cls, params: ProcessParams[None]) -> _SumState:
        return _SumState()

    @classmethod
    def _add(cls, states: dict[int, _SumState], group_ids: Any, value: Any) -> None:
        for gid, v in zip(group_ids.to_pylist(), value.to_pylist(), strict=True):
            states[gid] = _SumState(total=states[gid].total + (v or 0))

    @classmethod
    def combine(cls, source: _SumState, target: _SumState, params: ProcessParams[None]) -> _SumState:
        return _SumState(total=source.total + target.total)


class ConstTypeFunction(_SumBase):
    class Meta:
        name = "const_type"
        description = "The Arrow type the constant arrived as"

    @classmethod
    def update(
        cls,
        states: dict[int, _SumState],
        group_ids: pa.Int64Array,
        value: Annotated[pa.Int64Array, Param(doc="Values")],
        constant: Annotated[float, ConstParam("A DOUBLE constant", phase="finalize")] = 0.0,
    ) -> None:
        cls._add(states, group_ids, value)

    @classmethod
    def finalize(
        cls, group_ids: pa.Int64Array, states: dict[int, _SumState], params: ProcessParams[None]
    ) -> Annotated[pa.RecordBatch, Returns(pa.string())]:
        arrived = str(params.args.positional[0].type) if params.args else "missing"
        return pa.record_batch({"result": pa.array([arrived] * len(group_ids), type=pa.string())})


class SumDiesOnceFunction(_SumBase):
    class Meta:
        name = "sum_dies_once"
        description = "A sum whose worker dies once after persisting an update"

    @classmethod
    def update(
        cls,
        states: dict[int, _SumState],
        group_ids: pa.Int64Array,
        value: Annotated[pa.Int64Array, Param(doc="Values")],
    ) -> None:
        cls._add(states, group_ids, value)

    @classmethod
    def finalize(
        cls, group_ids: pa.Int64Array, states: dict[int, _SumState], params: ProcessParams[None]
    ) -> Annotated[pa.RecordBatch, Returns(pa.int64())]:
        return pa.record_batch({"result": pa.array([states[g].total for g in group_ids.to_pylist()], type=pa.int64())})


# --- COPY -------------------------------------------------------------------


class WhoamiCopyFunction(CopyFromFunction[_NoArgs]):
    COPY_FROM_FORMAT: ClassVar[str] = "whoami"
    COPY_FROM_COMMENT: ClassVar[str | None] = "One row: the --tag of the worker that read it"

    class Meta:
        name = "whoami_reader"
        description = "One row: the --tag of the worker that read it"

    @classmethod
    def read(cls, *, path: str, options: Any, expected_schema: pa.Schema, params: Any, out: OutputCollector) -> None:
        out.emit(pa.RecordBatch.from_pydict({expected_schema.names[0]: [TAG]}, schema=expected_schema))


# --- faults -----------------------------------------------------------------


@init_single_worker
@bind_fixed_schema
class StrayStdoutFunction(TableFunctionGenerator[_NoArgs, _State]):
    FIXED_SCHEMA: ClassVar[pa.Schema] = pa.schema([("x", pa.int64())])

    class Meta:
        name = "stray_stdout"
        description = "Five batches of 10 rows, with stray text on stdout after the second"

    @classmethod
    def initial_state(cls, params: ProcessParams[Any]) -> _State:
        return _State()

    @classmethod
    def process(cls, params: ProcessParams[Any], state: _State, out: OutputCollector) -> None:
        if state.step == 5:
            out.finish()
            return
        if state.step == 2:
            os.write(1, b"hello world from a native library\n")
        out.emit(pa.RecordBatch.from_pydict({"x": list(range(10))}, schema=params.output_schema))
        state.step += 1


FUNCTIONS = [
    CachedFilterEchoFunction,
    AnyLabelFunction,
    AnyLabelRowFunction,
    TxnNonceFunction,
    PerValueNonceFunction,
    TtlNonceFunction,
    DictLabelFunction,
    OneSidedStatsFunction,
    UnknownStringStatsFunction,
    SamplePctFunction,
    SplitSampleFunction,
    ConstTypeFunction,
    WhoamiCopyFunction,
]


class RegressionWorker(Worker):
    """Worker exposing the ``regress`` catalog."""

    catalog = Catalog(name="regress", schemas=[Schema(path=["main"], functions=FUNCTIONS)])
    secret_types = [
        SecretTypeSpec(
            name="MixedCase",
            description="A secret type whose name has uppercase letters",
            schema=pa.schema([pa.field("api_key", pa.string(), metadata={"redact": "true"})]),
        )
    ]


class FaultWorker(Worker):
    """Worker exposing the ``faults`` catalog."""

    catalog = Catalog(
        name="faults", schemas=[Schema(path=["main"], functions=[StrayStdoutFunction, SumDiesOnceFunction])]
    )

    def aggregate_update(self, request: Any, ctx: Any) -> Any:
        response = super().aggregate_update(request, ctx)
        # Once per execution: the replacement process must not die too.
        marker = os.path.join(tempfile.gettempdir(), f"vgi_dies_once_{bytes(request.execution_id).hex()}")
        try:
            os.close(os.open(marker, os.O_CREAT | os.O_EXCL))
        except FileExistsError:
            os.unlink(marker)
            return response
        os._exit(1)


if __name__ == "__main__":
    (FaultWorker if FAULTS else RegressionWorker).main()
