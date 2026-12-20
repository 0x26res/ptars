import datetime
import subprocess
import sys

import polars as pl
import polars_protobuf as pp
import pytest
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory
from google.protobuf.descriptor import FieldDescriptor
from google.protobuf.duration_pb2 import Duration
from google.protobuf.empty_pb2 import Empty
from google.protobuf.timestamp_pb2 import Timestamp
from ptars_protos import (
    bench_pb2,
    benchmark_pb2,
    imported_pb2,
    importer_pb2,
    simple_pb2,
)
from ptars_protos.simple_pb2 import (
    RecursiveMessage,
    SearchRequest,
    SearchResult,
    TestMessage,
    WithDuration,
    WithMap,
    WithTimestamp,
)
from python.test.random_generator import generate_messages

ALL_MESSAGES = [
    getattr(module, name)
    for module in (bench_pb2, benchmark_pb2, imported_pb2, importer_pb2, simple_pb2)
    for name in module.DESCRIPTOR.message_types_by_name
    if name != "RecursiveMessage"  # random generation does not terminate
]


def frame(messages) -> pl.DataFrame:
    payloads = [None if m is None else m.SerializeToString() for m in messages]
    return pl.DataFrame({"payload": payloads}, schema={"payload": pl.Binary})


def parse(message_type, series: pl.Series) -> list:
    return [None if v is None else message_type.FromString(v) for v in series]


def canonical(message):
    """Give the seconds and nanos of durations the same sign, as protobuf requires.

    The random generator does not, and encoding always does.
    """
    if isinstance(message, Duration):
        total = message.seconds * 10**9 + message.nanos
        seconds, nanos = divmod(abs(total), 10**9)
        sign = -1 if total < 0 else 1
        message.seconds, message.nanos = sign * seconds, sign * nanos
        return message
    for field, value in message.ListFields():
        if field.type != FieldDescriptor.TYPE_MESSAGE:
            continue
        if not field.is_repeated:
            canonical(value)
        elif not field.message_type.GetOptions().map_entry:
            for item in value:
                canonical(item)
        elif field.message_type.fields_by_name["value"].message_type:
            for item in value.values():
                canonical(item)
    return message


@pytest.mark.parametrize("message_type", ALL_MESSAGES, ids=lambda m: m.__name__)
def test_round_trip(message_type):
    messages = [*generate_messages(message_type, 20), None, message_type()]
    lf = frame(messages).lazy().select(pp.from_proto("payload", message_type))

    decoded = lf.collect()
    assert lf.collect_schema() == decoded.schema
    assert decoded["payload"].null_count() == 1

    encoded = decoded.select(pp.to_proto("payload", message_type))
    assert encoded.schema == {"payload": pl.Binary}
    expected = [m and canonical(m) for m in messages]
    assert parse(message_type, encoded["payload"]) == expected


@pytest.mark.parametrize("message_type", ALL_MESSAGES, ids=lambda m: m.__name__)
def test_empty_frame_has_the_same_schema(message_type):
    expr = pp.from_proto("payload", message_type)
    empty = frame([]).select(expr)
    assert empty.schema == frame([message_type()]).select(expr).schema
    assert empty.select(pp.to_proto("payload", message_type)).height == 0


def test_values():
    messages = [SearchRequest(query="a", page_number=1), None, SearchRequest()]
    df = frame(messages).select(pp.from_proto("payload", SearchRequest.DESCRIPTOR))
    assert df["payload"].to_list() == [
        {"query": "a", "page_number": 1, "result_per_page": 0},
        None,
        {"query": "", "page_number": 0, "result_per_page": 0},
    ]


def test_recursive_message():
    messages = [
        RecursiveMessage(
            name="root",
            child=RecursiveMessage(name="child", child=RecursiveMessage(name="leaf")),
            children=[RecursiveMessage(name="a"), RecursiveMessage()],
        ),
        RecursiveMessage(child=RecursiveMessage()),
    ]
    df = frame(messages).select(pp.from_proto("payload", RecursiveMessage))
    assert df.schema["payload"].fields[1].dtype == pl.Binary
    encoded = df.select(pp.to_proto("payload", RecursiveMessage))
    assert parse(RecursiveMessage, encoded["payload"]) == messages


def test_message_without_fields():
    df = frame([Empty(), None, Empty()])
    decoded = df.select(pp.from_proto("payload", Empty))
    assert decoded.height == 3
    encoded = decoded.select(pp.to_proto("payload", Empty))
    assert encoded["payload"].to_list() == [b"", None, b""]


def test_map_is_a_list_of_key_value_structs():
    df = frame([WithMap(string_to_double={"a": 1.0})])
    df = df.select(pp.from_proto("payload", WithMap).struct.unnest())
    assert df["string_to_double"].to_list() == [[{"key": "a", "value": 1.0}]]


def test_options():
    moment = datetime.datetime(2026, 1, 2, 3, 4, 5, 678000)
    df = frame(
        [WithTimestamp(timestamp=Timestamp(seconds=1767323045, nanos=678000000))]
    )
    expr = pp.from_proto(
        "payload", WithTimestamp, timestamp_unit="ms", timestamp_tz=None
    )
    df = df.select(expr.struct.field("timestamp"))
    assert df.schema["timestamp"] == pl.Datetime("ms")
    assert df["timestamp"].to_list() == [moment]

    df = frame([WithDuration(duration=Duration(seconds=1))])
    expr = pp.from_proto("payload", WithDuration, duration_unit="us")
    df = df.select(expr.struct.field("duration"))
    assert df.schema["duration"] == pl.Duration("us")

    df = frame([SearchResult(return_code=1)])
    df = df.select(
        number=pp.from_proto("payload", SearchResult, enum_repr="int32").struct.field(
            "return_code"
        ),
        name=pp.from_proto("payload", SearchResult, enum_repr="string").struct.field(
            "return_code"
        ),
    )
    assert df.row(0) == (1, "ERROR")

    payload = b"\x00\x00\x00\x00\x01" + SearchRequest(query="a").SerializeToString()
    df = pl.DataFrame({"payload": [payload]}).select(
        pp.from_proto("payload", SearchRequest, confluent_wire_policy="standard")
    )
    assert df["payload"][0]["query"] == "a"


def test_default_types():
    messages = [WithTimestamp(timestamp=Timestamp(seconds=1, nanos=123456789))]
    df = frame(messages).select(pp.from_proto("payload", WithTimestamp))
    dtype = pl.Datetime("ns", "UTC")
    assert df.select(pl.col("payload").struct["timestamp"]).schema["timestamp"] == dtype
    encoded = df.select(pp.to_proto("payload", WithTimestamp))
    assert parse(WithTimestamp, encoded["payload"]) == messages

    df = frame([WithDuration(duration=Duration(seconds=1))])
    df = df.select(pp.from_proto("payload", WithDuration).struct["duration"])
    assert df.schema["duration"] == pl.Duration("ns")


def test_enums_are_names_and_unknown_numbers_round_trip():
    # 7 is not declared, which proto3 allows.
    messages = [SearchResult(return_code=1), SearchResult(return_code=7)]
    df = frame(messages).select(pp.from_proto("payload", SearchResult))
    codes = df["payload"].struct.field("return_code")
    assert codes.to_list() == ["ERROR", "7"]
    encoded = df.select(pp.to_proto("payload", SearchResult))
    assert parse(SearchResult, encoded["payload"]) == messages


def test_enum_names_round_trip_as_string_and_categorical():
    messages = [SearchResult(return_code=1), SearchResult()]
    expr = pp.from_proto("payload", SearchResult, enum_repr="string")
    df = frame(messages).select(expr.struct.field("return_code"))
    for dtype in (pl.String, pl.Categorical, pl.Enum(["OK", "ERROR"])):
        encoded = df.select(
            pp.to_proto(pl.struct(pl.all().cast(dtype)), SearchResult).alias("out")
        )
        assert parse(SearchResult, encoded["out"]) == messages


@pytest.mark.parametrize("unit", ["ms", "us", "ns"])
def test_encode_any_timestamp_unit(unit):
    moment = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.UTC)
    df = pl.DataFrame(
        {"timestamp": [moment]}, schema={"timestamp": pl.Datetime(unit, "UTC")}
    )
    encoded = df.select(pp.to_proto(pl.struct("timestamp"), WithTimestamp))
    (message,) = parse(WithTimestamp, encoded.to_series())
    assert message.timestamp.ToDatetime(datetime.UTC) == moment


def test_partial_struct_and_untyped_nulls():
    df = pl.DataFrame({"query": ["a", None], "page_number": [None, None]})
    encoded = df.select(pp.to_proto(pl.struct(pl.all()), SearchRequest))
    assert parse(SearchRequest, encoded.to_series()) == [
        SearchRequest(query="a"),
        SearchRequest(),
    ]

    df = pl.DataFrame({"string_values": [[], [None]]})
    assert df.schema["string_values"] == pl.List(pl.Null)
    encoded = df.select(pp.to_proto(pl.struct(pl.all()), TestMessage))
    assert encoded.to_series().to_list() == [b"", b""]


def test_fixed_size_arrays():
    df = pl.DataFrame({"int32_values": [[1, 2], [3, 4]]})
    df = df.cast(pl.Array(pl.Int32, 2))
    encoded = df.select(pp.to_proto(pl.struct(pl.all()), TestMessage))
    assert parse(TestMessage, encoded.to_series()) == [
        TestMessage(int32_values=[1, 2]),
        TestMessage(int32_values=[3, 4]),
    ]


@pytest.mark.parametrize(
    "dtype",
    [pl.Decimal(10, 2), pl.Int8, pl.Int128, pl.Categorical, pl.Array(pl.Int8, 1)],
)
def test_unsupported_types_raise(dtype):
    lf = pl.LazyFrame(schema={"query": dtype})
    if dtype == pl.Categorical:
        lf = lf.rename({"query": "page_number"})
    with pytest.raises(
        pl.exceptions.ComputeError, match="cannot be encoded|not supported"
    ):
        lf.select(pp.to_proto(pl.struct(pl.all()), SearchRequest)).collect_schema()


def test_slices_and_chunks():
    messages = [*generate_messages(TestMessage, 30), None]
    df = pl.concat(
        [frame(messages[i : i + 10]) for i in range(0, 40, 10)], rechunk=False
    )
    df = df.filter(pl.col("payload").is_null() | pl.lit(True)).slice(7, 24)
    assert df["payload"].n_chunks() > 1
    decoded = df.select(pp.from_proto("payload", TestMessage)).slice(2, 22)
    encoded = decoded.select(pp.to_proto("payload", TestMessage))
    assert parse(TestMessage, encoded["payload"]) == messages[9:31]


def test_engines_agree():
    messages = generate_messages(TestMessage, 1000, 3)
    df = frame(messages).with_row_index()
    expr = pp.to_proto(pp.from_proto("payload", TestMessage), TestMessage)
    lf = df.lazy().with_columns(out=expr).sort("index")
    eager = df.with_columns(out=expr)
    assert parse(TestMessage, eager["out"]) == messages
    assert lf.collect().equals(eager)
    assert lf.collect(engine="streaming").equals(eager)


def test_group_by():
    messages = [SearchRequest(query=str(i), page_number=i) for i in range(6)]
    df = frame(messages).with_columns(key=pl.Series([0, 1, 0, 1, 0, 1]))
    result = (
        df.group_by("key")
        .agg(pp.from_proto("payload", SearchRequest).struct.field("page_number"))
        .sort("key")
    )
    assert result["page_number"].to_list() == [[0, 2, 4], [1, 3, 5]]


def test_malformed_message_raises():
    df = pl.DataFrame({"payload": [b"\x0a\xff"]})
    with pytest.raises(pl.exceptions.ComputeError, match="decode error"):
        df.select(pp.from_proto("payload", SearchRequest))


def test_errors_when_resolving_the_schema():
    lf = pl.LazyFrame({"text": ["a"], "nope": [1], "page_number": ["1"]})
    # Polars reports every plugin error as a ComputeError.
    with pytest.raises(pl.exceptions.ComputeError, match="expects a Binary"):
        lf.select(pp.from_proto("text", SearchRequest)).collect_schema()
    with pytest.raises(pl.exceptions.ComputeError, match="expects a Struct"):
        lf.select(pp.to_proto("text", SearchRequest)).collect_schema()
    for name in ("nope", "page_number"):
        with pytest.raises(pl.exceptions.ComputeError, match=f"field '{name}'"):
            lf.select(pp.to_proto(pl.struct(name), SearchRequest)).collect_schema()


def test_invalid_arguments():
    with pytest.raises(TypeError, match="Descriptor"):
        pp.from_proto("payload", "SearchRequest")
    with pytest.raises(ValueError, match="timestamp_unit must be one of"):
        pp.from_proto("payload", SearchRequest, timestamp_unit="s")


def test_same_name_in_two_pools():
    def make(field_name: str):
        file = descriptor_pb2.FileDescriptorProto(
            name="clash.proto", package="clash", syntax="proto3"
        )
        file.message_type.add(name="M").field.add(
            name=field_name,
            number=1,
            type=descriptor_pb2.FieldDescriptorProto.TYPE_INT32,
            label=descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL,
        )
        pool = descriptor_pool.DescriptorPool()
        pool.Add(file)
        return message_factory.GetMessageClass(pool.FindMessageTypeByName("clash.M"))

    df = pl.DataFrame({"payload": [b"\x08\x01"]})
    for name in ("a", "b", "a"):
        out = df.select(pp.from_proto("payload", make(name)))
        assert out["payload"].to_list() == [{name: 1}]


def test_serialized_plan_runs_in_another_process(tmp_path):
    lf = frame([SearchRequest(query="a")]).lazy()
    lf = lf.select(pp.from_proto("payload", SearchRequest).struct.field("query"))
    plan = tmp_path / "plan"
    plan.write_bytes(lf.serialize())
    script = (
        "import polars as pl, sys;"
        "print(pl.LazyFrame.deserialize(sys.argv[1]).collect().item())"
    )
    result = subprocess.run(
        [sys.executable, "-c", script, str(plan)],
        capture_output=True,
        text=True,
        check=True,
    )
    assert result.stdout.strip() == "a"
