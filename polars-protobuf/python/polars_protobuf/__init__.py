"""Polars expressions to convert protobuf messages to structs and back.

Example:
    ```python
    import polars as pl
    import polars_protobuf as pp
    from your_proto_pb2 import YourMessage

    df = df.with_columns(message=pp.from_proto("payload", YourMessage))
    df = df.with_columns(payload=pp.to_proto("message", YourMessage))
    ```
"""

from __future__ import annotations

from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, get_args

from polars.plugins import register_plugin_function

from polars_protobuf._descriptor import get_descriptor, serialize_file
from polars_protobuf._lib import __version__  # ty:ignore[unresolved-import]

if TYPE_CHECKING:
    import polars as pl
    from google.protobuf.descriptor import Descriptor
    from google.protobuf.message import Message

__all__ = ["__version__", "from_proto", "to_proto"]

TimeUnit = Literal["ms", "us", "ns"]
EnumRepr = Literal["int32", "string", "binary"]
ConfluentWirePolicy = Literal["raw", "standard", "protobuf"]


def from_proto(
    expr: pl.Expr | str,
    message: Descriptor | type[Message],
    *,
    timestamp_unit: TimeUnit = "ns",
    timestamp_tz: str | None = "UTC",
    duration_unit: TimeUnit = "ns",
    enum_repr: EnumRepr = "string",
    confluent_wire_policy: ConfluentWirePolicy = "raw",
) -> pl.Expr:
    """Decode a Binary column of serialized messages to a Struct column.

    The struct has one field per field of the message. Nulls stay null.

    Args:
        expr: The column of serialized messages.
        message: The type of the messages: a generated class or its descriptor.
        timestamp_unit: Unit of `google.protobuf.Timestamp` fields.
        timestamp_tz: Time zone of `google.protobuf.Timestamp` fields, or None
            for naive datetimes.
        duration_unit: Unit of `google.protobuf.Duration` fields.
        enum_repr: Represent enums as their name ("string" or "binary") or their
            number ("int32").
        confluent_wire_policy: Schema registry prefix to strip from each message:
            none ("raw"), the 5-byte header ("standard"), or the header and the
            message indexes ("protobuf").

    Returns:
        An expression of type Struct. It fails if a message cannot be decoded.
    """
    _check("timestamp_unit", timestamp_unit, TimeUnit)
    _check("duration_unit", duration_unit, TimeUnit)
    _check("enum_repr", enum_repr, EnumRepr)
    _check("confluent_wire_policy", confluent_wire_policy, ConfluentWirePolicy)
    options = {
        "timestamp_unit": timestamp_unit,
        "timestamp_tz": timestamp_tz,
        "duration_unit": duration_unit,
        "enum_repr": enum_repr,
        "confluent_wire_policy": confluent_wire_policy,
    }
    return _register("from_proto", expr, message, options=options)


def to_proto(expr: pl.Expr | str, message: Descriptor | type[Message]) -> pl.Expr:
    """Encode a Struct column to a Binary column of serialized messages.

    Struct fields are matched to message fields by name. Message fields without
    a struct field are left unset. Nulls stay null.

    Args:
        expr: The struct column, for example `pl.struct("id", "name")`.
        message: The type of the messages: a generated class or its descriptor.

    Returns:
        An expression of type Binary. Resolving its schema fails if a struct field
        does not exist in the message, or has a type that does not fit.
    """
    return _register("to_proto", expr, message)


def _check(name: str, value: object, literal: Any) -> None:
    if value not in get_args(literal):
        raise ValueError(f"{name} must be one of {get_args(literal)}, got {value!r}")


def _register(
    function_name: str,
    expr: pl.Expr | str,
    message: Descriptor | type[Message],
    **kwargs: Any,
) -> pl.Expr:
    descriptor = get_descriptor(message)
    return register_plugin_function(
        plugin_path=Path(__file__).parent,
        function_name=function_name,
        args=expr,
        kwargs={
            "descriptor_set": serialize_file(descriptor.file),
            "message_name": descriptor.full_name,
            **kwargs,
        },
        is_elementwise=True,
    )
