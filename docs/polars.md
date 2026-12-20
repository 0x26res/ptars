# Polars

`polars-protobuf` provides ptars' conversions as native [Polars](https://pola.rs) expressions.
They run inside the Polars engine, so they work in eager, lazy and streaming queries, and their
output type is known before any data is read.

```bash
pip install polars-protobuf
```

It requires Polars 1.44.2 or later. It is independent of the `ptars` Python package, and does not
need pyarrow.

## Usage

```python
import polars as pl
import polars_protobuf as pp
from your_proto_pb2 import SearchRequest

messages = [SearchRequest(query="hello", page_number=1), SearchRequest(query="world")]
df = pl.DataFrame({"payload": [m.SerializeToString() for m in messages]})

# Binary -> Struct
decoded = df.select(message=pp.from_proto("payload", SearchRequest))
decoded.select(pl.col("message").struct.unnest())

# Struct -> Binary
decoded.select(payload=pp.to_proto("message", SearchRequest))
```

Both functions take a generated message class or its `DESCRIPTOR`.

To encode plain columns, group them in a struct first:

```python
df = pl.DataFrame({"query": ["hello"], "page_number": [1]})
df.select(
    payload=pp.to_proto(
        pl.struct("query", pl.col("page_number").cast(pl.Int32)), SearchRequest
    )
)
```

## Decoding options

| Option                  | Default    | Values                              |
|-------------------------|------------|-------------------------------------|
| `timestamp_unit`        | `"ns"`     | `"ms"`, `"us"`, `"ns"`              |
| `timestamp_tz`          | `"UTC"`    | a time zone, or `None` for naive    |
| `duration_unit`         | `"ns"`     | `"ms"`, `"us"`, `"ns"`              |
| `enum_repr`             | `"string"` | `"string"`, `"int32"`, `"binary"`   |
| `confluent_wire_policy` | `"raw"`    | `"raw"`, `"standard"`, `"protobuf"` |

They have the same meaning as in [`PtarsConfig`](api.md#ptarsconfig), but enums default to their
name instead of their number.

## Type mapping

Scalars map to the Polars type of the same name. The others are:

| Protobuf                    | Polars                              |
|-----------------------------|-------------------------------------|
| message                     | `Struct`                            |
| `repeated T`                | `List(T)`                           |
| `map<K, V>`                 | `List(Struct({"key": K, "value": V}))` |
| enum                        | `String`, the name of the value     |
| `google.protobuf.Timestamp` | `Datetime`                          |
| `google.protobuf.Duration`  | `Duration`                          |
| `google.type.Date`          | `Date`                              |
| `google.type.TimeOfDay`     | `Time`                              |
| wrappers (`Int32Value`...)  | the nullable wrapped type           |
| recursive message           | `Binary`, the serialized message    |

`to_proto` also accepts:

- any unit for `Datetime` and `Duration`,
- `Categorical` and `Enum` for strings and enums,
- `Array` for repeated fields.

The [decoding edge cases](api.md#decoding-edge-cases) of ptars apply here too.

## Nulls and errors

- A null message decodes to a null struct, and a null struct encodes to a null. An empty message
  is a struct of default values, so the two stay distinct.
- `from_proto` fails if a message cannot be decoded.
- `to_proto` leaves message fields that have no struct field unset. It fails if a struct field does
  not exist in the message, or has another type. Integers are not converted: cast an `Int64`
  column to `Int32` for an `int32` field. This is checked when the schema of the query is
  resolved.
- An enum number that the message does not declare decodes to the number as a string, such as
  `"7"`, and encodes back to it. Any other unknown name encodes as 0.
