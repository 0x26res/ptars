# polars-protobuf

[![PyPI Version][pypi-image]][pypi-url]
[![Python Version][versions-image]][pypi-url]
[![Polars][polars-image]][polars-url]
[![Documentation][docs-image]][docs-url]
[![Build Status][build-image]][build-url]
[![License][license-image]][license-url]

[Polars](https://pola.rs) expressions to convert serialized protobuf messages to
structs and back, built on [ptars](https://github.com/0x26res/ptars).

```bash
pip install polars-protobuf
```

```python
import polars as pl
import polars_protobuf as pp
from your_proto_pb2 import YourMessage

# Binary -> Struct
df = df.with_columns(message=pp.from_proto("payload", YourMessage))

# Struct -> Binary
df = df.with_columns(payload=pp.to_proto("message", YourMessage))
df.select(pp.to_proto(pl.struct("id", "name"), YourMessage))
```

The expressions run inside the Polars engine, so they work in lazy and streaming
queries. See the
[documentation](https://ptars.readthedocs.io/en/latest/polars/) for the type
mapping and options.

[pypi-image]: https://img.shields.io/pypi/v/polars-protobuf
[pypi-url]: https://pypi.org/project/polars-protobuf/
[versions-image]: https://img.shields.io/pypi/pyversions/polars-protobuf
[polars-image]: https://img.shields.io/badge/Polars-plugin-0075FF?logo=polars&logoColor=white
[polars-url]: https://pola.rs
[docs-image]: https://readthedocs.org/projects/ptars/badge/?version=latest
[docs-url]: https://ptars.readthedocs.io/en/latest/polars/
[build-image]: https://github.com/0x26res/ptars/actions/workflows/ci.yaml/badge.svg?branch=main
[build-url]: https://github.com/0x26res/ptars/actions/workflows/ci.yaml
[license-image]: https://img.shields.io/badge/license-Apache%202-blue.svg
[license-url]: https://github.com/0x26res/ptars/blob/main/LICENSE
