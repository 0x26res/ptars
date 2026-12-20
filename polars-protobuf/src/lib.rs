//! Polars expressions to convert serialized protobuf messages to structs and
//! back. The conversion itself is done by the `ptars` crate.

mod cache;
mod expressions;
mod ffi;

use pyo3::prelude::*;

// `pyo3_polars::PolarsAllocator` is left out on purpose. Its first allocation
// attaches to Python, which can itself allocate, and then recurses until the
// stack overflows (seen on macOS with pyo3 0.29). It is not needed: whatever
// crosses the boundary is freed by the release callback of the side that made it.

/// The expressions are exported as C symbols that Polars loads by name. The
/// Python module only makes the library importable.
#[pymodule]
fn _lib(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))
}
