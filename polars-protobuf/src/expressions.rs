use polars::prelude::*;
use polars_arrow::array::Array;
use pyo3_polars::derive::polars_expr;

use crate::cache::Kwargs;
use crate::ffi;

fn compute_error(error: ptars::PtarsError) -> PolarsError {
    polars_err!(ComputeError: "{error}")
}

fn from_proto_output(inputs: &[Field], kwargs: Kwargs) -> PolarsResult<Field> {
    let input = &inputs[0];
    polars_ensure!(
        input.dtype() == &DataType::Binary,
        InvalidOperation: "from_proto expects a Binary column, got {}", input.dtype()
    );
    let schema = kwargs.handler()?.arrow_schema().map_err(compute_error)?;
    let dtype = DataType::from_arrow_field(&ffi::import_field(schema)?);
    Ok(Field::new(input.name().clone(), dtype))
}

/// Decode a Binary column of serialized messages to a Struct column.
#[polars_expr(output_type_func_with_kwargs=from_proto_output)]
fn from_proto(inputs: &[Series], kwargs: Kwargs) -> PolarsResult<Series> {
    let input = inputs[0].binary()?;
    let handler = kwargs.handler()?;
    let chunks = input
        .downcast_iter()
        .map(|chunk| {
            let (array, schema) = ffi::export_array(chunk.to_boxed());
            let decoded = handler
                .decode_struct(array, &schema)
                .map_err(compute_error)?;
            ffi::import_array(decoded)
        })
        .collect::<PolarsResult<Vec<_>>>()?;
    Series::from_arrow_chunks(input.name().clone(), chunks)
}

fn to_proto_output(inputs: &[Field], kwargs: Kwargs) -> PolarsResult<Field> {
    let input = &inputs[0];
    polars_ensure!(
        input.dtype().is_struct(),
        InvalidOperation: "to_proto expects a Struct column, got {}", input.dtype()
    );
    let schema = ffi::export_field(&input.to_arrow(CompatLevel::newest()));
    kwargs
        .handler()?
        .check_encode_schema(&schema)
        .map_err(|e| polars_err!(SchemaMismatch: "{e}"))?;
    Ok(Field::new(input.name().clone(), DataType::Binary))
}

/// Encode a Struct column to a Binary column of serialized messages.
#[polars_expr(output_type_func_with_kwargs=to_proto_output)]
fn to_proto(inputs: &[Series], kwargs: Kwargs) -> PolarsResult<Series> {
    let input = &inputs[0];
    let handler = kwargs.handler()?;
    let chunks = (0..input.n_chunks())
        .map(|i| {
            let (array, schema) = ffi::export_array(input.to_arrow(i, CompatLevel::newest()));
            let encoded = handler
                .encode_struct(array, &schema)
                .map_err(compute_error)?;
            ffi::import_array(encoded)
        })
        .collect::<PolarsResult<Vec<_>>>()?;
    Series::from_arrow_chunks(input.name().clone(), chunks)
}
