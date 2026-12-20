//! Moves arrays between Polars and ptars, which use different Arrow
//! implementations, through the Arrow C Data Interface.

use polars::prelude::*;
use polars_arrow::array::Array;
use polars_arrow::ffi;
use std::ffi::CStr;
use std::mem::{align_of, size_of, transmute};

// Both sides implement the same frozen C ABI.
const _: () = {
    assert!(size_of::<ffi::ArrowArray>() == size_of::<ptars::ffi::ArrowArray>());
    assert!(align_of::<ffi::ArrowArray>() == align_of::<ptars::ffi::ArrowArray>());
    assert!(size_of::<ffi::ArrowSchema>() == size_of::<ptars::ffi::ArrowSchema>());
    assert!(align_of::<ffi::ArrowSchema>() == align_of::<ptars::ffi::ArrowSchema>());
};

pub fn export_array(array: Box<dyn Array>) -> (ptars::ffi::ArrowArray, ptars::ffi::ArrowSchema) {
    let field = ArrowField::new(PlSmallStr::EMPTY, array.dtype().clone(), true);
    let array = ffi::export_array_to_c(array);
    // SAFETY: `#[repr(C)]` structs of the same specification, checked above.
    // The transmute moves ownership, so the release callback runs once.
    let mut array = unsafe { transmute::<ffi::ArrowArray, ptars::ffi::ArrowArray>(array) };
    let schema = export_field(&field);
    // SAFETY: both were just exported from the same array.
    unsafe { remove_null_buffers(&mut array, &schema) };
    (array, schema)
}

/// Polars exports arrays of type `Null` with one buffer. The specification says
/// none, and arrow-rs rejects them. The buffer itself is owned by the private data
/// of the array, so it is still released.
///
/// # Safety
/// `array` and `schema` must be valid and describe the same data.
unsafe fn remove_null_buffers(
    array: &mut ptars::ffi::ArrowArray,
    schema: &ptars::ffi::ArrowSchema,
) {
    if CStr::from_ptr(schema.format) == c"n" {
        array.n_buffers = 0;
    }
    for i in 0..array.n_children as usize {
        remove_null_buffers(&mut **array.children.add(i), &**schema.children.add(i));
    }
}

pub fn export_field(field: &ArrowField) -> ptars::ffi::ArrowSchema {
    let schema = ffi::export_field_to_c(field);
    // SAFETY: see `export_array`.
    unsafe { transmute::<ffi::ArrowSchema, ptars::ffi::ArrowSchema>(schema) }
}

pub fn import_array(
    (array, schema): (ptars::ffi::ArrowArray, ptars::ffi::ArrowSchema),
) -> PolarsResult<Box<dyn Array>> {
    let field = import_field(schema)?;
    // SAFETY: see `export_array`, and ptars exports valid arrays.
    unsafe {
        let array = transmute::<ptars::ffi::ArrowArray, ffi::ArrowArray>(array);
        ffi::import_array_from_c(array, field.dtype)
    }
}

pub fn import_field(schema: ptars::ffi::ArrowSchema) -> PolarsResult<ArrowField> {
    // SAFETY: see `export_array`, and ptars exports valid schemas.
    unsafe {
        let schema = transmute::<ptars::ffi::ArrowSchema, ffi::ArrowSchema>(schema);
        ffi::import_field_from_c(&schema)
    }
}
