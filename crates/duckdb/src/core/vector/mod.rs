//! Borrowed vector wrappers over [`duckdb_vector`].
//!
//! Each wrapper type carries a lifetime `'a`. When obtained via a
//! [`DataChunkHandle`][crate::core::DataChunkHandle] accessor, `'a` is
//! bound to the chunk so the wrapper cannot outlive it. When built via
//! one of the `unsafe fn from_raw` constructors (including the raw
//! `duckdb_vector` path used by the Arrow interop layer), `'a` is
//! caller-chosen and must not exceed the DuckDB vector's actual validity —
//! that path does not track liveness in the type system.

use libduckdb_sys::v1::duckdb_validity_row_is_valid;

#[cfg(feature = "vtab-arrow")]
use crate::ffi::duckdb_vector_ensure_validity_writable;
use crate::{
    Result,
    error::duckdb_failure_from_message,
    ffi::{duckdb_vector, duckdb_vector_get_validity},
};

mod array;
mod flat;
mod list;
mod r#struct;

pub use array::ArrayVector;
pub use flat::{FlatVector, Inserter};
pub use list::ListVector;
pub use r#struct::StructVector;

fn try_vector_row_is_null(ptr: duckdb_vector, row: u64, capacity: usize) -> Result<bool> {
    let row_index = usize::try_from(row)
        .map_err(|_| duckdb_failure_from_message(format!("row index {row} exceeds usize range")))?;
    if row_index >= capacity {
        return Err(duckdb_failure_from_message(format!(
            "row index {row} exceeds vector capacity {capacity}"
        )));
    }
    let valid = unsafe {
        let validity = duckdb_vector_get_validity(ptr);

        // validity can return a NULL pointer if the entire vector is valid
        if validity.is_null() {
            return Ok(false);
        }

        duckdb_validity_row_is_valid(validity, row)
    };

    Ok(!valid)
}

fn vector_row_is_null(ptr: duckdb_vector, row: u64, capacity: usize) -> bool {
    try_vector_row_is_null(ptr, row, capacity).unwrap_or_else(|err| panic!("{err}"))
}

/// Raw access to a vector's validity mask, laid out as DuckDB stores it: bit `row % 64` of
/// word `row / 64` is set when the row is not NULL.
#[cfg(feature = "vtab-arrow")]
pub(crate) trait Validity {
    /// The mask words, or `None` if DuckDB has not allocated a mask because every row is valid.
    fn validity(&self) -> Option<&[u64]>;

    /// The mask words, allocating the mask if needed.
    ///
    /// # Safety
    /// Rows marked valid must hold initialized values before DuckDB reads them.
    unsafe fn validity_mut(&mut self) -> &mut [u64];
}

/// # Safety
/// `ptr` must stay live for `'a`, and its mask must cover `capacity` rows.
#[cfg(feature = "vtab-arrow")]
unsafe fn vector_validity<'a>(ptr: duckdb_vector, capacity: usize) -> Option<&'a [u64]> {
    let words = unsafe { duckdb_vector_get_validity(ptr) };
    (!words.is_null()).then(|| unsafe { std::slice::from_raw_parts(words, capacity.div_ceil(64)) })
}

/// # Safety
/// `ptr` must stay live and unaliased for `'a`, and must hold at least `capacity` rows.
#[cfg(feature = "vtab-arrow")]
unsafe fn vector_validity_mut<'a>(ptr: duckdb_vector, capacity: usize) -> &'a mut [u64] {
    unsafe {
        duckdb_vector_ensure_validity_writable(ptr);
        std::slice::from_raw_parts_mut(duckdb_vector_get_validity(ptr), capacity.div_ceil(64))
    }
}

#[cfg(test)]
mod tests;
