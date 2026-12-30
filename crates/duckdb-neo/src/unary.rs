//! The machinery the row-wise function APIs share: reading one argument and writing one result, with
//! their types validated once per call site, for [`UnaryAggregate`](crate::aggregate::UnaryAggregate)
//! and [`UnaryScalarCallbacks`](crate::scalar::UnaryScalarCallbacks).

use std::{
    ptr::NonNull,
    sync::atomic::{AtomicBool, AtomicU32, Ordering},
};

use crate::{
    Result, check_api_call, ffi,
    vector::{
        Access, CONSTANT_SELECTION_LEN, NativeElement, StorageKind, Vector, WithReader, WithWriter, storage_kind,
        vector_len,
    },
};

/// What earlier calls learned about a call site, whose argument and result types never change.
#[derive(Debug, Default)]
pub(crate) struct CallSite {
    /// Bit `i` is set once argument `i` was validated as its input type.
    inputs: AtomicU32,
    /// The result was validated as the output type.
    output: AtomicBool,
    /// Bit `i` is set once argument `i` needed flattening, so its storage kind is asked for first.
    flattens: AtomicU32,
}

impl CallSite {
    fn has(bits: &AtomicU32, index: usize) -> bool {
        bits.load(Ordering::Relaxed) & (1 << index) != 0
    }

    fn set(bits: &AtomicU32, index: usize) {
        bits.fetch_or(1 << index, Ordering::Relaxed);
    }
}

/// Read argument `index`, `handle`, holding `rows` rows, as `T`, validating it on the first call of its
/// call site.
///
/// # Safety
/// The handle must be a live argument of the current callback holding `rows` rows, `index` must be
/// below 32, and `site` must belong to its call site.
#[inline(always)]
pub(crate) unsafe fn read_argument<T: WithReader>(
    handle: ffi::duckdb_v2_vector_handle,
    index: usize,
    rows: usize,
    site: Option<&CallSite>,
    f: impl FnOnce(&T::Reader<'_>) -> Result<()>,
) -> Result<()> {
    let checked = site.filter(|site| CallSite::has(&site.inputs, index));
    if let Some(site) = checked.filter(|site| !T::HAS_CHILDREN && !CallSite::has(&site.flattens, index)) {
        // Leaf arguments that never need flattening are read without asking for their storage kind.
        match check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET) {
            Ok(view) => {
                let kind = match view.sel.is_null() {
                    true => StorageKind::Flat,
                    // A constant reads through DuckDB's zero selection like a dictionary, as far as it reaches.
                    false if rows <= CONSTANT_SELECTION_LEN => StorageKind::Dictionary,
                    false => storage_kind(handle)?,
                };
                // SAFETY: an earlier call validated the argument of this call site, whose type never changes.
                let input = unsafe { Vector::<T>::from_validated_handle(handle, Access::Exclusive, kind, rows) };
                // SAFETY: the view is current, and `kind` reads it like its own storage kind.
                return f(&unsafe { T::row_reader_from_view(&input, view)? });
            }
            Err(error) if storage_kind(handle)? != StorageKind::Other => return Err(error),
            Err(_) => CallSite::set(&site.flattens, index),
        }
    }

    let input = match checked {
        // SAFETY: as above.
        Some(_) => unsafe {
            Vector::<T>::from_validated_handle(handle, Access::Exclusive, storage_kind(handle)?, rows)
        },
        None => {
            // SAFETY: the caller guarantees the argument holds `rows` rows.
            let input = unsafe { Vector::from_known_handle(&handle, Access::Exclusive, Some(rows), None)? };
            site.inspect(|site| CallSite::set(&site.inputs, index));
            input
        }
    };
    with_reader(input, rows, f)
}

/// Write rows `..end` of result `handle` as `T` through `f`, validating it on the first call of its call site.
///
/// Like DuckDB's own functions, leaf results are written in place regardless of their size: DuckDB sets
/// it after the callback. Nested writers check rows against their children's sizes, so nested results
/// are resized to cover `end`, and their `LIST` and `MAP` rows append after the elements earlier calls
/// left in the children.
///
/// # Safety
/// The handle must be the live result of the current callback, which DuckDB allocated for `end` rows,
/// and `site` must belong to its call site.
#[inline(always)]
pub(crate) unsafe fn write_result<T: WithWriter>(
    handle: ffi::duckdb_v2_vector_handle,
    end: usize,
    site: Option<&CallSite>,
    f: impl FnOnce(T::Writer<'_>) -> Result<()>,
) -> Result<()> {
    let checked = site.is_some_and(|site| site.output.load(Ordering::Relaxed));
    let view = flat_view(handle)?;

    if !T::HAS_CHILDREN {
        let mut result = match checked {
            // SAFETY: an earlier call validated the result of this call site; its storage covers `end` rows.
            true => unsafe { Vector::<T>::from_validated_handle(handle, Access::Writable, StorageKind::Flat, end) },
            false => {
                // SAFETY: as above.
                let result = unsafe { Vector::from_known_handle(&handle, Access::Writable, Some(end), None)? };
                site.inspect(|site| site.output.store(true, Ordering::Relaxed));
                result
            }
        };
        // SAFETY: `result` is flat writable output, and nothing changed it since `view` was taken.
        return f(unsafe { T::row_writer_from_view(NonNull::from(&mut result), view)? });
    }

    let mut result = match checked {
        // SAFETY: as above; the result is flat since `flat_view`.
        true => unsafe {
            Vector::<T>::from_validated_handle(handle, Access::Writable, StorageKind::Flat, vector_len(handle)?)
        },
        false => {
            // SAFETY: the result is a live vector of this callback.
            let result = unsafe { Vector::from_known_handle(&handle, Access::Writable, None, None)? };
            site.inspect(|site| site.output.store(true, Ordering::Relaxed));
            result
        }
    };
    if result.len() < end {
        result.set_size(end)?;
    }
    // SAFETY: `result` is exclusively borrowed writable output, validated as `T`.
    f(unsafe { T::row_writer_appending(NonNull::from(&mut result))? })
}

/// Read `input` through its row reader, flattening storage readers cannot read, at any depth.
#[inline(always)]
pub(crate) fn with_reader<T: WithReader>(
    mut input: Vector<'_, T>,
    rows: usize,
    f: impl FnOnce(&T::Reader<'_>) -> Result<()>,
) -> Result<()> {
    if input.storage_kind() == StorageKind::Other {
        input.flatten()?;
        // SAFETY: flattening keeps the argument's rows.
        input = unsafe { input.with_len_unchecked(rows) };
    }
    if T::HAS_CHILDREN {
        if let Ok(reader) = T::row_reader(&input) {
            return f(&reader);
        }
        flatten_descendants(&mut input)?;
    }
    f(&T::row_reader(&input)?)
}

#[cold]
#[inline(never)]
fn flatten_descendants<T: NativeElement>(vector: &mut Vector<'_, T>) -> Result<()> {
    if let Some(children) = vector.children_collection_mut() {
        for child in children.cached_iter_mut()? {
            child.flatten()?;
            flatten_descendants(child)?;
        }
    }
    Ok(())
}

/// Return the view of a result vector, flattened first if needed, as DuckDB's own functions do.
#[inline(always)]
pub(crate) fn flat_view(handle: ffi::duckdb_v2_vector_handle) -> Result<ffi::duckdb_v2_vector_view> {
    match check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET) {
        Ok(view) if view.sel.is_null() => Ok(view),
        _ => flatten_view(handle),
    }
}

#[cold]
#[inline(never)]
fn flatten_view(handle: ffi::duckdb_v2_vector_handle) -> Result<ffi::duckdb_v2_vector_view> {
    check_api_call!(ffi::duckdb_v2_vector_flatten, handle)?;
    let view = check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET)?;
    debug_assert!(view.sel.is_null());
    Ok(view)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
