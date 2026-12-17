//! The bind data of one scalar or aggregate call site, with facts its callbacks would otherwise ask
//! DuckDB on every call.
//!
//! The argument count and the argument and result types of a call site never change, so the count
//! is taken at bind time and the first execution fetches the type ids. Without `std` the type ids
//! are not cached, and each execution fetches them again.

#[cfg(feature = "std")]
use alloc::boxed::Box;
use core::ffi::c_void;
#[cfg(feature = "std")]
use std::sync::OnceLock;

use crate::{Result, data_chunk::GetArgument, ffi, logical_type::LogicalTypeID, vector::vector_type_id};

#[derive(Debug)]
pub(crate) struct Bound<B> {
    pub(crate) data: B,
    arg_count: usize,
    #[cfg(feature = "std")]
    arg_type_ids: OnceLock<Box<[LogicalTypeID]>>,
    #[cfg(feature = "std")]
    result_type_id: OnceLock<LogicalTypeID>,
}

// DuckDB compares the bind data of two call sites whose functions and arguments already match, to
// find duplicates. The rest of `Bound` follows from those, or is a cache that may be filled in one only.
impl<B: PartialEq> PartialEq for Bound<B> {
    fn eq(&self, other: &Self) -> bool {
        self.data == other.data
    }
}

impl<B> Bound<B> {
    pub(crate) fn new(data: B, arg_count: usize) -> Self {
        Self {
            data,
            arg_count,
            #[cfg(feature = "std")]
            arg_type_ids: OnceLock::new(),
            #[cfg(feature = "std")]
            result_type_id: OnceLock::new(),
        }
    }

    /// The argument count of the call site, or `fetch`ed from DuckDB without bind data.
    #[inline(always)]
    pub(crate) fn arg_count(bound: Option<&Self>, fetch: impl Fn() -> Result<usize>) -> Result<usize> {
        match bound {
            Some(bound) => {
                debug_assert_eq!(fetch().ok(), Some(bound.arg_count));
                Ok(bound.arg_count)
            }
            None => fetch(),
        }
    }

    /// The logical type ids of the arguments, read from the callback's arguments the first time.
    #[cfg(feature = "std")]
    #[inline]
    pub(crate) fn arg_type_ids(&self, info: *mut c_void, get: GetArgument) -> Result<Option<&[LogicalTypeID]>> {
        match self.arg_type_ids.get() {
            Some(type_ids) => Ok(Some(type_ids)),
            None => self.init_arg_type_ids(info, get).map(Some),
        }
    }

    /// Without a cache to borrow from, each argument vector fetches its own type id.
    #[cfg(not(feature = "std"))]
    #[inline(always)]
    pub(crate) fn arg_type_ids(&self, _info: *mut c_void, _get: GetArgument) -> Result<Option<&[LogicalTypeID]>> {
        Ok(None)
    }

    #[cfg(feature = "std")]
    #[cold]
    #[inline(never)]
    fn init_arg_type_ids(&self, info: *mut c_void, get: GetArgument) -> Result<&[LogicalTypeID]> {
        let type_ids = (0..self.arg_count)
            .map(|index| vector_type_id(get(info, index)?))
            .collect::<Result<Box<[_]>>>()?;
        Ok(self.arg_type_ids.get_or_init(|| type_ids))
    }

    /// The logical type id of the result, read from the callback's result vector the first time.
    #[inline]
    pub(crate) fn result_type_id(&self, result: ffi::duckdb_v2_vector_handle) -> Result<LogicalTypeID> {
        #[cfg(feature = "std")]
        if let Some(type_id) = self.result_type_id.get() {
            return Ok(*type_id);
        }
        self.init_result_type_id(result)
    }

    #[cfg_attr(feature = "std", cold, inline(never))]
    fn init_result_type_id(&self, result: ffi::duckdb_v2_vector_handle) -> Result<LogicalTypeID> {
        let type_id = vector_type_id(result)?;
        #[cfg(feature = "std")]
        let type_id = *self.result_type_id.get_or_init(|| type_id);
        Ok(type_id)
    }
}
