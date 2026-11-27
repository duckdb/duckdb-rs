use core::marker::PhantomData;

use super::{CopyFunctionBuilder, CopyToFunctionCallbacks, to::CopyFunctionBindData};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// Reports the statistics of each file a `COPY ... TO` format writes.
///
/// Implement this for formats that can describe the files they write, which
/// `COPY ... TO` returns when the statement asks for them with `RETURN_STATS`.
/// Enable the callback with [`CopyFunctionBuilder::with_statistics`]; it is
/// ignored, and never registered, without it.
pub trait CopyToStatisticsCallbacks: CopyToFunctionCallbacks {
    /// **Statistics:** describe one written file.
    ///
    /// Runs once per output file, after [`CopyToFunctionCallbacks::finalize`]
    /// for that file, and only when the statement asks for `RETURN_STATS`.
    fn statistics(&self, context: &Context, input: CopyToStatisticsInput<'_, Self>) -> Result<CopyToStatistics>;
}

copy_input! {
    /// What [`CopyToStatisticsCallbacks::statistics`] works with, valid for the callback.
    CopyToStatisticsInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_statistics_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_statistics_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_statistics_get_init_data,
    }
}

fn statistics_callback<T: CopyToStatisticsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_statistics_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let statistics = T::statistics(user_data, context, CopyToStatisticsInput::new(info))?;

    if let Some(file_size) = statistics.file_size {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, file_size as u64)?;
    }
    if let Some(row_count) = statistics.row_count {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_row_count, info, row_count as u64)?;
    }
    Ok(())
}

impl<T: CopyToStatisticsCallbacks> CopyFunctionBuilder<T> {
    /// Report the statistics of each written file through [`CopyToStatisticsCallbacks`].
    ///
    /// Without this DuckDB rejects `COPY ... TO` statements that ask for `RETURN_STATS`.
    pub fn with_statistics(mut self) -> Self {
        self.statistics_callback = callback_trampoline! {
            T = CopyToStatisticsCallbacks,
            args = (info: ffi::duckdb_v2_copy_to_statistics_info_handle),
            exec = statistics_callback,
        };
        self
    }
}

/// Statistics of one written file, returned by `COPY ... TO` with `RETURN_STATS`.
///
/// DuckDB reports `0` for a value left as `None`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyToStatistics {
    /// The number of rows written to the file.
    pub row_count: Option<usize>,
    /// The size of the file in bytes.
    pub file_size: Option<usize>,
}

/// Reports the size of the file a `COPY ... TO` format is writing.
///
/// DuckDB asks for it while writing when the statement sets `FILE_SIZE_BYTES`,
/// and rotates to a new file once the size reaches that limit.
/// Enable the callback with [`CopyFunctionBuilder::with_file_size`]; without
/// it DuckDB rejects `FILE_SIZE_BYTES`.
pub trait CopyToFileSizeCallbacks: CopyToFunctionCallbacks {
    /// **File size:** return the current size in bytes of the file being written.
    fn file_size(&self, input: CopyToFileSizeInput<'_, Self>) -> Result<usize>;
}

copy_input! {
    /// What [`CopyToFileSizeCallbacks::file_size`] works with, valid for the callback.
    CopyToFileSizeInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_statistics_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_statistics_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_statistics_get_init_data,
    }
}

fn file_size_callback<T: CopyToFileSizeCallbacks>(info: ffi::duckdb_v2_copy_to_statistics_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let file_size = T::file_size(user_data, CopyToFileSizeInput::new(info))?;

    check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, file_size as u64)
}

impl<T: CopyToFileSizeCallbacks> CopyFunctionBuilder<T> {
    /// Report the size of the file being written through [`CopyToFileSizeCallbacks`].
    ///
    /// Without this DuckDB rejects `COPY ... TO` statements that set `FILE_SIZE_BYTES`.
    pub fn with_file_size(mut self) -> Self {
        self.file_size_callback = callback_trampoline! {
            T = CopyToFileSizeCallbacks,
            context = none,
            args = (info: ffi::duckdb_v2_copy_to_statistics_info_handle),
            exec = file_size_callback,
        };
        self
    }
}
