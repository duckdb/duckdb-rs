use core::marker::PhantomData;

use super::{CopyToBuilder, CopyToFunctionCallbacks, info::copy_input};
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
/// Enable the callback with [`CopyToBuilder::with_statistics`]; it is
/// ignored, and never registered, without it.
pub trait CopyToStatisticsCallbacks: CopyToFunctionCallbacks {
    /// **Statistics:** describe one written file through `output`.
    ///
    /// Runs once per output file, after [`CopyToFunctionCallbacks::finalize`]
    /// for that file, and only when the statement asks for `RETURN_STATS`.
    fn statistics(
        &self,
        context: &Context,
        input: CopyToStatisticsInput<'_, Self>,
        output: CopyToStatisticsOutput<'_>,
    ) -> Result<()>;
}

copy_input! {
    /// What [`CopyToStatisticsCallbacks::statistics`] works with, valid for the callback.
    CopyToStatisticsInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_statistics_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_statistics_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_statistics_get_init_data,
    }
}

/// Where [`CopyToStatisticsCallbacks::statistics`] reports a file's statistics, valid for the callback.
///
/// Every statistic is optional, and setting one again replaces it.
#[derive(Debug)]
pub struct CopyToStatisticsOutput<'a> {
    info: ffi::duckdb_v2_copy_to_statistics_info_handle,
    lifetime: PhantomData<&'a ()>,
}

impl CopyToStatisticsOutput<'_> {
    /// Report the number of rows written to the file; `0` when not set.
    pub fn set_row_count(&self, row_count: usize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_to_statistics_set_row_count,
            self.info,
            row_count as u64
        )
    }

    /// Report the size of the file in bytes; `0` when not set.
    pub fn set_file_size(&self, file_size: usize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_to_statistics_set_file_size,
            self.info,
            file_size as u64
        )
    }

    /// Report the size of the file's footer in bytes; `NULL` when not set.
    pub fn set_footer_size(&self, footer_size: usize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_to_statistics_set_footer_size,
            self.info,
            footer_size as u64
        )
    }

    /// Report a format-specific entry of the `extra_info` map, e.g. a row group count.
    pub fn set_extra_info(&self, name: &str, value: u64) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_to_statistics_set_extra_info,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64,
            value
        )
    }
}

impl<T: CopyToStatisticsCallbacks> CopyToBuilder<T> {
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

fn statistics_callback<T: CopyToStatisticsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_statistics_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let output = CopyToStatisticsOutput {
        info,
        lifetime: PhantomData,
    };

    T::statistics(user_data, context, CopyToStatisticsInput::new(info), output)
}
