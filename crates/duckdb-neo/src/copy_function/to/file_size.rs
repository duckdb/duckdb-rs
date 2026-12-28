use super::{CopyToBuilder, CopyToFunctionCallbacks, info::copy_input};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call, ffi,
};

/// Reports the size of the file a `COPY ... TO` format is writing.
///
/// DuckDB asks for it while writing when the statement sets `FILE_SIZE_BYTES`,
/// and rotates to a new file once the size reaches that limit.
/// Enable the callback with [`CopyToBuilder::with_file_size`]; without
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

impl<T: CopyToFileSizeCallbacks> CopyToBuilder<T> {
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

fn file_size_callback<T: CopyToFileSizeCallbacks>(info: ffi::duckdb_v2_copy_to_statistics_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let file_size = T::file_size(user_data, CopyToFileSizeInput::new(info))?;

    check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, file_size as u64)
}
