use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// Reports how far a scan is. Enable it with [`DataSourceBuilder::with_progress`].
pub trait DataSourceProgressCallbacks: DataSourceCallbacks {
    /// **Progress:** report execution progress from `0.0` to `1.0`; `None` reports `0.0`.
    fn progress(&self, context: &Context, input: DataSourceProgressInput<'_, Self>) -> Result<Option<f64>>;
}

scan_input! {
    /// What [`DataSourceProgressCallbacks::progress`] works with, valid for the callback.
    pub struct DataSourceProgressInput<'a, T>(ffi::duckdb_v2_data_source_progress_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_progress_get_bind_data,
        optional_global_state = ffi::duckdb_v2_data_source_progress_get_global_state,
    }
}

impl<T: DataSourceProgressCallbacks, I> DataSourceBuilder<T, I> {
    /// Report scan progress through [`DataSourceProgressCallbacks`].
    ///
    /// Without this DuckDB treats the progress of the scan as unknown.
    pub fn with_progress(mut self) -> Self {
        self.callbacks.progress = callback_trampoline! {
            T = DataSourceProgressCallbacks,
            args = (info: ffi::duckdb_v2_data_source_progress_info_handle),
            exec = progress_callback,
        };
        self
    }
}

fn progress_callback<T: DataSourceProgressCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_progress_get_user_data, info)?;

    if let Some(progress) = T::progress(user_data, context, DataSourceProgressInput::new(info))? {
        check_api_call!(ffi::duckdb_v2_data_source_progress_set_progress, info, progress)?
    }

    Ok(())
}
