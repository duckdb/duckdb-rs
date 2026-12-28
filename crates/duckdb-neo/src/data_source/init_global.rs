use std::num::NonZeroUsize;

use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input, scan_state::ScanState};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

/// Creates the state all threads of a scan share. Enable it with [`DataSourceBuilder::with_init_global`].
pub trait DataSourceInitGlobalCallbacks: DataSourceCallbacks {
    /// **Initialize global:** create the shared state, once per scan and before its other callbacks.
    /// [`DataSourceInitGlobalInput::set_max_threads`] lets more than one thread scan.
    fn init_global(&self, context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState>;
}

scan_input! {
    /// What [`DataSourceInitGlobalCallbacks::init_global`] works with, valid for the callback.
    pub struct DataSourceInitGlobalInput<'a, T>(ffi::duckdb_v2_data_source_init_global_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
        columns = (
            ffi::duckdb_v2_data_source_init_global_get_column_count,
            ffi::duckdb_v2_data_source_init_global_get_column_index
        ),
    }
}

impl<T: ?Sized> DataSourceInitGlobalInput<'_, T> {
    /// Allow up to `max_threads` threads to scan in parallel; the default is 1.
    pub fn set_max_threads(&self, max_threads: NonZeroUsize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_max_threads,
            self.info,
            max_threads.get() as u64
        )
    }
}

impl<T: DataSourceInitGlobalCallbacks, I> DataSourceBuilder<T, I> {
    /// Create the shared state through [`DataSourceInitGlobalCallbacks`].
    ///
    /// Without this there is no global state, and one thread scans.
    pub fn with_init_global(mut self) -> Self {
        self.init_global_callback = callback_trampoline! {
            T = DataSourceInitGlobalCallbacks,
            args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
            exec = init_global_callback,
        };
        self
    }
}

fn init_global_callback<T: DataSourceInitGlobalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;
    let global_state = T::init_global(user_data, context, DataSourceInitGlobalInput::new(info))?;

    set_scan_state::<T>(info, Some(global_state))
}

pub(super) fn init_scan_state_callback<T: DataSourceCallbacks>(
    _context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    set_scan_state::<T>(info, None)
}

fn set_scan_state<T: DataSourceCallbacks>(
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
    global_state: Option<T::GlobalState>,
) -> Result<()> {
    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_global_state,
        info,
        &mut into_opaque(ScanState::new(global_state))
    )
}
