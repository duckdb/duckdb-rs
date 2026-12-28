use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

/// Creates the state of one scanning thread. Enable it with [`DataSourceBuilder::with_init_local`].
pub trait DataSourceInitLocalCallbacks: DataSourceCallbacks {
    /// **Initialize local:** create the state of the calling thread, once on every thread that scans.
    fn init_local(&self, context: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<Self::LocalState>;
}

scan_input! {
    /// What [`DataSourceInitLocalCallbacks::init_local`] works with, valid for the callback.
    pub struct DataSourceInitLocalInput<'a, T>(ffi::duckdb_v2_data_source_init_local_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
        columns = (
            ffi::duckdb_v2_data_source_init_local_get_column_count,
            ffi::duckdb_v2_data_source_init_local_get_column_index
        ),
    }
}

impl<T: DataSourceInitLocalCallbacks, I> DataSourceBuilder<T, I> {
    /// Create the state of each scanning thread through [`DataSourceInitLocalCallbacks`].
    ///
    /// Without this there is no local state.
    pub fn with_init_local(mut self) -> Self {
        self.callbacks.init_local = callback_trampoline! {
            T = DataSourceInitLocalCallbacks,
            args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
            exec = init_local_callback,
        };
        self
    }
}

fn init_local_callback<T: DataSourceInitLocalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_local_get_user_data, info)?;
    let local_state = T::init_local(user_data, context, DataSourceInitLocalInput::new(info))?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_local_set_local_state,
        info,
        &mut into_opaque(local_state)
    )
}
