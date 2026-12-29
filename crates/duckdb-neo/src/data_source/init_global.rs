use super::{DataSourceCallbacks, info::scan_input, scan_state::ScanState};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

scan_input! {
    /// What [`DataSourceCallbacks::init_global`] and [`DataSourceCallbacks::max_threads`] work with,
    /// valid for the callback.
    pub struct DataSourceInitGlobalInput<'a, T>(ffi::duckdb_v2_data_source_init_global_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
        columns = (
            ffi::duckdb_v2_data_source_init_global_get_column_count,
            ffi::duckdb_v2_data_source_init_global_get_column_index
        ),
    }
}

pub(super) fn init_global_callback<T: DataSourceCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;
    let global_state = T::init_global(user_data, context, DataSourceInitGlobalInput::new(info))?;
    let max_threads = T::max_threads(user_data, context, DataSourceInitGlobalInput::new(info), &global_state)?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_max_threads,
        info,
        max_threads.get() as u64
    )?;
    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_global_state,
        info,
        &mut into_opaque(ScanState::new(global_state))
    )
}
