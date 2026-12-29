use super::{DataSourceCallbacks, info::scan_input};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

scan_input! {
    /// What [`DataSourceCallbacks::init_local`] works with, valid for the callback.
    pub struct DataSourceInitLocalInput<'a, T>(ffi::duckdb_v2_data_source_init_local_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
        columns = (
            ffi::duckdb_v2_data_source_init_local_get_column_count,
            ffi::duckdb_v2_data_source_init_local_get_column_index
        ),
    }
}

pub(super) fn init_local_callback<T: DataSourceCallbacks>(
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
