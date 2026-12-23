use std::marker::PhantomData;

use super::{TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

/// What [`TableFunctionCallbacks::init_local_state`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableInitLocalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableInitLocalInput,
    bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_init_local_get_column_count,
        ffi::duckdb_v2_data_source_init_local_get_column_index
    ),
);

pub(super) fn init_local_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_local_get_user_data, info)?;
    let input = TableInitLocalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    if let Some(local_state) = T::init_local_state(user_data, context, input)? {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_local_set_local_state,
            info,
            &mut into_opaque(local_state)
        )?;
    }

    Ok(())
}
