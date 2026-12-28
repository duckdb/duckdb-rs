use std::marker::PhantomData;

use super::{TableFunctionCallbacks, info::table_input_accessors, scan_state::ScanState};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
};

/// What [`TableFunctionCallbacks::init_global_state`] and
/// [`TableFunctionCallbacks::max_threads`] work with, valid for the callback.
#[derive(Debug)]
pub struct TableInitGlobalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableInitGlobalInput,
    bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
    columns = (
        ffi::duckdb_v2_data_source_init_global_get_column_count,
        ffi::duckdb_v2_data_source_init_global_get_column_index
    ),
);

pub(super) fn init_global_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;
    let input = || TableInitGlobalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let global_state = T::init_global_state(user_data, context, input())?;
    let max_threads = T::max_threads(user_data, context, input(), global_state.as_ref())?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_global_state,
        info,
        &mut into_opaque(ScanState::new(global_state))
    )?;

    if let Some(max_threads) = max_threads {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_max_threads,
            info,
            max_threads.get() as u64
        )?;
    }

    Ok(())
}
