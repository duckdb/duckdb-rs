use std::marker::PhantomData;

use super::{TableFunctionCallbacks, info::table_input_accessors, scan_state::ScanState};
use crate::{
    Result, builder_helpers::get_callback_data, check_api_call, connection::Context, data_chunk::DataChunk, ffi,
};

/// What [`TableFunctionCallbacks::exec`] works with, valid for the callback.
///
/// With projection pushdown enabled, the columns here are the subset of
/// declared columns the query actually uses.
#[derive(Debug)]
pub struct TableExecInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_exec_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableExecInput,
    bind_data = ffi::duckdb_v2_data_source_exec_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_exec_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_exec_get_column_count,
        ffi::duckdb_v2_data_source_exec_get_column_index
    ),
);

pub(super) fn exec_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_exec_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_exec_get_local_state,
        info
    )?;

    let scan = get_callback_data!(
        &ScanState<T::GlobalState>,
        ffi::duckdb_v2_data_source_exec_get_global_state,
        info
    )?;

    let mut output = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_data_source_exec_get_output_chunk, info, RET)?,
        true,
    )?;
    // SAFETY: every output chunk of one scan has the same columns.
    unsafe { output.set_type_ids(scan.column_type_ids(&output)?) };

    let input = TableExecInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::exec(user_data, context, input, local_state, &mut output)
}
