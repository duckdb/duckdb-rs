use std::{ffi::c_void, marker::PhantomData};

use super::{TableFunctionCallbacks, info::table_input_accessors, scan_state::ScanState};
use crate::{
    Result,
    builder_helpers::{CallbackData, callback_trampoline, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    data_chunk::DataChunk,
    ffi,
};

/// What [`TableFunctionCallbacks::exec`] works with, valid for the callback.
///
/// With projection pushdown enabled, the columns here are the subset of
/// declared columns the query actually uses.
#[derive(Debug)]
pub struct TableExecInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_exec_info_handle,
    // Invariant, so that a task cannot borrow anything shorter-lived than the scan's states.
    lifetime: PhantomData<fn(&'a ()) -> &'a ()>,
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

impl<'a, T: ?Sized> TableExecInput<'a, T> {
    /// Add a task to run before the next [`TableFunctionCallbacks::exec`] call; `exec` must then
    /// return [`Blocked`](super::DataSourceResult::Blocked). The task can borrow the bind data and global state.
    pub fn add_task<F>(&self, task: F) -> Result<()>
    where
        F: FnOnce() -> Result<()> + Send + 'a,
    {
        // DuckDB takes the task over even when the call fails, and keeps the scan's states alive until it is destroyed.
        check_api_call!(
            ffi::duckdb_v2_data_source_exec_add_task,
            self.info,
            callback_trampoline! {
                F = FnOnce() -> Result<()>,
                context = none,
                args = (task: *mut c_void),
                exec = run_task,
            },
            &mut into_opaque(Some(task))
        )
    }
}

fn run_task<F: FnOnce() -> Result<()>>(task: *mut c_void) -> Result<()> {
    // SAFETY: `add_task` stored an `Option<F>`, which DuckDB passes to one thread at a time.
    let task = unsafe { <&mut Option<F>>::from_ptr(task, "task")? };
    task.take().map_or(Ok(()), |task| task())
}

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
    let result = T::exec(user_data, context, input, local_state, &mut output)?;

    check_api_call!(ffi::duckdb_v2_data_source_exec_set_result, info, result.into())
}
