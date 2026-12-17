use core::ffi::c_void;

use super::{DataSourceCallbacks, info::scan_input, scan_state::ScanState};
use crate::{
    Result,
    builder_helpers::{CallbackData, callback_trampoline, ffi_enum_redeclaration, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    data_chunk::DataChunk,
    ffi,
};

scan_input! {
    /// What [`DataSourceCallbacks::exec`] works with, valid for the callback.
    ///
    /// With projection pushdown enabled, the columns here are the subset of
    /// declared columns the query actually uses.
    pub struct DataSourceExecInput<'a, T>(ffi::duckdb_v2_data_source_exec_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_exec_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_exec_get_global_state,
        columns = (
            ffi::duckdb_v2_data_source_exec_get_column_count,
            ffi::duckdb_v2_data_source_exec_get_column_index
        ),
    }
}

impl<'a, T: ?Sized> DataSourceExecInput<'a, T> {
    /// Add a task to run before the next [`DataSourceCallbacks::exec`] call; `exec` must then
    /// return [`Blocked`](DataSourceResult::Blocked). The task can borrow the bind data and global state.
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

ffi_enum_redeclaration! {
    /// What a [`DataSourceCallbacks::exec`] call leaves the scan in on its thread.
    ///
    /// DuckDB fails the query when the result does not fit the output chunk.
    pub enum DataSourceResult <- ffi::DUCKDB_V2_DATA_SOURCE_RESULT {
        /// The scan goes on after a chunk with rows, and is finished after an empty one.
        Implicit = DUCKDB_V2_DATA_SOURCE_RESULT_IMPLICIT,
        /// The scan goes on. The chunk must have rows.
        More = DUCKDB_V2_DATA_SOURCE_RESULT_HAVE_MORE_OUTPUT,
        /// The scan is finished on this thread. The chunk must be empty.
        Finished = DUCKDB_V2_DATA_SOURCE_RESULT_FINISHED,
        /// The scan goes on once the tasks from [`DataSourceExecInput::add_task`] have run.
        /// The chunk must be empty, and at least one task added.
        Blocked = DUCKDB_V2_DATA_SOURCE_RESULT_BLOCKED,
    }
}

fn run_task<F: FnOnce() -> Result<()>>(task: *mut c_void) -> Result<()> {
    // SAFETY: `add_task` stored an `Option<F>`, which DuckDB passes to one thread at a time.
    let task = unsafe { <&mut Option<F>>::from_ptr(task, "task")? };
    task.take().map_or(Ok(()), |task| task())
}

pub(super) fn exec_callback<T: DataSourceCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_exec_get_user_data, info)?;
    let local_state = get_callback_data!(
        &mut T::LocalState,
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
    if let Some(type_ids) = scan.column_type_ids(&output)? {
        // SAFETY: every output chunk of one scan has the same columns.
        unsafe { output.set_type_ids(type_ids) };
    }

    let input = DataSourceExecInput::new(info);
    let result = T::exec(user_data, context, input, local_state, &mut output)?;

    check_api_call!(ffi::duckdb_v2_data_source_exec_set_result, info, result.into())
}
