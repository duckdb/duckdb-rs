use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// What [`TableFunctionCallbacks::progress`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableProgressInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_progress_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableProgressInput,
    bind_data = ffi::duckdb_v2_data_source_progress_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_progress_get_global_state,
);

impl<T: TableFunctionCallbacks> TableFunctionBuilder<T> {
    /// Report scan progress through [`TableFunctionCallbacks::progress`].
    ///
    /// Without this DuckDB treats the function's progress as unknown.
    pub fn with_progress(mut self) -> Self {
        self.callbacks.progress = callback_trampoline! {
            T = TableFunctionCallbacks,
            args = (info: ffi::duckdb_v2_data_source_progress_info_handle),
            exec = progress_callback,
        };
        self
    }
}

fn progress_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_progress_get_user_data, info)?;
    let input = TableProgressInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    if let Some(progress) = T::progress(user_data, context, input)? {
        check_api_call!(ffi::duckdb_v2_data_source_progress_set_progress, info, progress)?
    }

    Ok(())
}
