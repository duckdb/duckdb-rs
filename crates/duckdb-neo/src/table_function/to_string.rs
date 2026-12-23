use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call, ffi,
};

/// Describes a table function's scan in query plans, e.g. for `EXPLAIN` and the profiler.
///
/// Enable the callback with [`TableFunctionBuilder::with_to_string`]. The plan then shows the
/// reported pairs instead of the function name. It may run more than once per bind, so only
/// report what bind determined. With profiling it also runs during execution, concurrently
/// per worker thread, and an error there fails the query.
pub trait TableToStringCallbacks: TableFunctionCallbacks {
    /// **To string:** report key-value pairs through [`TableToStringInput::set`], in display order.
    fn table_to_string(&self, input: TableToStringInput<'_, Self>) -> Result<()>;
}

/// What [`TableToStringCallbacks::table_to_string`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableToStringInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_to_string_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableToStringInput,
    bind_data = ffi::duckdb_v2_table_function_to_string_get_bind_data,
);

impl<T: ?Sized> TableToStringInput<'_, T> {
    /// Report a pair the plan shows for the scan; setting a key again replaces its value in place.
    /// Fails for an empty key.
    pub fn set(&self, key: &str, value: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_to_string_set,
            self.info,
            key.as_ptr().cast(),
            key.len() as u64,
            value.as_ptr().cast(),
            value.len() as u64
        )
    }
}

impl<T: TableToStringCallbacks> TableFunctionBuilder<T> {
    /// Describe the scan in query plans through [`TableToStringCallbacks`].
    pub fn with_to_string(mut self) -> Self {
        self.callbacks.to_string = callback_trampoline! {
            T = TableToStringCallbacks,
            context = none,
            args = (info: ffi::duckdb_v2_table_function_to_string_info_handle),
            exec = to_string_callback,
        };
        self
    }
}

fn to_string_callback<T: TableToStringCallbacks>(
    info: ffi::duckdb_v2_table_function_to_string_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_to_string_get_user_data, info)?;
    let input = TableToStringInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    T::table_to_string(user_data, input)
}
