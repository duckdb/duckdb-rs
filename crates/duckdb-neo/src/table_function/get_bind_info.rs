use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    raw::RawExt,
    value::Value,
};

/// Reports column identifiers and reader metadata for a bound table function.
///
/// Implement this for single-file readers wrapped by a
/// [`MultiFileFunctionBuilder`](crate::multi_file::MultiFileFunctionBuilder).
/// The wrapper requests this information for each file it binds, matches columns
/// by the reported identifiers (so field IDs can identify renamed columns), and
/// exposes the options as per-file reader metadata. The callback is only registered
/// when [`TableFunctionBuilder::with_get_bind_info`] is called.
pub trait TableGetBindInfoCallbacks: TableFunctionCallbacks {
    /// **Bind info:** report column identifiers and reader metadata through `input`.
    /// May run multiple times per bind; report only information established by [`bind`](TableFunctionCallbacks::bind).
    fn bind_info(&self, context: &Context, input: TableGetBindInfoInput<'_, Self>) -> Result<()>;
}

/// What [`TableGetBindInfoCallbacks::bind_info`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableGetBindInfoInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_get_bind_info_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableGetBindInfoInput,
    bind_data = ffi::duckdb_v2_table_function_get_bind_info_get_bind_data,
);

impl<'a, T: ?Sized> TableGetBindInfoInput<'a, T> {
    /// Assign an `INTEGER` field ID or `VARCHAR` name to a result column or nested field.
    ///
    /// `child_indexes` identifies the nested field: a `STRUCT` field index or `0`
    /// for `LIST` elements at each level. An empty path identifies the column itself.
    pub fn set_column_identifier(&self, col_index: usize, child_indexes: &[u64], identifier: &Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_get_bind_info_set_column_identifier,
            self.info,
            col_index as u64,
            child_indexes.as_ptr(),
            child_indexes.len() as u64,
            identifier.raw()
        )
    }

    /// Set a reader metadata option, replacing any existing value for the key.
    /// Multi-file functions expose these options as per-file reader metadata.
    pub fn set_option(&self, key: impl AsRef<str>, value: &Value) -> Result<()> {
        let str = key.as_ref();
        check_api_call!(
            ffi::duckdb_v2_table_function_get_bind_info_set_option,
            self.info,
            str.as_ptr().cast(),
            str.len() as u64,
            value.raw()
        )
    }
}

impl<T: TableGetBindInfoCallbacks> TableFunctionBuilder<T> {
    /// Enable column identifiers and reader metadata through [`TableGetBindInfoCallbacks`].
    /// Without this callback, multi-file readers match columns by name only.
    pub fn with_get_bind_info(mut self) -> Self {
        self.callbacks.get_bind_info = callback_trampoline! {
            T = TableGetBindInfoCallbacks,
            args = (info: ffi::duckdb_v2_table_function_get_bind_info_info_handle),
            exec = get_bind_info_callback,
        };
        self
    }
}

fn get_bind_info_callback<T: TableGetBindInfoCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_get_bind_info_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_get_bind_info_get_user_data, info)?;
    let input = TableGetBindInfoInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    T::bind_info(user_data, context, input)
}
