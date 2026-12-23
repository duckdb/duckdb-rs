use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    expression::Expression,
    ffi,
};

/// Applies query filters inside a table function.
///
/// Implement this for table functions that can evaluate some of the query's
/// filters while scanning, for instance by skipping files, row groups, or rows
/// that cannot match. Enable the callback with
/// [`TableFunctionBuilder::with_filter_pushdown`]; it is ignored, and never
/// registered, without it.
pub trait TableFilterPushdownCallbacks: TableFunctionCallbacks {
    /// Claim filters with [`TableFilterPushdownInput::accept_pushdown`]; every emitted row must
    /// satisfy them. Recording accepted filters in shared `BindData` requires interior mutability.
    fn pushdown_filter(&self, context: &Context, input: TableFilterPushdownInput<'_, Self>) -> Result<()>;
}

/// What [`TableFilterPushdownCallbacks::pushdown_filter`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableFilterPushdownInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_filter_pushdown_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableFilterPushdownInput,
    bind_data = ffi::duckdb_v2_table_function_filter_pushdown_get_bind_data,
    columns = (
        ffi::duckdb_v2_table_function_filter_pushdown_get_column_count,
        ffi::duckdb_v2_table_function_filter_pushdown_get_column_index
    ),
);

impl<'a, T: ?Sized> TableFilterPushdownInput<'a, T> {
    /// Return the number of filter predicates offered for pushdown, combined with `AND`.
    pub fn filter_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_filter_pushdown_get_filter_count,
            self.info,
            RET
        )
        .map(|value| value as usize)
    }

    /// Borrow the bound boolean filter expression at `index` for the duration of the callback.
    pub fn filter(&self, index: usize) -> Result<Expression<'a>> {
        check_api_call!(
            ffi::duckdb_v2_table_function_filter_pushdown_get_filter,
            self.info,
            index as u64,
            RET
        )
        .map(|expression_handle| Expression {
            handle: expression_handle,
            _marker: PhantomData,
        })
    }

    /// Accept responsibility for applying the filter at `index` in the table function.
    ///
    /// DuckDB stops applying accepted filters, so every emitted row must satisfy
    /// them. Unaccepted filters remain enforced by DuckDB.
    pub fn accept_pushdown(&self, index: usize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_filter_pushdown_accept,
            self.info,
            index as u64
        )
    }
}

impl<T: TableFilterPushdownCallbacks> TableFunctionBuilder<T> {
    /// Claim filters in the scan, enabling [`TableFilterPushdownCallbacks`].
    ///
    /// Without this DuckDB never offers the function its filters and applies
    /// all of them itself.
    pub fn with_filter_pushdown(mut self) -> Self {
        self.callbacks.filter_pushdown = callback_trampoline! {
            T = TableFilterPushdownCallbacks,
            args = (info: ffi::duckdb_v2_table_function_filter_pushdown_info_handle),
            exec = filter_pushdown_callback,
        };
        self
    }
}

fn filter_pushdown_callback<T: TableFilterPushdownCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_filter_pushdown_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_filter_pushdown_get_user_data, info)?;
    let input = TableFilterPushdownInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    T::pushdown_filter(user_data, context, input)
}
