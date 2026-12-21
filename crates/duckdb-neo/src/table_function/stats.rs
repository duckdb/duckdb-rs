use std::marker::PhantomData;

use super::{OperatorTableFunctionBuilder, TableBindCallbacks, TableFunctionBuilder, TableFunctionCallbacks};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    operator::OperatorCallbacks,
    raw::FromRaw,
    stats::Stats,
};

/// Narrows the statistics of a table function's columns during query optimization.
///
/// Enable the callback with [`TableFunctionBuilder::with_stats`] or
/// [`OperatorTableFunctionBuilder::with_stats`]; it is ignored,
/// and never registered, without it. DuckDB calls it for each declared column the
/// query reads, possibly more than once per column.
///
/// The column statistics start out unknown. Narrowing them is a guarantee DuckDB
/// uses to simplify the query: output that breaks it produces wrong query results.
pub trait TableStatsCallbacks: TableBindCallbacks {
    /// **Stats:** narrow `stats` for the declared column at [`TableStatsInput::column_index`].
    fn stats(&self, context: &Context, input: TableStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()>;
}

/// What [`TableStatsCallbacks::stats`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableStatsInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_stats_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableStatsInput,
    bind_data = ffi::duckdb_v2_table_function_stats_get_bind_data,
);

impl<'a, T: ?Sized> TableStatsInput<'a, T> {
    /// The index of the column the statistics describe, in declaration order.
    pub fn column_index(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_table_function_stats_get_column_index, self.info, RET).map(|x| x as usize)
    }
}

fn stats_callback<T: TableStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_stats_get_user_data, info)?;

    let mut stats = check_api_call!(ffi::duckdb_v2_table_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let input = TableStatsInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::stats(user_data, context, input, &mut stats)
}

fn stats_trampoline<T: TableStatsCallbacks>() -> ffi::duckdb_v2_table_function_stats_callback_fn {
    callback_trampoline! {
        T = TableStatsCallbacks,
        args = (info: ffi::duckdb_v2_table_function_stats_info_handle),
        exec = stats_callback,
    }
}

impl<T: TableStatsCallbacks + TableFunctionCallbacks> TableFunctionBuilder<T> {
    /// Enable [`TableStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.common.stats_callback = stats_trampoline::<T>();
        self
    }
}

impl<T: TableStatsCallbacks, O: OperatorCallbacks<BindData = T::BindData>> OperatorTableFunctionBuilder<T, O> {
    /// Enable [`TableStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.common.stats_callback = stats_trampoline::<T>();
        self
    }
}
