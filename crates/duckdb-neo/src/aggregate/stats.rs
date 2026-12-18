use core::marker::PhantomData;

use super::{AggregateCallbacks, AggregateFunctionBuilder, bound_data};
use crate::{
    Result,
    bind_arguments::ArgumentCounts,
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    raw::FromRaw,
    stats::Stats,
};

/// Narrows the statistics of an aggregate function's result during query optimization.
///
/// Enable the callback with [`AggregateFunctionBuilder::with_stats`]; it is ignored,
/// and never registered, without it. DuckDB calls it for each bound call site.
///
/// The result statistics start out unknown and describe the result of every group,
/// including a group without input rows, such as an ungrouped aggregate over an
/// empty table. Narrowing them is a guarantee DuckDB uses to simplify the query:
/// a result that breaks it produces wrong query results.
pub trait AggregateStatsCallbacks: AggregateCallbacks {
    /// **Stats:** narrow the result `stats` using [`AggregateStatsInput::argument_stats`].
    fn stats(&self, context: &Context, input: AggregateStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()>;
}

/// What [`AggregateStatsCallbacks::stats`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateStatsInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_stats_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateStatsInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_stats_get_bind_data,
            self.info
        ))
    }

    /// The sizes of the four parts of the argument list.
    pub fn argument_counts(&self) -> Result<ArgumentCounts> {
        ArgumentCounts::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_stats_get_arg_count,
                self.info,
                pf,
                pv,
                nf,
                nv
            )
        })
    }

    /// The read-only statistics of the argument at `index < argument_counts()?.total()`.
    pub fn argument_stats(&self, index: usize) -> Result<Stats<'a>> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_stats_get_arg_stats,
            self.info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns, which `'a` cannot outlive.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    }
}

fn stats_callback<T: AggregateStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_aggregate_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_stats_get_user_data, info)?;

    let mut stats = check_api_call!(ffi::duckdb_v2_aggregate_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let input = AggregateStatsInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::stats(user_data, context, input, &mut stats)
}

impl<T: AggregateStatsCallbacks> AggregateFunctionBuilder<T> {
    /// Enable [`AggregateStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.stats_callback = callback_trampoline! {
            T = AggregateStatsCallbacks,
            args = (info: ffi::duckdb_v2_aggregate_function_stats_info_handle),
            exec = stats_callback,
        };
        self
    }
}
