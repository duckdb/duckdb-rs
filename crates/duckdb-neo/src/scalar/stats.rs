use core::marker::PhantomData;

use super::{ScalarCallbacks, ScalarFunctionBuilder};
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

/// Narrows the statistics of a scalar function's result during query optimization.
///
/// Enable the callback with [`ScalarFunctionBuilder::with_stats`]; it is ignored,
/// and never registered, without it. DuckDB calls it for each bound call site, but
/// skips it when it can evaluate the call instead, such as when every argument is
/// a constant.
///
/// The result statistics start out unknown. Narrowing them is a guarantee DuckDB
/// uses to simplify the query: a result that breaks it produces wrong query results.
pub trait ScalarStatsCallbacks: ScalarCallbacks {
    /// **Stats:** narrow the result `stats` using [`ScalarStatsInput::argument_stats`].
    fn stats(&self, context: &Context, input: ScalarStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()>;
}

/// What [`ScalarStatsCallbacks::stats`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarStatsInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarStatsInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_scalar_function_stats_get_bind_data,
            self.info
        )
        .map(|bound| bound.map(|bound| &bound.data))
    }

    /// The sizes of the four parts of the argument list.
    pub fn argument_counts(&self) -> Result<ArgumentCounts> {
        ArgumentCounts::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_stats_get_arg_count,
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
            ffi::duckdb_v2_scalar_function_stats_get_arg_stats,
            self.info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns, which `'a` cannot outlive.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    }

    /// Replace the result statistics with the bounds of the declared monotonicity, discarding earlier narrowing.
    /// Returns `false`, changing nothing, if an argument is unbounded, its monotonicity unknown, or a bound gives NULL.
    pub fn propagate_monotone_bounds(&self) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_stats_propagate_monotone_bounds,
            self.info,
            RET
        )
    }
}

impl<T: ScalarStatsCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.callbacks.stats = callback_trampoline! {
            T = ScalarStatsCallbacks,
            args = (info: ffi::duckdb_v2_scalar_function_stats_info_handle),
            exec = stats_callback,
        };
        self
    }
}

fn stats_callback<T: ScalarStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_stats_get_user_data, info)?;

    let mut stats = check_api_call!(ffi::duckdb_v2_scalar_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let input = ScalarStatsInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::stats(user_data, context, input, &mut stats)
}
