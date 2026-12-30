use core::marker::PhantomData;

use super::{AggregateCallbacks, States, bound_data, states::state_slice};
use crate::{Result, bound::Bound, builder_helpers::get_callback_data, check_api_call, ffi};

/// What [`AggregateCallbacks::combine`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateCombineInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_combine_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateCombineInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_combine_get_bind_data,
            self.info
        ))
    }
}

pub(super) fn combine_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_combine_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_combine_get_user_data, info)?;

    let count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_state_count, info, RET)?;

    let source_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_sources, info, RET)?;

    let target_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_targets, info, RET)?;

    // SAFETY: DuckDB supplies count source state pointers valid for this callback.
    let source_slice: &[*mut T::StateItem] =
        unsafe { state_slice(source_ptr as *const *mut T::StateItem, count as usize) };

    // SAFETY: initialized source states are lent exclusively and are disjoint from targets.
    let source: States<'_, T::StateItem> = unsafe { States::new(source_slice) };

    // SAFETY: DuckDB supplies count target state pointers valid for this callback.
    let target_slice: &[*mut T::StateItem] =
        unsafe { state_slice(target_ptr as *const *mut T::StateItem, count as usize) };

    // SAFETY: initialized target states are lent exclusively and are disjoint from sources.
    let target: States<'_, T::StateItem> = unsafe { States::new(target_slice) };

    let input = AggregateCombineInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::combine(user_data, input, &source, target)
}
