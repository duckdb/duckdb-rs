use core::marker::PhantomData;

use super::{AggregateCallbacks, AggregateFunctionBuilder, States, bound_data, states::state_slice};
use crate::{
    Result,
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call, ffi,
};

/// Customizes how DuckDB releases an aggregate function's states.
///
/// Enable the callback with [`AggregateFunctionBuilder::with_destroy`]; it is ignored,
/// and never registered, without it. Without it, states are still dropped in place.
pub trait AggregateDestroyCallbacks: AggregateCallbacks {
    /// **Destroy:** return `Ok(true)` only after destroying every state to skip automatic cleanup.
    /// An `Err` is ignored but still cleans up; a panic skips cleanup and leaks the states.
    fn destroy(&self, input: AggregateDestroyInput<'_, Self>, states: &States<'_, Self::StateItem>) -> Result<bool>;
}

/// What [`AggregateDestroyCallbacks::destroy`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateDestroyInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_destroy_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateDestroyInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_destroy_get_bind_data,
            self.info
        ))
    }
}

impl<T: AggregateDestroyCallbacks> AggregateFunctionBuilder<T> {
    /// Enable [`AggregateDestroyCallbacks::destroy`] when DuckDB releases states.
    /// A destroy callback stops DuckDB from streaming running window aggregates.
    pub fn with_destroy(mut self) -> Self {
        self.destroy_callback = callback_trampoline! {
            T = AggregateDestroyCallbacks,
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_destroy_info_handle),
            exec = destroy_callback,
        };
        self
    }
}

fn drop_states<T>(states: &States<'_, T>) {
    for state in states.as_ptrs() {
        // SAFETY: DuckDB supplies each initialized state once, to its final destruction callback.
        unsafe {
            state.drop_in_place();
        }
    }
}

pub(super) fn drop_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_destroy_info_handle,
) -> Result<()> {
    let states_count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_state_count, info, RET)?;

    let states_ptr: *mut *mut core::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_states, info, RET)?;

    // SAFETY: DuckDB supplies states_count state pointers valid for this callback.
    let states: &[*mut T::StateItem] =
        unsafe { state_slice(states_ptr as *const *mut T::StateItem, states_count as usize) };

    // SAFETY: the initialized states are exclusively lent to their final destruction callback.
    drop_states(&unsafe { States::new(states) });

    Ok(())
}

fn destroy_callback<T: AggregateDestroyCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_destroy_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_destroy_get_user_data, info)?;

    let states_count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_state_count, info, RET)?;

    let states_ptr: *mut *mut core::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_states, info, RET)?;

    // SAFETY: DuckDB supplies states_count state pointers valid for this callback.
    let states: &[*mut T::StateItem] =
        unsafe { state_slice(states_ptr as *const *mut T::StateItem, states_count as usize) };

    // SAFETY: the initialized states are exclusively lent to their final destruction callback.
    let states: States<'_, <T as AggregateCallbacks>::StateItem> = unsafe { States::new(states) };

    let input = AggregateDestroyInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let user_destroy = T::destroy(user_data, input, &states);

    if !matches!(user_destroy, Ok(true)) {
        drop_states(&states);
    }

    user_destroy.map(|_| ())
}
