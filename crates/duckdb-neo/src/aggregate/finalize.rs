use super::{AggregateCallbacks, states::state_slice};
use crate::{
    Result,
    bound::Bound,
    builder_helpers::get_callback_data,
    check_api_call, ffi,
    vector::{Access, Vector},
};

/// What [`AggregateCallbacks::finalize`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateFinalizeInput<'a, T: AggregateCallbacks + ?Sized> {
    bound: Option<&'a Bound<T::BindData>>,
    result_offset: usize,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateFinalizeInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }

    /// The result row of state 0; state `i` belongs in row `result_offset + i`.
    pub fn result_offset(&self) -> usize {
        self.result_offset
    }
}

pub(super) fn finalize_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_finalize_get_user_data, info)?;

    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_finalize_get_bind_data,
        info
    )?;

    let count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_state_count, info, RET)?;

    let states_ptr: *mut *mut core::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_states, info, RET)?;

    // SAFETY: DuckDB lends count initialized, aligned states for shared access during finalization.
    let states: &[&T::StateItem] = unsafe { state_slice(states_ptr as *const &T::StateItem, count as usize) };

    let result_vector_handle = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result, info, RET)?;

    let type_id = bound
        .map(|bound| bound.result_type_id(result_vector_handle))
        .transpose()?;
    // SAFETY: the result type of a call site never changes.
    let mut result_vector =
        unsafe { Vector::from_known_handle(&result_vector_handle, Access::Writable, None, type_id) }?;

    let result_offset =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result_offset, info, RET)? as usize;

    // Window operators finalize into a result vector whose size they set
    // only afterwards, so grow it to cover the rows written here.
    let required_len = result_offset + states.len();
    if result_vector.len() < required_len {
        result_vector.set_size(required_len)?;
    }

    let input = AggregateFinalizeInput::<T> { bound, result_offset };
    T::finalize(user_data, input, states, result_vector)
}
