use super::{AggregateCallbacks, States, states::state_slice};
use crate::{
    Result,
    bound::Bound,
    builder_helpers::{ArgCount, get_callback_data},
    check_api_call,
    data_chunk::{RowCount, VectorCollection},
    ffi,
    vector::Access,
};

/// What [`AggregateCallbacks::update`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateUpdateInput<'a, T: AggregateCallbacks + ?Sized> {
    bound: Option<&'a Bound<T::BindData>>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateUpdateInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }
}

pub(super) fn update_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_update_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_update_get_user_data, info)?;

    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_update_get_bind_data,
        info
    )?;

    let row_count = check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_row_count, info, RET)? as usize;

    let arg_count = Bound::arg_count(bound, || {
        ArgCount::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_update_get_arg_count,
                info,
                pf,
                pv,
                nf,
                nv
            )
        })
        .map(|counts| counts.total())
    })?;
    let type_ids = bound
        .map(|bound| bound.arg_type_ids(info.cast(), update_arg))
        .transpose()?
        .flatten();

    // SAFETY: DuckDB keeps the update info and its arguments alive until this callback returns,
    // and the call site's bind data keeps its argument types.
    let mut vector_collection = unsafe {
        VectorCollection::arguments(
            info.cast(),
            arg_count,
            update_arg,
            type_ids,
            Access::Exclusive,
            RowCount::Fixed(row_count),
        )
    };

    let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_states, info, RET)?;

    // SAFETY: DuckDB supplies row_count state pointers valid for this callback.
    let states_slice: &[*mut T::StateItem] = unsafe { state_slice(states_ptr as *const *mut T::StateItem, row_count) };

    // SAFETY: init_callback initialized these states, which DuckDB exclusively lends here.
    let states: States<'_, T::StateItem> = unsafe { States::new(states_slice) };

    T::update(
        user_data,
        AggregateUpdateInput { bound },
        &mut vector_collection,
        states,
    )
}

fn update_arg(info: *mut core::ffi::c_void, index: usize) -> Result<ffi::duckdb_v2_vector_handle> {
    check_api_call!(
        ffi::duckdb_v2_aggregate_function_update_get_arg,
        info.cast(),
        index as u64,
        RET
    )
}
