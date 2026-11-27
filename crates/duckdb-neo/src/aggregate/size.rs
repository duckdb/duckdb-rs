use alloc::format;
use core::marker::PhantomData;

use super::{AggregateCallbacks, bound_data};
use crate::{Error, Result, bound::Bound, builder_helpers::get_callback_data, check_api_call, ffi};

/// What [`AggregateCallbacks::size`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateSizeInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_size_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateSizeInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_size_get_bind_data,
            self.info
        ))
    }
}

pub(super) fn size_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_size_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_size_get_user_data, info)?;
    let input = AggregateSizeInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let size = T::size(user_data, input)?;

    // `init` writes a full `StateItem` into every state, so a smaller state would overflow.
    let min_size = size_of::<T::StateItem>();
    if size < min_size {
        return Err(Error::api_error(format!(
            "aggregate state size {size} is smaller than size_of::<StateItem>() ({min_size})"
        )));
    }

    // States are 8-byte aligned, so `init` and `States` would access a more
    // strictly aligned `StateItem` through a misaligned pointer.
    let align = align_of::<T::StateItem>();
    if align > 8 {
        return Err(Error::api_error(format!(
            "align_of::<StateItem>() ({align}) exceeds the 8-byte alignment of aggregate states"
        )));
    }

    // Window operators place states `size` bytes apart, so it must keep them aligned.
    let size = size.next_multiple_of(8);

    check_api_call!(ffi::duckdb_v2_aggregate_function_size_set_state_size, info, size as u64)
}
