use super::{CopyToFunctionCallbacks, info::copy_input};
use crate::{Result, builder_helpers::get_callback_data, check_api_call, connection::Context, ffi};

copy_input! {
    /// What [`CopyToFunctionCallbacks::batch_size`] works with, valid for the callback.
    CopyToBatchSizeInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_batch_size_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_batch_size_get_bind_data,
    }
}

pub(super) fn batch_size_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_batch_size_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_batch_size_get_user_data, info)?;
    let target = T::batch_size(user_data, context, CopyToBatchSizeInput::new(info))?;

    if let Some(target) = target {
        check_api_call!(ffi::duckdb_v2_copy_to_batch_size_set_target, info, target.get() as u64)
    } else {
        Ok(())
    }
}
