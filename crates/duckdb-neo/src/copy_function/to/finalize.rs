use super::{CopyToFunctionCallbacks, info::copy_input};
use crate::{Result, builder_helpers::get_callback_data, connection::Context, ffi};

copy_input! {
    /// What [`CopyToFunctionCallbacks::finalize`] works with, valid for the callback.
    CopyToFinalizeInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_finalize_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_finalize_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_finalize_get_init_data,
    }
}

pub(super) fn finalize_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_finalize_get_user_data, info)?;
    T::finalize(user_data, context, CopyToFinalizeInput::new(info))
}
