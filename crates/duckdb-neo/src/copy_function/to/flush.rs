use super::{CopyToFunctionCallbacks, batch::CopyFunctionBatchData, info::copy_input};
use crate::{Result, builder_helpers::get_callback_data, connection::Context, ffi};

copy_input! {
    /// What [`CopyToFunctionCallbacks::flush`] works with, valid for the callback.
    CopyToFlushInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_flush_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_flush_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_flush_get_init_data,
    }
}

pub(super) fn flush_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_flush_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_flush_get_user_data, info)?;

    // SAFETY: DuckDB flushes each batch once, exclusively borrowing its stored owner.
    let batch_data = get_callback_data!(
        &mut CopyFunctionBatchData<T::BatchData>,
        ffi::duckdb_v2_copy_to_flush_get_batch_data,
        info
    )?;

    T::flush(
        user_data,
        context,
        CopyToFlushInput::new(info),
        &batch_data.input,
        &mut batch_data.data,
    )
}
