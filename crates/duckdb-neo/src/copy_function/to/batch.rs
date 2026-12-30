use alloc::sync::Arc;
use core::marker::PhantomData;

use super::{CopyToFunctionCallbacks, bind::CopyFunctionBindData, info::copy_input};
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    column_data_collection::ColumnDataCollection,
    connection::Context,
    ffi,
};

copy_input! {
    /// What [`CopyToFunctionCallbacks::batch`] works with, valid for the callback.
    CopyToBatchInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_batch_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_batch_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_batch_get_init_data,
    }
}

pub(super) struct CopyFunctionBatchData<T> {
    pub(super) data: T,
    // DuckDB retains the batch within its query; callbacks only borrow the collection.
    pub(super) input: ColumnDataCollection<'static>,
}

pub(super) fn batch_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_batch_info_handle,
) -> Result<()> {
    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_batch_get_bind_data,
        info
    )?;

    let collection = ColumnDataCollection {
        handle: check_api_call!(ffi::duckdb_v2_copy_to_batch_take_input, info, RET)?,
        logical_types: Arc::clone(&bind_data.logical_types),
        column_names: None,
        origin: None,
        _marker: PhantomData,
    };

    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_batch_get_user_data, info)?;
    let batch_data = T::batch(user_data, context, CopyToBatchInput::new(info), &collection)?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_batch_set_batch_data,
        info,
        &mut into_opaque(CopyFunctionBatchData {
            data: batch_data,
            input: collection,
        })
    )
}
