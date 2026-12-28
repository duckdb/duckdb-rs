use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks, info::table_input_accessors};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// Distributes scan work across threads in batches.
///
/// Each scanning thread claims a batch into its local state before its first
/// [`exec`](TableFunctionCallbacks::exec) call and whenever `exec` returns an empty
/// output chunk. Each `exec` call produces rows only from the current batch.
/// Returning `false` from `claim_batch` ends the scan for that thread.
///
/// Batch boundaries let multi-file functions preserve per-file row order across
/// threads. The callback is only registered when
/// [`TableFunctionBuilder::with_claim_batch`] is called.
pub trait TableClaimBatchCallbacks: TableFunctionCallbacks {
    /// **Claim batch:** reserve the next batch in `local_state`, returning `false` if none remain.
    /// Other threads may block on this callback; reserve the work here and read it in `exec`.
    fn claim_batch(
        &self,
        context: &Context,
        input: TableClaimBatchInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
    ) -> Result<bool>;
}

/// What [`TableClaimBatchCallbacks::claim_batch`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableClaimBatchInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_claim_batch_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableClaimBatchInput,
    bind_data = ffi::duckdb_v2_data_source_claim_batch_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_claim_batch_get_global_state,
);

impl<T: TableClaimBatchCallbacks> TableFunctionBuilder<T> {
    /// Enable batch-based scanning through [`TableClaimBatchCallbacks`].
    pub fn with_claim_batch(mut self) -> Self {
        self.callbacks.claim_batch = callback_trampoline! {
            T = TableClaimBatchCallbacks,
            args = (info: ffi::duckdb_v2_data_source_claim_batch_info_handle),
            exec = claim_batch_callback,
        };
        self
    }
}

fn claim_batch_callback<T: TableClaimBatchCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_claim_batch_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_claim_batch_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_claim_batch_get_local_state,
        info
    )?;
    let input = TableClaimBatchInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let result = T::claim_batch(user_data, context, input, local_state)?;

    check_api_call!(ffi::duckdb_v2_data_source_claim_batch_set_claimed, info, result)
}
