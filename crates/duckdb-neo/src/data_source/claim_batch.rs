use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input};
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
/// [`exec`](DataSourceCallbacks::exec) call and whenever `exec` returns an empty
/// output chunk. Each `exec` call produces rows only from the current batch.
/// Returning `false` from `claim_batch` ends the scan for that thread.
///
/// Batch boundaries let multi-file functions preserve per-file row order across
/// threads. The callback is only registered when
/// [`DataSourceBuilder::with_claim_batch`] is called.
pub trait DataSourceClaimBatchCallbacks: DataSourceCallbacks {
    /// **Claim batch:** reserve the next batch in `local_state`, returning `false` if none remain.
    /// Other threads may block on this callback; reserve the work here and read it in `exec`.
    fn claim_batch(
        &self,
        context: &Context,
        input: DataSourceClaimBatchInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
    ) -> Result<bool>;
}

scan_input! {
    /// What [`DataSourceClaimBatchCallbacks::claim_batch`] works with, valid for the callback.
    pub struct DataSourceClaimBatchInput<'a, T>(ffi::duckdb_v2_data_source_claim_batch_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_claim_batch_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_claim_batch_get_global_state,
    }
}

impl<T: DataSourceClaimBatchCallbacks, I> DataSourceBuilder<T, I> {
    /// Enable batch-based scanning through [`DataSourceClaimBatchCallbacks`].
    pub fn with_claim_batch(mut self) -> Self {
        self.callbacks.claim_batch = callback_trampoline! {
            T = DataSourceClaimBatchCallbacks,
            args = (info: ffi::duckdb_v2_data_source_claim_batch_info_handle),
            exec = claim_batch_callback,
        };
        self
    }
}

fn claim_batch_callback<T: DataSourceClaimBatchCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_claim_batch_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_claim_batch_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_claim_batch_get_local_state,
        info
    )?;
    let input = DataSourceClaimBatchInput::new(info);

    let result = T::claim_batch(user_data, context, input, local_state)?;

    check_api_call!(ffi::duckdb_v2_data_source_claim_batch_set_claimed, info, result)
}
