//! User-defined table functions and their scan lifecycle.
//!
//! Implement [`TableFunctionCallbacks`] to bind arguments and declare output
//! columns, initialize shared and worker-local scan state, and produce chunks.
//! [`TableFunctionBuilder`] registers the implementation and configures
//! projection pushdown. Optional cardinality estimates and progress reports
//! help DuckDB optimize query plans and track execution. Functions that can
//! apply the query's filters themselves implement
//! [`TableFilterPushdownCallbacks`] on top, and functions that can describe the
//! batches they produce implement [`TablePartitioningCallbacks`]. Scans that
//! track what they read can report it to the profiler through
//! [`TableMetricsCallbacks`], and functions that describe their scan in query
//! plans implement [`TableToStringCallbacks`]. Readers wrapped
//! by a [`MultiFileFunctionBuilder`](crate::multi_file::MultiFileFunctionBuilder)
//! can also implement [`TableGetBindInfoCallbacks`] and [`TableClaimBatchCallbacks`].

mod bind;
mod builder;
mod claim_batch;
mod exec;
mod filter_pushdown;
mod get_bind_info;
mod info;
mod init_global;
mod init_local;
mod metrics;
mod partitioning;
mod progress;
mod scan_state;
mod stats;
mod to_string;
mod virtual_columns;

use std::{any::Any, num::NonZeroUsize};

pub use bind::{OrderPreservation, TableBindInput};
pub use builder::TableFunctionBuilder;
pub use claim_batch::{TableClaimBatchCallbacks, TableClaimBatchInput};
pub use exec::TableExecInput;
pub use filter_pushdown::{TableFilterPushdownCallbacks, TableFilterPushdownInput};
pub use get_bind_info::{TableGetBindInfoCallbacks, TableGetBindInfoInput};
pub use init_global::TableInitGlobalInput;
pub use init_local::TableInitLocalInput;
pub use metrics::{ScanMetric, TableMetricsCallbacks, TableMetricsInput};
pub use partitioning::{
    TablePartitionDataInput, TablePartitionInfo, TablePartitioningCallbacks, TablePartitioningInput,
};
pub use progress::TableProgressInput;
pub use stats::{TableStatsCallbacks, TableStatsInput};
pub use to_string::{TableToStringCallbacks, TableToStringInput};
pub use virtual_columns::{ColumnIndex, TableVirtualColumn};

use crate::{Result, connection::Context, data_chunk::DataChunk};

/// Binds the schema, initializes shared and worker-local state, then produces chunks.
/// Progress is optional; filter pushdown and partitioning use separate callback traits.
pub trait TableFunctionCallbacks: Send + Sync + 'static {
    /// Data shared from binding through optimization and execution.
    type BindData: Any + Send + Sync;
    /// Mutable state local to one execution worker.
    type LocalState: Any + Send;
    /// State shared by all workers scanning one function instance.
    type GlobalState: Any + Send + Sync;

    /// Produce one output chunk, one vector per [`TableExecInput::column_count`] column;
    /// call `set_size(0)` on vector 0 or leave it empty when exhausted.
    fn exec(
        &self,
        context: &Context,
        input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<()>;

    /// **Bind:** validate arguments, declare columns, and create shared data.
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData>;

    /// **Progress:** report execution progress from `0.0` to `1.0`.
    ///
    /// Only called when the function is registered with
    /// [`TableFunctionBuilder::with_progress`]. Returning `None` reports `0.0`.
    fn progress(&self, _context: &Context, _input: TableProgressInput<'_, Self>) -> Result<Option<f64>> {
        Ok(None)
    }

    /// **Initialize local:** create state for one execution worker.
    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(None)
    }

    /// **Initialize global:** create shared scan state.
    fn init_global_state(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        Ok(None)
    }

    /// **Max threads:** maximum parallel workers, called after `init_global_state`.
    /// `None` keeps DuckDB's default of 1.
    fn max_threads(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
        _global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
