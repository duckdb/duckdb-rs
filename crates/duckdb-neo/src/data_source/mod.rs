//! Scans that produce the rows of a [table function](crate::table_function).
//!
//! Whatever uses a data source plans the scan and sets its bind data; the data source then sets up
//! the scan at execution time and produces its rows. Implement [`DataSourceCallbacks`] to create the
//! scan's states and produce output chunks, and wrap the implementation in a [`DataSourceBuilder`].
//!
//! Each further capability is a trait of its own, enabled by a `with_*` method on the builder:
//! DuckDB behaves differently when one is missing, for example reporting unknown progress without
//! [`DataSourceProgressCallbacks`].
//!
//! ```
//! use std::sync::atomic::{AtomicBool, Ordering};
//!
//! use duckdb_neo::{
//!     DuckDBType, Parameters, Result,
//!     connection::Context,
//!     data_chunk::DataChunk,
//!     data_source::*,
//!     environment::{Environment, StorageLocation},
//!     signature::SignatureBuilder,
//!     table_function::{TableBindInput, TableFunctionBuilder, TableFunctionCallbacks},
//! };
//!
//! struct Answer;
//!
//! impl DataSourceCallbacks for Answer {
//!     type BindData = i32;
//!     type GlobalState = AtomicBool;
//!     type LocalState = ();
//!
//!     fn init_global(&self, _context: &Context, _input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicBool> {
//!         Ok(AtomicBool::new(false))
//!     }
//!
//!     fn init_local(&self, _context: &Context, _input: DataSourceInitLocalInput<'_, Self>) -> Result<()> {
//!         Ok(())
//!     }
//!
//!     fn exec(
//!         &self,
//!         _context: &Context,
//!         input: DataSourceExecInput<'_, Self>,
//!         _local_state: &mut (),
//!         output: &mut DataChunk<'_>,
//!     ) -> Result<DataSourceResult> {
//!         if input.global_state()?.swap(true, Ordering::Relaxed) {
//!             return Ok(DataSourceResult::Finished);
//!         }
//!         let mut vector = output.get_vector_at_mut::<i32>(0)?;
//!         vector.set_size(1)?;
//!         vector.writer()?.set(0, input.bind_data()?)?;
//!         Ok(DataSourceResult::More)
//!     }
//! }
//!
//! impl TableFunctionCallbacks for Answer {
//!     fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<i32> {
//!         input.add_result_column("answer", &i32::logical_type(context)?)?;
//!         Ok(42)
//!     }
//! }
//!
//! # fn main() -> Result<()> {
//! let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
//! TableFunctionBuilder::new("answer", SignatureBuilder::new(), DataSourceBuilder::new(Answer)).register(&conn)?;
//!
//! let mut result = conn.query("SELECT answer FROM answer()", Parameters::None)?;
//! let chunk = result.next_chunk()?.unwrap();
//! assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
//! # Ok(())
//! # }
//! ```

mod builder;
mod claim_batch;
mod column_index;
mod exec;
pub(crate) mod info;
mod init_global;
mod init_local;
mod metrics;
mod partition_data;
mod progress;
mod scan_state;

use core::{any::Any, num::NonZeroUsize};

pub use builder::DataSourceBuilder;
pub use claim_batch::{DataSourceClaimBatchCallbacks, DataSourceClaimBatchInput};
pub use column_index::ColumnIndex;
pub use exec::{DataSourceExecInput, DataSourceResult};
pub use init_global::DataSourceInitGlobalInput;
pub use init_local::DataSourceInitLocalInput;
pub use metrics::{DataSourceMetricsCallbacks, DataSourceMetricsInput, ScanMetric};
pub use partition_data::{DataSourcePartitionDataCallbacks, DataSourcePartitionDataInput};
pub use progress::{DataSourceProgressCallbacks, DataSourceProgressInput};

use crate::{Result, connection::Context, data_chunk::DataChunk};

/// Creates the states of a scan and produces its rows. Use `()` for a state the scan does not need.
pub trait DataSourceCallbacks: Send + Sync + 'static {
    /// Data set when the scan is bound, shared through optimization and execution.
    type BindData: Any + Send + Sync;
    /// State shared by all threads of one scan.
    type GlobalState: Any + Send + Sync;
    /// Mutable state local to one scanning thread.
    type LocalState: Any + Send;

    /// **Initialize global:** create the shared state, once per scan and before any thread scans.
    fn init_global(&self, context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState>;

    /// **Max threads:** choose how many threads may scan in parallel, once per scan after
    /// [`Self::init_global`]. The default is 1.
    #[allow(unused_variables)]
    fn max_threads(
        &self,
        context: &Context,
        input: DataSourceInitGlobalInput<'_, Self>,
        global_state: &Self::GlobalState,
    ) -> Result<NonZeroUsize> {
        Ok(NonZeroUsize::MIN)
    }

    /// **Initialize local:** create the state of the calling thread, once on every thread that scans.
    fn init_local(&self, context: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<Self::LocalState>;

    /// Produce one output chunk, one vector per [`DataSourceExecInput::column_count`] column.
    /// With [`DataSourceResult::Implicit`], leaving it empty or calling `set_size(0)` on vector 0 ends the scan.
    fn exec(
        &self,
        context: &Context,
        input: DataSourceExecInput<'_, Self>,
        local_state: &mut Self::LocalState,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
