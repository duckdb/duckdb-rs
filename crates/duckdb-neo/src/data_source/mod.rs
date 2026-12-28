//! Scans that produce the rows of a [table function](crate::table_function).
//!
//! Whatever uses a data source plans the scan and sets its bind data; the data source then sets up
//! the scan at execution time and produces its rows. Implement [`DataSourceCallbacks`] to produce
//! output chunks, and wrap the implementation in a [`DataSourceBuilder`].
//!
//! Each further capability is a trait of its own, enabled by a `with_*` method on the builder:
//! DuckDB behaves differently when one is missing, for example scanning on one thread without
//! [`DataSourceInitGlobalCallbacks`].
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
//!     fn exec(
//!         &self,
//!         _context: &Context,
//!         input: DataSourceExecInput<'_, Self>,
//!         _local_state: Option<&mut ()>,
//!         output: &mut DataChunk<'_>,
//!     ) -> Result<DataSourceResult> {
//!         let done = input.global_state()?.expect("enabled with `with_init_global`");
//!         if done.swap(true, Ordering::Relaxed) {
//!             return Ok(DataSourceResult::Finished);
//!         }
//!         let mut vector = output.get_vector_at_mut::<i32>(0)?;
//!         vector.set_size(1)?;
//!         vector.writer()?.set(0, input.bind_data()?)?;
//!         Ok(DataSourceResult::More)
//!     }
//! }
//!
//! impl DataSourceInitGlobalCallbacks for Answer {
//!     fn init_global(&self, _context: &Context, _input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicBool> {
//!         Ok(AtomicBool::new(false))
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
//! let data_source = DataSourceBuilder::new(Answer).with_init_global();
//! TableFunctionBuilder::new("answer", SignatureBuilder::new(), data_source).register(&conn)?;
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

use std::any::Any;

pub use builder::DataSourceBuilder;
pub use claim_batch::{DataSourceClaimBatchCallbacks, DataSourceClaimBatchInput};
pub use column_index::ColumnIndex;
pub use exec::{DataSourceExecInput, DataSourceResult};
pub use init_global::{DataSourceInitGlobalCallbacks, DataSourceInitGlobalInput};
pub use init_local::{DataSourceInitLocalCallbacks, DataSourceInitLocalInput};
pub use metrics::{DataSourceMetricsCallbacks, DataSourceMetricsInput, ScanMetric};
pub use partition_data::{DataSourcePartitionDataCallbacks, DataSourcePartitionDataInput};
pub use progress::{DataSourceProgressCallbacks, DataSourceProgressInput};

use crate::{Result, connection::Context, data_chunk::DataChunk};

/// Produces the rows of a scan.
///
/// The states only exist when [`DataSourceInitGlobalCallbacks`] and
/// [`DataSourceInitLocalCallbacks`] are enabled; use `()` for one that is not.
pub trait DataSourceCallbacks: Send + Sync + 'static {
    /// Data set when the scan is bound, shared through optimization and execution.
    type BindData: Any + Send + Sync;
    /// State shared by all threads of one scan.
    type GlobalState: Any + Send + Sync;
    /// Mutable state local to one scanning thread.
    type LocalState: Any + Send;

    /// Produce one output chunk, one vector per [`DataSourceExecInput::column_count`] column.
    /// With [`DataSourceResult::Implicit`], leaving it empty or calling `set_size(0)` on vector 0 ends the scan.
    fn exec(
        &self,
        context: &Context,
        input: DataSourceExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
