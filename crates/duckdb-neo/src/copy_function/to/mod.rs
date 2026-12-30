mod batch;
mod batch_size;
mod bind;
mod builder;
mod file_size;
mod finalize;
mod flush;
mod info;
mod init;
mod statistics;

use core::{any::Any, num::NonZeroUsize};

pub use batch::CopyToBatchInput;
pub use batch_size::CopyToBatchSizeInput;
pub use bind::CopyToBindInput;
pub use builder::CopyToBuilder;
pub use file_size::{CopyToFileSizeCallbacks, CopyToFileSizeInput};
pub use finalize::CopyToFinalizeInput;
pub use flush::CopyToFlushInput;
pub use init::CopyToInitInput;
pub use statistics::{CopyToStatisticsCallbacks, CopyToStatisticsInput, CopyToStatisticsOutput};

use crate::{Result, column_data_collection::ColumnDataCollection, connection::Context};

/// Binds `COPY TO` input columns, then prepares and flushes batches.
/// Initialization and finalization run once per output file, including partitioned output.
pub trait CopyToFunctionCallbacks: Send + Sync + 'static {
    /// State for one output file; partitioned output creates one per file.
    type InitData: Any + Send + Sync;
    /// Data resolved while binding the input columns.
    type BindData: Any + Send + Sync;
    /// A prepared batch passed from [`Self::batch`] to [`Self::flush`].
    type BatchData: Any + Send + Sync;

    /// **Bind:** inspect the input columns and create shared bind data.
    fn bind(&self, context: &Context, input: CopyToBindInput<'_>) -> Result<Self::BindData>;

    /// **Initialize:** open [`CopyToInitInput::file_path`] and create file-level state.
    fn init(&self, context: &Context, input: CopyToInitInput<'_, Self>) -> Result<Self::InitData>;

    /// **Batch:** prepare metadata or encoded data for the `rows` of one batch.
    ///
    /// The rows are retained until flushing finishes. Return `()` as batch data
    /// to defer all processing to [`Self::flush`]. Scan it with this callback's
    /// `context`; neither the reference nor its scan can escape the callback.
    ///
    /// ```compile_fail,E0507
    /// # use duckdb_neo::column_data_collection::ColumnDataCollection;
    /// fn take_input<'a>(input: &ColumnDataCollection<'a>) -> ColumnDataCollection<'a> {
    ///     *input
    /// }
    /// ```
    fn batch(
        &self,
        context: &Context,
        input: CopyToBatchInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
    ) -> Result<Self::BatchData>;

    /// **Batch size:** choose the target number of rows per batch during planning.
    ///
    /// Skipped when the statement supplies `BATCH_SIZE`. A supplied count must be positive.
    /// The final batch or a batch limited by `BATCH_SIZE_BYTES` may be smaller.
    #[allow(unused_variables)]
    fn batch_size(&self, context: &Context, input: CopyToBatchSizeInput<'_, Self>) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }

    /// **Flush:** write one prepared batch to the output.
    ///
    /// `rows` is the same collection passed to [`Self::batch`]. Scan it with
    /// this callback's `context` to process rows in DuckDB's flush order.
    fn flush(
        &self,
        context: &Context,
        input: CopyToFlushInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
        batch_data: &mut Self::BatchData,
    ) -> Result<()>;

    /// **Finalize:** finish and close the output after all batches are flushed.
    fn finalize(&self, context: &Context, input: CopyToFinalizeInput<'_, Self>) -> Result<()>;
}
