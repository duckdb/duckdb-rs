use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
};

/// Reports what a table function's scan did to DuckDB's profiler.
///
/// Enable the callback with [`DataSourceBuilder::with_metrics`]; it is
/// ignored, and never registered, without it. DuckDB calls it when it collects
/// the scan's metrics, e.g. with profiling enabled: once from every thread that
/// scanned, as that thread finishes. It can therefore run while other threads
/// still scan or report, so keep the counters in the global state in atomics
/// and read them with an exchange, so that each amount is reported once.
pub trait DataSourceMetricsCallbacks: DataSourceCallbacks {
    /// **Metrics:** report the scan's metrics through [`DataSourceMetricsInput::set_metric`].
    fn metrics(&self, context: &Context, input: DataSourceMetricsInput<'_, Self>) -> Result<()>;
}

/// An operator metric a scan can report through [`DataSourceMetricsInput::set_metric`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ScanMetric {
    /// `operator.rows_scanned`: the rows the scan read.
    RowsScanned,
    /// `operator.row_groups_scanned`: the row groups the scan read.
    ///
    /// A row group is the unit a format lets the scan skip, e.g. a Parquet row
    /// group or an ORC stripe.
    RowGroupsScanned,
    /// `operator.total_row_groups_to_scan`: the row groups the scan read or skipped.
    ///
    /// Unlike the other metrics, this is the total found so far, not the amount
    /// since the last report.
    TotalRowGroupsToScan,
    /// `operator.bytes_scanned`: the bytes the scan read.
    BytesScanned,
}

impl ScanMetric {
    /// Return the name DuckDB's profiler uses for the metric, as accepted by `tracked_metrics`.
    pub fn name(self) -> &'static str {
        match self {
            ScanMetric::RowsScanned => "operator.rows_scanned",
            ScanMetric::RowGroupsScanned => "operator.row_groups_scanned",
            ScanMetric::TotalRowGroupsToScan => "operator.total_row_groups_to_scan",
            ScanMetric::BytesScanned => "operator.bytes_scanned",
        }
    }
}

scan_input! {
    /// What [`DataSourceMetricsCallbacks::metrics`] works with, valid for the callback.
    ///
    /// [`global_state`](Self::global_state) is `None` when the scan was never
    /// initialized or set no state.
    pub struct DataSourceMetricsInput<'a, T>(ffi::duckdb_v2_data_source_metrics_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_metrics_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_metrics_get_global_state,
    }
}

impl<T: ?Sized> DataSourceMetricsInput<'_, T> {
    /// Report `value` for `metric`. DuckDB adds up what each collection reports,
    /// so pass the amount since the last report, except for [`ScanMetric::TotalRowGroupsToScan`].
    pub fn set_metric(&self, metric: ScanMetric, value: u64) -> Result<()> {
        let name = metric.name();
        check_api_call!(
            ffi::duckdb_v2_data_source_metrics_set,
            self.info,
            name.as_ptr().cast(),
            name.len() as u64,
            value
        )
    }
}

impl<T: DataSourceMetricsCallbacks, I> DataSourceBuilder<T, I> {
    /// Report scan metrics to the profiler through [`DataSourceMetricsCallbacks::metrics`].
    pub fn with_metrics(mut self) -> Self {
        self.callbacks.metrics = callback_trampoline! {
            T = DataSourceMetricsCallbacks,
            args = (info: ffi::duckdb_v2_data_source_metrics_info_handle),
            exec = metrics_callback,
        };
        self
    }
}

fn metrics_callback<T: DataSourceMetricsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_metrics_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_metrics_get_user_data, info)?;
    let input = DataSourceMetricsInput::new(info);

    T::metrics(user_data, context, input)
}
