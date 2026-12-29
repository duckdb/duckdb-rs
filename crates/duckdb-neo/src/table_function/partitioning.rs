use super::{TableFunctionBuilder, TableFunctionCallbacks};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, ffi_enum_redeclaration, get_callback_data},
    check_api_call,
    connection::Context,
    data_source::{DataSourcePartitionDataCallbacks, info::scan_input},
    ffi,
};

/// Describes how a table function's partitions line up with the columns of a `GROUP BY`.
///
/// Implement this for table functions whose partitions carry a single distinct value for some
/// columns, which lets the optimizer replace a hash aggregate with a partitioned one. Enable it
/// with [`TableFunctionBuilder::with_partitioning`].
pub trait TablePartitioningCallbacks: TableFunctionCallbacks + DataSourcePartitionDataCallbacks {
    /// **Partitioning:** report how the scan partitions a candidate `GROUP BY` column set.
    ///
    /// Runs on the planning thread, once per candidate column set, and must be
    /// deterministic for a given set because the optimizer may discard the plan
    /// it was called for. Only [`TablePartitionInfo::SingleValuePartitions`]
    /// unlocks the partitioned aggregate optimization; every other variant
    /// keeps the regular hash aggregate.
    ///
    /// Claiming single-value partitions commits
    /// [`partition_data`](DataSourcePartitionDataCallbacks::partition_data) to reporting the values of
    /// those columns for every batch.
    fn partitioning(&self, context: &Context, input: TablePartitioningInput<'_, Self>) -> Result<TablePartitionInfo>;
}

ffi_enum_redeclaration! {
    /// Whether, and how, a scan's partitions line up with a set of columns.
    ///
    /// Reported by [`TablePartitioningCallbacks::partitioning`].
    pub enum TablePartitionInfo <- ffi::DUCKDB_V2_TABLE_PARTITION_INFO {
        /// The scan is not known to be partitioned by the requested columns.
        NotPartitioned = DUCKDB_V2_TABLE_PARTITION_INFO_NOT_PARTITIONED,
        /// Each produced partition carries exactly one distinct value for the requested columns.
        ///
        /// The only variant that unlocks the partitioned aggregate optimization.
        SingleValuePartitions = DUCKDB_V2_TABLE_PARTITION_INFO_SINGLE_VALUE_PARTITIONS,
        /// The produced partitions overlap only at their boundaries.
        OverlappingPartitions = DUCKDB_V2_TABLE_PARTITION_INFO_OVERLAPPING_PARTITIONS,
        /// The produced partitions are disjoint ranges.
        DisjointPartitions = DUCKDB_V2_TABLE_PARTITION_INFO_DISJOINT_PARTITIONS,
    }
}

scan_input! {
    /// What [`TablePartitioningCallbacks::partitioning`] works with: the candidate
    /// `GROUP BY` column set the optimizer is asking about. Valid for the callback.
    pub struct TablePartitioningInput<'a, T>(ffi::duckdb_v2_table_function_partitioning_info_handle) {
        bind_data = ffi::duckdb_v2_table_function_partitioning_get_bind_data,
    }
}

impl<'a, T: ?Sized> TablePartitioningInput<'a, T> {
    /// Return the number of columns in the candidate column set.
    pub fn partition_column_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partitioning_get_partition_column_count,
            self.info,
            RET
        )
        .map(|column_count| column_count as usize)
    }

    /// Map a candidate column to its bind-declared column index.
    pub fn partition_column_index(&self, partition_index: usize) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partitioning_get_partition_column_index,
            self.info,
            partition_index as u64,
            RET
        )
        .map(|original_index| original_index as usize)
    }
}

impl<T: TablePartitioningCallbacks, I> TableFunctionBuilder<T, I> {
    /// Report how the scan is partitioned through [`TablePartitioningCallbacks`].
    /// Also enables the data source's partition data, which DuckDB requires for it.
    pub fn with_partitioning(mut self) -> Self {
        self.data_source = self.data_source.with_partition_data();
        self.callbacks.partitioning = callback_trampoline! {
            T = TablePartitioningCallbacks,
            args = (info: ffi::duckdb_v2_table_function_partitioning_info_handle),
            exec = partitioning_callback,
        };
        self
    }
}

fn partitioning_callback<T: TablePartitioningCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_partitioning_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_partitioning_get_user_data, info)?;
    let input = TablePartitioningInput::new(info);

    let partition_info = T::partitioning(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_table_function_partitioning_set_partition_info,
        info,
        partition_info.into()
    )
}
