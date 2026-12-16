use std::marker::PhantomData;

use super::{TableFunctionBuilder, TableFunctionCallbacks};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, ffi_enum_redeclaration, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    value::Value,
};

/// Describes the batches a table function produces to DuckDB.
///
/// Implement this for table functions that can report where the batch they
/// just produced sits in the scan's order, and optionally that their partitions
/// carry a single distinct value for some columns. Enable the callbacks with
/// [`TableFunctionBuilder::with_partitioning`]; they are ignored, and never
/// registered, without it.
///
/// Reporting batch indices makes DuckDB order the scan's output by them instead
/// of by the order batches arrive in, which is what lets an insertion-order
/// preserving query stay parallel. Claiming single-value partitions lets the
/// optimizer replace a hash aggregate with a partitioned one.
pub trait TablePartitioningCallbacks: TableFunctionCallbacks {
    /// **Partition data:** describe the batch [`exec`](TableFunctionCallbacks::exec) just produced.
    ///
    /// Runs on the worker thread that produced the batch, and only when a
    /// downstream operator needs the batch's ordering position, the values of a
    /// set of partitioning columns, or both; [`TablePartitionDataInput`] reports which of
    /// those were requested and receives the column values.
    ///
    /// The returned batch index is the batch's ordering position. It must not
    /// decrease across successive calls on the same thread, must be unique
    /// across threads for the ordering to be meaningful, must stay below
    /// roughly `10^13`, and must change whenever the reported partitioning
    /// column values change. It is reported on every call, since DuckDB
    /// validates it even when nothing consumes it.
    fn partition_data(
        &self,
        context: &Context,
        input: TablePartitionDataInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
    ) -> Result<usize>;

    /// **Partitioning:** report how the scan partitions a candidate `GROUP BY` column set.
    ///
    /// Runs on the planning thread, once per candidate column set, and must be
    /// deterministic for a given set because the optimizer may discard the plan
    /// it was called for. Only [`TablePartitionInfo::SingleValuePartitions`]
    /// unlocks the partitioned aggregate optimization; every other variant
    /// keeps the regular hash aggregate.
    ///
    /// Claiming single-value partitions commits
    /// [`partition_data`](Self::partition_data) to reporting the values of
    /// those columns for every batch.
    fn partitioning(&self, _context: &Context, _input: TablePartitioningInput<'_, Self>) -> Result<TablePartitionInfo> {
        Ok(TablePartitionInfo::NotPartitioned)
    }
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

/// What [`TablePartitioningCallbacks::partition_data`] works with: what a downstream
/// operator wants to know about the batch just produced. Valid for the callback.
#[derive(Debug)]
pub struct TablePartitionDataInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_partition_data_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TablePartitionDataInput,
    bind_data = ffi::duckdb_v2_table_function_partition_data_get_bind_data,
    global_state = ffi::duckdb_v2_table_function_partition_data_get_global_state,
);

impl<'a, T: ?Sized> TablePartitionDataInput<'a, T> {
    /// Return whether a downstream operator needs this batch's ordering position.
    pub fn requires_batch_index(&self) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partition_data_requires_batch_index,
            self.info,
            RET
        )
    }

    /// Return whether a downstream operator needs this batch's partitioning-column values.
    ///
    /// When true, call [`set_partition_value`](Self::set_partition_value) once
    /// for every index below [`partition_column_count`](Self::partition_column_count).
    pub fn requires_partition_columns(&self) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partition_data_requires_partition_columns,
            self.info,
            RET
        )
    }

    /// Return the number of partitioning columns values are requested for.
    ///
    /// Zero when [`requires_partition_columns`](Self::requires_partition_columns) is false.
    pub fn partition_column_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partition_data_get_partition_column_count,
            self.info,
            RET
        )
        .map(|column_count| column_count as usize)
    }

    /// Map a requested partitioning column to its bind-declared column index.
    pub fn partition_column_index(&self, partition_index: usize) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partition_data_get_partition_column_index,
            self.info,
            partition_index as u64,
            RET
        )
        .map(|original_index| original_index as usize)
    }

    /// Report the single value the batch carries for the partitioning column at `partition_index`.
    ///
    /// The value must have the declared type of the corresponding result
    /// column. Calling this again for the same index overwrites the previous
    /// value. Reported values only take effect together with a changed batch
    /// index, so [`TablePartitioningCallbacks::partition_data`] must return a new
    /// index whenever these values change.
    pub fn set_partition_value(&self, partition_index: usize, value: &Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_partition_data_set_partition_value,
            self.info,
            partition_index as u64,
            value.handle
        )
    }
}

/// What [`TablePartitioningCallbacks::partitioning`] works with: the candidate
/// `GROUP BY` column set the optimizer is asking about. Valid for the callback.
#[derive(Debug)]
pub struct TablePartitioningInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_table_function_partitioning_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TablePartitioningInput,
    bind_data = ffi::duckdb_v2_table_function_partitioning_get_bind_data,
);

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

fn partition_data_callback<T: TablePartitioningCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_partition_data_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_partition_data_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_table_function_partition_data_get_local_state,
        info
    )?;
    let input = TablePartitionDataInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let batch_index = T::partition_data(user_data, context, input, local_state)?;

    // DuckDB validates the batch index on every call, whether or not a
    // downstream operator ends up using it.
    check_api_call!(
        ffi::duckdb_v2_table_function_partition_data_set_batch_index,
        info,
        batch_index as u64
    )
}

fn partitioning_callback<T: TablePartitioningCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_table_function_partitioning_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_table_function_partitioning_get_user_data, info)?;
    let input = TablePartitioningInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let partition_info = T::partitioning(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_table_function_partitioning_set_partition_info,
        info,
        partition_info.into()
    )
}

impl<T: TablePartitioningCallbacks> TableFunctionBuilder<T> {
    /// Register both callbacks; DuckDB requires partition data when partitioning is set.
    /// Batch indices preserve insertion order; single-value partitions can optimize aggregation.
    pub fn with_partitioning(mut self) -> Self {
        self.partition_data_callback = callback_trampoline! {
            T = TablePartitioningCallbacks,
            args = (info: ffi::duckdb_v2_table_function_partition_data_info_handle),
            exec = partition_data_callback,
        };
        self.partitioning_callback = callback_trampoline! {
            T = TablePartitioningCallbacks,
            args = (info: ffi::duckdb_v2_table_function_partitioning_info_handle),
            exec = partitioning_callback,
        };
        self
    }
}
