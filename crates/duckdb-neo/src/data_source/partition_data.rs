use super::{DataSourceBuilder, DataSourceCallbacks, info::scan_input};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    value::Value,
};

/// Describes the batches a scan produces to DuckDB. Enable it with [`DataSourceBuilder::with_partition_data`].
///
/// Reporting batch indices makes DuckDB order the scan's output by them instead
/// of by the order batches arrive in, which is what lets an insertion-order
/// preserving query stay parallel.
pub trait DataSourcePartitionDataCallbacks: DataSourceCallbacks {
    /// **Partition data:** describe the batch [`exec`](DataSourceCallbacks::exec) just produced.
    ///
    /// Runs on the worker thread that produced the batch, and only when a
    /// downstream operator needs the batch's ordering position, the values of a
    /// set of partitioning columns, or both; [`DataSourcePartitionDataInput`] reports which of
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
        input: DataSourcePartitionDataInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
    ) -> Result<usize>;
}

scan_input! {
    /// What [`DataSourcePartitionDataCallbacks::partition_data`] works with: what a downstream
    /// operator wants to know about the batch just produced. Valid for the callback.
    pub struct DataSourcePartitionDataInput<'a, T>(ffi::duckdb_v2_data_source_partition_data_info_handle) {
        bind_data = ffi::duckdb_v2_data_source_partition_data_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_partition_data_get_global_state,
    }
}

impl<'a, T: ?Sized> DataSourcePartitionDataInput<'a, T> {
    /// Return whether a downstream operator needs this batch's ordering position.
    pub fn requires_batch_index(&self) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_data_source_partition_data_requires_batch_index,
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
            ffi::duckdb_v2_data_source_partition_data_requires_partition_columns,
            self.info,
            RET
        )
    }

    /// Return the number of partitioning columns values are requested for.
    ///
    /// Zero when [`requires_partition_columns`](Self::requires_partition_columns) is false.
    pub fn partition_column_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_data_source_partition_data_get_partition_column_count,
            self.info,
            RET
        )
        .map(|column_count| column_count as usize)
    }

    /// Map a requested partitioning column to its bind-declared column index.
    pub fn partition_column_index(&self, partition_index: usize) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_data_source_partition_data_get_partition_column_index,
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
    /// index, so [`DataSourcePartitionDataCallbacks::partition_data`] must return a new
    /// index whenever these values change.
    pub fn set_partition_value(&self, partition_index: usize, value: &Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_data_source_partition_data_set_partition_value,
            self.info,
            partition_index as u64,
            value.handle
        )
    }
}

impl<T: DataSourcePartitionDataCallbacks, I> DataSourceBuilder<T, I> {
    /// Report the position and partitioning values of each batch through [`DataSourcePartitionDataCallbacks`].
    ///
    /// Without this DuckDB scans on one thread where the insertion order matters.
    pub fn with_partition_data(mut self) -> Self {
        self.callbacks.partition_data = callback_trampoline! {
            T = DataSourcePartitionDataCallbacks,
            args = (info: ffi::duckdb_v2_data_source_partition_data_info_handle),
            exec = partition_data_callback,
        };
        self
    }
}

fn partition_data_callback<T: DataSourcePartitionDataCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_partition_data_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_partition_data_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_partition_data_get_local_state,
        info
    )?;
    let input = DataSourcePartitionDataInput::new(info);

    let batch_index = T::partition_data(user_data, context, input, local_state)?;

    // DuckDB validates the batch index on every call, whether or not a
    // downstream operator ends up using it.
    check_api_call!(
        ffi::duckdb_v2_data_source_partition_data_set_batch_index,
        info,
        batch_index as u64
    )
}
