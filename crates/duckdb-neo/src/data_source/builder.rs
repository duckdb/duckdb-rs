use alloc::sync::Arc;
use core::marker::PhantomData;

use super::{
    DataSourceCallbacks, exec::exec_callback, init_global::init_global_callback, init_local::init_local_callback,
};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, share_opaque},
    check_api_call,
    connection::HasFactory,
    ffi,
    handles::DataSourceHandle,
    raw::RawExt,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) progress: ffi::duckdb_v2_data_source_progress_callback_fn,
    pub(super) metrics: ffi::duckdb_v2_data_source_metrics_callback_fn,
    pub(super) partition_data: ffi::duckdb_v2_data_source_partition_data_callback_fn,
    pub(super) claim_batch: ffi::duckdb_v2_data_source_claim_batch_callback_fn,
}

/// Builds a data source, for a [`TableFunctionBuilder`](crate::table_function::TableFunctionBuilder) to scan with.
///
/// `I` holds the implementation. It is `()` for a
/// [`CopyDataSourceBuilder`](crate::copy_function::CopyDataSourceBuilder), whose copy function supplies it.
#[derive(Debug)]
pub struct DataSourceBuilder<T, I = Arc<T>> {
    pub(crate) implementation: I,
    // Invariant, so that the callbacks set for one `T` cannot be used with the bind data of another.
    marker: PhantomData<fn(T) -> T>,
    init_global_callback: ffi::duckdb_v2_data_source_init_global_callback_fn,
    init_local_callback: ffi::duckdb_v2_data_source_init_local_callback_fn,
    exec_callback: ffi::duckdb_v2_data_source_exec_callback_fn,
    pub(super) callbacks: OptionalCallbacks,
}

impl<T: DataSourceCallbacks> DataSourceBuilder<T> {
    /// Create a builder that scans with `implementation`.
    pub fn new(implementation: T) -> Self {
        Self::with_implementation(Arc::new(implementation))
    }
}

impl<T: DataSourceCallbacks> Default for DataSourceBuilder<T, ()> {
    fn default() -> Self {
        Self::with_implementation(())
    }
}

impl<T: DataSourceCallbacks, I> DataSourceBuilder<T, I> {
    fn with_implementation(implementation: I) -> Self {
        Self {
            implementation,
            marker: PhantomData,
            init_global_callback: callback_trampoline! {
                T = DataSourceCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
                exec = init_global_callback,
            },
            init_local_callback: callback_trampoline! {
                T = DataSourceCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
                exec = init_local_callback,
            },
            exec_callback: callback_trampoline! {
                T = DataSourceCallbacks,
                args = (info: ffi::duckdb_v2_data_source_exec_info_handle),
                exec = exec_callback,
            },
            callbacks: OptionalCallbacks::default(),
        }
    }
}

impl<T, I> DataSourceBuilder<T, I> {
    pub(crate) fn build<F: HasFactory + ?Sized>(&self, link: &F, implementation: &Arc<T>) -> Result<DataSourceHandle> {
        let data_source = DataSourceHandle::create(link)?;
        let handle = data_source.raw();
        let OptionalCallbacks {
            progress,
            metrics,
            partition_data,
            claim_batch,
        } = self.callbacks;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_user_data,
            handle,
            &mut share_opaque(implementation)
        )?;
        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_global_callback,
            handle,
            self.init_global_callback
        )?;
        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_local_callback,
            handle,
            self.init_local_callback
        )?;
        check_api_call!(ffi::duckdb_v2_data_source_set_exec_callback, handle, self.exec_callback)?;
        check_api_call!(ffi::duckdb_v2_data_source_set_progress_callback, handle, progress)?;
        check_api_call!(ffi::duckdb_v2_data_source_set_metrics_callback, handle, metrics)?;
        check_api_call!(
            ffi::duckdb_v2_data_source_set_partition_data_callback,
            handle,
            partition_data
        )?;
        check_api_call!(ffi::duckdb_v2_data_source_set_claim_batch_callback, handle, claim_batch)?;

        Ok(data_source)
    }
}

/// ```compile_fail,E0308
/// use std::marker::PhantomData;
///
/// use duckdb_neo::copy_function::CopyDataSourceBuilder;
///
/// struct Source<T>(PhantomData<T>);
///
/// fn coerce(
///     builder: CopyDataSourceBuilder<Source<fn(&'static u8)>>,
/// ) -> CopyDataSourceBuilder<Source<for<'a> fn(&'a u8)>> {
///     builder
/// }
/// ```
#[cfg(doctest)]
struct BuilderIsInvariant;
