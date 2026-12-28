use std::{collections::HashMap, sync::Arc};

use super::{
    TableFunctionCallbacks, TableVirtualColumn, bind::bind_callback, exec::exec_callback,
    init_global::init_global_callback, init_local::init_local_callback,
};
use crate::{
    Error, Result,
    builder_helpers::{callback_trampoline, share_opaque},
    check_api_call,
    connection::{FunctionRegistrar, HasFactory},
    enums::TableFunctionProperty,
    ffi,
    handles::{DataSourceHandle, TableFunctionBuilderHandle},
    raw::RawExt,
    signature::SignatureBuilder,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) progress: ffi::duckdb_v2_data_source_progress_callback_fn,
    pub(super) metrics: ffi::duckdb_v2_data_source_metrics_callback_fn,
    pub(super) to_string: ffi::duckdb_v2_table_function_to_string_callback_fn,
    pub(super) filter_pushdown: ffi::duckdb_v2_table_function_filter_pushdown_callback_fn,
    pub(super) partition_data: ffi::duckdb_v2_data_source_partition_data_callback_fn,
    pub(super) partitioning: ffi::duckdb_v2_table_function_partitioning_callback_fn,
    pub(super) stats: ffi::duckdb_v2_table_function_stats_callback_fn,
    pub(super) claim_batch: ffi::duckdb_v2_data_source_claim_batch_callback_fn,
    pub(super) get_bind_info: ffi::duckdb_v2_table_function_get_bind_info_callback_fn,
}

/// Builds and registers a user-defined table function.
#[derive(Debug)]
pub struct TableFunctionBuilder<T> {
    pub(crate) name: String,
    signature: SignatureBuilder,
    implementation: Option<Arc<T>>,
    bind_callback: ffi::duckdb_v2_table_function_bind_callback_fn,
    init_local_callback: ffi::duckdb_v2_data_source_init_local_callback_fn,
    init_global_callback: ffi::duckdb_v2_data_source_init_global_callback_fn,
    exec_callback: ffi::duckdb_v2_data_source_exec_callback_fn,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    projection_pushdown: bool,
    pub(super) virtual_columns: Vec<TableVirtualColumn>,
    pub(super) callbacks: OptionalCallbacks,
}

impl<T: TableFunctionCallbacks> TableFunctionBuilder<T> {
    /// Create a builder from a name, signature, and callback implementation.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        Self::with_implementation(name.into(), signature, Some(Arc::new(implementation)))
    }

    /// Create a `COPY FROM` reader; `signature` must require just the path, as `VARCHAR` or `ANY`.
    /// SQL can also call the reader by `name`, for which `read_<format>` is recommended.
    pub fn for_copy(name: impl Into<String>, signature: SignatureBuilder) -> Self {
        Self::with_implementation(name.into(), signature, None)
    }

    fn with_implementation(name: String, signature: SignatureBuilder, implementation: Option<Arc<T>>) -> Self {
        TableFunctionBuilder {
            name,
            signature,
            implementation,
            bind_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (
                    info: ffi::duckdb_v2_function_bind_info_handle,
                    result: ffi::duckdb_v2_table_function_bind_info_handle,
                ),
                exec = bind_callback,
            },
            init_local_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
                exec = init_local_callback,
            },
            init_global_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
                exec = init_global_callback,
            },
            exec_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_exec_info_handle),
                exec = exec_callback,
            },
            properties: HashMap::new(),
            projection_pushdown: false,
            virtual_columns: Vec::new(),
            callbacks: OptionalCallbacks::default(),
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: TableFunctionProperty) -> Self {
        let (key, value) = item.into();
        self.properties.insert(key, value);
        self
    }

    /// Enable or disable projection pushdown.
    ///
    /// When enabled, the init and exec inputs report only requested columns and map
    /// them back to the bind-declared schema. Execution output contains those
    /// projected columns in the reported order.
    pub fn with_projection_pushdown(mut self, projection_pushdown: bool) -> Self {
        self.projection_pushdown = projection_pushdown;
        self
    }
}

impl<T> TableFunctionBuilder<T> {
    fn build(
        &mut self,
        handle: &TableFunctionBuilderHandle,
        link: &dyn HasFactory,
        implementation: &Arc<T>,
    ) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        let signature = check_api_call!(ffi::duckdb_v2_table_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_table_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        for (key, value) in &self.properties {
            check_api_call!(ffi::duckdb_v2_table_function_set_property, handle.raw(), *key, *value)?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_projection_pushdown,
            handle.raw(),
            self.projection_pushdown
        )?;

        for virtual_column in &self.virtual_columns {
            check_api_call!(
                ffi::duckdb_v2_table_function_add_virtual_column,
                handle.raw(),
                (*virtual_column).into()
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_user_data,
            handle.raw(),
            &mut share_opaque(implementation)
        )?;

        let data_source = self.build_data_source(link)?;
        check_api_call!(
            ffi::duckdb_v2_table_function_set_data_source,
            handle.raw(),
            data_source.raw()
        )?;

        check_api_call!(
            ffi::duckdb_v2_table_function_set_bind_callback,
            handle.raw(),
            self.bind_callback
        )?;

        self.register_optional_callbacks(handle)
    }

    fn build_data_source(&self, link: &dyn HasFactory) -> Result<DataSourceHandle> {
        // Without user data of its own, the data source's callbacks read the table function's.
        let data_source = DataSourceHandle::create(link)?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_local_callback,
            data_source.raw(),
            self.init_local_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_global_callback,
            data_source.raw(),
            self.init_global_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_exec_callback,
            data_source.raw(),
            self.exec_callback
        )?;

        // Only registered through `with_progress`: once a callback is set,
        // DuckDB reports 0% instead of unknown progress when it sets no value.
        if self.callbacks.progress.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_progress_callback,
                data_source.raw(),
                self.callbacks.progress
            )?;
        }

        // Partitioning requires partition data, which also controls batch ordering.
        if self.callbacks.partition_data.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_partition_data_callback,
                data_source.raw(),
                self.callbacks.partition_data
            )?;
        }

        if self.callbacks.claim_batch.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_claim_batch_callback,
                data_source.raw(),
                self.callbacks.claim_batch
            )?;
        }

        if self.callbacks.metrics.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_metrics_callback,
                data_source.raw(),
                self.callbacks.metrics
            )?;
        }

        Ok(data_source)
    }

    fn register_optional_callbacks(&self, handle: &TableFunctionBuilderHandle) -> Result<()> {
        // Only registered through `with_filter_pushdown`, so that DuckDB does
        // not ask a function that cannot claim any filter.
        if self.callbacks.filter_pushdown.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_filter_pushdown_callback,
                handle.raw(),
                self.callbacks.filter_pushdown
            )?;
        }

        if self.callbacks.partitioning.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_partitioning_callback,
                handle.raw(),
                self.callbacks.partitioning
            )?;
        }

        if self.callbacks.get_bind_info.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_get_bind_info_callback,
                handle.raw(),
                self.callbacks.get_bind_info
            )?;
        }

        if self.callbacks.stats.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_stats_callback,
                handle.raw(),
                self.callbacks.stats
            )?;
        }

        if self.callbacks.to_string.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_to_string_callback,
                handle.raw(),
                self.callbacks.to_string
            )?;
        }

        Ok(())
    }

    fn register_as<C: FunctionRegistrar>(mut self, link: &C, implementation: &Arc<T>) -> Result<()> {
        let handle = link.create_table_function_handle()?;
        self.build(&handle, link, implementation)?;

        link.register_table_function_handle(handle)
    }

    pub(crate) fn register_reader<C: FunctionRegistrar>(self, link: &C, implementation: &Arc<T>) -> Result<()> {
        if self.implementation.is_some() {
            return Err(Error::invalid_input(format!(
                "the copy function supplies the implementation of its reader {:?}: create it with `for_copy`",
                self.name
            )));
        }
        self.register_as(link, implementation)
    }

    /// Register through a connection, consuming the builder.
    /// Returns an error for a [`for_copy`](Self::for_copy) reader, which its copy function registers.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let Some(implementation) = self.implementation.take() else {
            return Err(Error::invalid_input(format!(
                "table function {:?} has no implementation: register it through a `CopyFunctionBuilder`",
                self.name
            )));
        };
        self.register_as(link, &implementation)
    }
}
