use std::{collections::HashMap, sync::Arc};

use super::{TableFunctionCallbacks, TableVirtualColumn, bind::bind_callback};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, share_opaque},
    check_api_call,
    connection::{FunctionRegistrar, HasFactory},
    data_source::DataSourceBuilder,
    enums::TableFunctionProperty,
    ffi,
    handles::TableFunctionBuilderHandle,
    raw::RawExt,
    signature::SignatureBuilder,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) to_string: ffi::duckdb_v2_table_function_to_string_callback_fn,
    pub(super) filter_pushdown: ffi::duckdb_v2_table_function_filter_pushdown_callback_fn,
    pub(super) partitioning: ffi::duckdb_v2_table_function_partitioning_callback_fn,
    pub(super) stats: ffi::duckdb_v2_table_function_stats_callback_fn,
    pub(super) get_bind_info: ffi::duckdb_v2_table_function_get_bind_info_callback_fn,
}

/// Builds and registers a user-defined table function.
#[derive(Debug)]
pub struct TableFunctionBuilder<T, I = Arc<T>> {
    pub(crate) name: String,
    signature: SignatureBuilder,
    pub(super) data_source: DataSourceBuilder<T, I>,
    bind_callback: ffi::duckdb_v2_table_function_bind_callback_fn,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    projection_pushdown: bool,
    pub(super) virtual_columns: Vec<TableVirtualColumn>,
    pub(super) callbacks: OptionalCallbacks,
}

impl<T: TableFunctionCallbacks, I> TableFunctionBuilder<T, I> {
    /// Create a builder for a function that scans with `data_source`, whose implementation also binds it.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, data_source: DataSourceBuilder<T, I>) -> Self {
        TableFunctionBuilder {
            name: name.into(),
            signature,
            data_source,
            bind_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (
                    info: ffi::duckdb_v2_function_bind_info_handle,
                    result: ffi::duckdb_v2_table_function_bind_info_handle,
                ),
                exec = bind_callback,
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

impl<T, I> TableFunctionBuilder<T, I> {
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

        let data_source = self.data_source.build(link, implementation)?;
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

    pub(crate) fn register_with<C: FunctionRegistrar>(mut self, link: &C, implementation: &Arc<T>) -> Result<()> {
        let handle = link.create_table_function_handle()?;
        self.build(&handle, link, implementation)?;

        link.register_table_function_handle(handle)
    }
}

impl<T> TableFunctionBuilder<T> {
    /// Register through a connection, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let implementation = Arc::clone(&self.data_source.implementation);
        self.register_with(link, &implementation)
    }
}
