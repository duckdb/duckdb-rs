use std::collections::HashMap;

use super::{ScalarCallbacks, exec::exec_callback};
use crate::{
    Result,
    builder_helpers::{OpaqueHandle, callback_trampoline},
    check_api_call,
    connection::{FunctionRegistrar, HasFactory},
    enums::{FunctionMonotonicity, FunctionProperty},
    ffi,
    handles::ScalarFunctionBuilderHandle,
    raw::RawExt,
    signature::SignatureBuilder,
    value::Value,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) bind: ffi::duckdb_v2_scalar_function_bind_callback_fn,
    pub(super) init: ffi::duckdb_v2_scalar_function_init_callback_fn,
    pub(super) resolve_types: ffi::duckdb_v2_scalar_function_resolve_types_callback_fn,
    pub(super) stats: ffi::duckdb_v2_scalar_function_stats_callback_fn,
}

/// Builds and registers a user-defined scalar function.
#[derive(Debug)]
pub struct ScalarFunctionBuilder<T: ScalarCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    generic_properties: HashMap<String, Value>,
    argument_monotonicity: HashMap<usize, FunctionMonotonicity>,
    schema: Option<String>,
    user_data: OpaqueHandle<T>,
    pub(super) exec_callback: ffi::duckdb_v2_scalar_function_exec_callback_fn,
    pub(super) callbacks: OptionalCallbacks,
}

impl<T: ScalarCallbacks> ScalarFunctionBuilder<T> {
    /// Create a builder from a name, signature, and callback implementation.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        Self {
            name: name.into(),
            signature,
            properties: HashMap::new(),
            generic_properties: HashMap::new(),
            argument_monotonicity: HashMap::new(),
            schema: None,
            user_data: OpaqueHandle::new(implementation),
            exec_callback: callback_trampoline! {
                T = ScalarCallbacks,
                args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
                exec = exec_callback,
            },
            callbacks: OptionalCallbacks::default(),
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: FunctionProperty) -> Self {
        let (key, value) = item.into();
        self.properties.insert(key, value);
        self
    }

    /// Set a named property read by the engine or extensions, e.g. `duckdb.collation.combinable`.
    pub fn set_generic_property(mut self, key: impl Into<String>, value: Value) -> Self {
        self.generic_properties.insert(key.into(), value);
        self
    }

    /// Declare how the result changes with the argument at `index`; a wrong claim produces wrong query results.
    /// Override it per call with [`ScalarBindInput::set_argument_monotonicity`](super::ScalarBindInput::set_argument_monotonicity).
    pub fn set_argument_monotonicity(mut self, index: usize, monotonicity: FunctionMonotonicity) -> Self {
        self.argument_monotonicity.insert(index, monotonicity);
        self
    }

    /// Register in this schema of the system catalog, e.g. `collations`, instead of the default one.
    /// The schema must exist at registration.
    pub fn set_schema(mut self, schema: impl Into<String>) -> Self {
        self.schema = Some(schema.into());
        self
    }

    pub(crate) fn build(&mut self, handle: &ScalarFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        let signature = check_api_call!(ffi::duckdb_v2_scalar_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_scalar_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        check_api_call!(
            ffi::duckdb_v2_scalar_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        if let Some(schema) = &self.schema {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_schema,
                handle.raw(),
                schema.as_ptr().cast(),
                schema.len() as u64
            )?;
        }

        for (key, value) in &self.properties {
            check_api_call!(ffi::duckdb_v2_scalar_function_set_property, handle.raw(), *key, *value)?;
        }

        for (key, value) in &self.generic_properties {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_generic_property,
                handle.raw(),
                key.as_ptr().cast(),
                key.len() as u64,
                value.raw()
            )?;
        }

        for (index, monotonicity) in &self.argument_monotonicity {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_argument_monotonicity,
                handle.raw(),
                *index as u64,
                (*monotonicity).into()
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_scalar_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        check_api_call!(
            ffi::duckdb_v2_scalar_function_set_exec_callback,
            handle.raw(),
            self.exec_callback
        )?;

        self.register_optional_callbacks(handle)
    }

    fn register_optional_callbacks(&self, handle: &ScalarFunctionBuilderHandle) -> Result<()> {
        if self.callbacks.bind.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_bind_callback,
                handle.raw(),
                self.callbacks.bind
            )?;
        }
        if self.callbacks.init.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_init_callback,
                handle.raw(),
                self.callbacks.init
            )?;
        }

        // Only registered through `with_resolve_types`, so that DuckDB rejects
        // an ANY return type no callback resolves.
        if self.callbacks.resolve_types.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_resolve_types_callback,
                handle.raw(),
                self.callbacks.resolve_types
            )?;
        }

        if self.callbacks.stats.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_stats_callback,
                handle.raw(),
                self.callbacks.stats
            )?;
        }

        Ok(())
    }

    /// Register through a [`Connection`](crate::connection::Connection), consuming the builder
    /// and transferring ownership of its callback implementation to DuckDB.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let handle = link.create_scalar_function_handle()?;
        self.build(&handle, link)?;

        link.register_scalar_function(handle)
    }
}
