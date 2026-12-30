use std::collections::HashMap;

use super::{
    AggregateCallbacks, bind::bind_callback, combine::combine_callback, destroy::drop_callback,
    finalize::finalize_callback, init::init_callback, size::size_callback, update::update_callback,
};
use crate::{
    Result,
    builder_helpers::{OpaqueHandle, callback_trampoline, register_callback},
    check_api_call,
    connection::{FunctionRegistrar, HasFactory},
    enums::AggregateFunctionProperty,
    ffi,
    handles::AggregateFunctionBuilderHandle,
    raw::RawExt,
    signature::SignatureBuilder,
    value::Value,
};

/// Builds and registers a user-defined aggregate function.
#[derive(Debug)]
pub struct AggregateFunctionBuilder<T: AggregateCallbacks> {
    name: String,
    signature: SignatureBuilder,
    pub(super) properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    generic_properties: HashMap<String, Value>,
    user_data: OpaqueHandle<T>,
    pub(super) update_callback: ffi::duckdb_v2_aggregate_function_update_callback_fn,
    pub(super) finalize_callback: ffi::duckdb_v2_aggregate_function_finalize_callback_fn,
    pub(super) stats_callback: ffi::duckdb_v2_aggregate_function_stats_callback_fn,
    pub(super) destroy_callback: ffi::duckdb_v2_aggregate_function_destroy_callback_fn,
}

impl<T: AggregateCallbacks> AggregateFunctionBuilder<T> {
    /// Create a builder from a name, signature, and callback implementation.
    ///
    /// States that need no drop register no destroy callback, which lets DuckDB stream running window aggregates.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        let destroy_callback: ffi::duckdb_v2_aggregate_function_destroy_callback_fn =
            if std::mem::needs_drop::<T::StateItem>() {
                callback_trampoline! {
                    T = AggregateCallbacks,
                    context = none,
                    args = (info: ffi::duckdb_v2_aggregate_function_destroy_info_handle),
                    exec = drop_callback,
                }
            } else {
                None
            };

        Self {
            name: name.into(),
            signature,
            properties: HashMap::new(),
            generic_properties: HashMap::new(),
            user_data: OpaqueHandle::new(implementation),
            update_callback: callback_trampoline! {
                T = AggregateCallbacks,
                context = none,
                args = (info: ffi::duckdb_v2_aggregate_function_update_info_handle),
                exec = update_callback,
            },
            finalize_callback: callback_trampoline! {
                T = AggregateCallbacks,
                context = none,
                args = (info: ffi::duckdb_v2_aggregate_function_finalize_info_handle),
                exec = finalize_callback,
            },
            stats_callback: None,
            destroy_callback,
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: impl Into<AggregateFunctionProperty>) -> Self {
        let (key, value) = item.into().into();
        self.properties.insert(key, value);
        self
    }

    /// Set a named property read by the engine or extensions, e.g. `duckdb.aggregate.non_null_selector_domain`.
    pub fn set_generic_property(mut self, key: impl Into<String>, value: Value) -> Self {
        self.generic_properties.insert(key.into(), value);
        self
    }

    fn build(&mut self, handle: &AggregateFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        let signature = check_api_call!(ffi::duckdb_v2_aggregate_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_aggregate_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        for (key, value) in &self.properties {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_property,
                handle.raw(),
                *key,
                *value
            )?;
        }

        for (key, value) in &self.generic_properties {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_generic_property,
                handle.raw(),
                key.as_ptr().cast(),
                key.len() as u64,
                value.raw()
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        self.register_required_callbacks(handle)?;
        self.register_optional_callbacks(handle)
    }

    fn register_required_callbacks(&self, handle: &AggregateFunctionBuilderHandle) -> Result<()> {
        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_bind_callback,
            handle = handle.raw(),
            args = (
                info: ffi::duckdb_v2_function_bind_info_handle,
                result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
            ),
            exec = bind_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_init_callback,
            handle.raw(),
            Some(init_callback::<T>)
        )?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_size_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_size_info_handle),
            exec = size_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_update_callback,
            handle.raw(),
            self.update_callback
        )?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_combine_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_combine_info_handle),
            exec = combine_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_finalize_callback,
            handle.raw(),
            self.finalize_callback
        )
    }

    fn register_optional_callbacks(&self, handle: &AggregateFunctionBuilderHandle) -> Result<()> {
        if self.destroy_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_destroy_callback,
                handle.raw(),
                self.destroy_callback
            )?;
        }

        if self.stats_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_stats_callback,
                handle.raw(),
                self.stats_callback
            )?;
        }

        Ok(())
    }

    /// Register through a connection or extension, consuming the builder.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let handle = link.create_aggregate_function_handle()?;

        self.build(&handle, link)?;

        link.register_aggregate_function(handle)
    }
}
