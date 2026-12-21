//! User-defined scalar functions.
//!
//! Use [`MicroScalar`] for typed unary closures, or implement [`ScalarCallbacks`]
//! to evaluate input chunks into an output vector.
//! Register with [`ScalarFunctionBuilder`]; opt into binding and worker-local
//! state with [`ScalarBindCallbacks`] and [`ScalarInitCallbacks`]. Functions whose concrete
//! result type depends on the arguments implement [`ScalarResolveTypesCallbacks`]
//! on top.

use std::any::Any;
use std::collections::HashMap;

use crate::ffi;

use crate::bound::Bound;
use crate::builder_helpers::{ArgCount, OpaqueHandle, register_callback};
use crate::data_chunk::{RowCount, VectorCollection};
use crate::enums::{FunctionMonotonicity, FunctionProperty};
use crate::handles::ScalarFunctionBuilderHandle;
use crate::signature::SignatureBuilder;
use crate::value::Value;
use crate::vector::{Access, Unknown, Vector};
use crate::{
    Result,
    builder_helpers::get_callback_data,
    check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    raw::RawExt,
};

mod bind;
mod init;
mod micro;
mod resolve_types;
mod stats;

pub use bind::{ScalarBindCallbacks, ScalarBindInput};
pub use init::{ScalarInitCallbacks, ScalarInitInput};
pub use micro::MicroScalar;
pub use resolve_types::{ScalarResolveTypesCallbacks, ScalarResolveTypesInput};
pub use stats::{ScalarStatsCallbacks, ScalarStatsInput};

/// Callback lifecycle for a user-defined scalar function.
///
/// Binding and worker initialization are opt-in through the builder.
pub trait ScalarCallbacks: Send + Sync + 'static {
    /// Immutable binding data; `PartialEq` determines bound call-site equality.
    type BindData: Any + Send + Sync + PartialEq;
    /// Worker-local data shared across execution batches.
    type InitData: Any + Send;

    /// Write exactly `vectors.row_count()?` rows, possibly one for all-constant inputs.
    /// `init_data` is `None` without [`ScalarFunctionBuilder::with_init`].
    fn exec(
        &self,
        context: &Context,
        input: ScalarExecInput<'_, Self>,
        init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()>;
}

fn exec_arg(info: *mut std::ffi::c_void, index: usize) -> Result<ffi::duckdb_v2_vector_handle> {
    check_api_call!(
        ffi::duckdb_v2_scalar_function_exec_get_arg,
        info.cast(),
        index as u64,
        RET
    )
}

fn exec_callback<T: ScalarCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_scalar_function_exec_get_bind_data,
        info
    )?;
    let init_data = get_callback_data!(
        Option<&mut T::InitData>,
        ffi::duckdb_v2_scalar_function_exec_get_init_data,
        info
    )?;

    let result_handle = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
    let result_type_id = bound.map(|bound| bound.result_type_id(result_handle)).transpose()?;
    // SAFETY: the result type of a call site never changes.
    let result_vec = unsafe { Vector::from_known_handle(&result_handle, Access::Writable, None, result_type_id) }?;

    let arg_count = Bound::arg_count(bound, || {
        ArgCount::from_func(|pf, pv, nf, nv| {
            check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_arg_count, info, pf, pv, nf, nv)
        })
        .map(|counts| counts.total())
    })?;
    let type_ids = bound
        .map(|bound| bound.arg_type_ids(info.cast(), exec_arg))
        .transpose()?;
    let row_count = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;

    // SAFETY: DuckDB keeps the exec info and its arguments alive until this callback returns,
    // and the call site's bind data keeps its argument types.
    let mut collection = unsafe {
        VectorCollection::arguments(
            info.cast(),
            arg_count,
            exec_arg,
            type_ids,
            Access::Exclusive,
            RowCount::Fixed(row_count),
        )
    };

    let input = ScalarExecInput { bound };
    T::exec(user_data, context, input, init_data, &mut collection, result_vec)
}

/// What [`ScalarCallbacks::exec`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarExecInput<'a, T: ScalarCallbacks + ?Sized> {
    bound: Option<&'a Bound<T::BindData>>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarExecInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }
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
    bind_callback: ffi::duckdb_v2_scalar_function_bind_callback_fn,
    init_callback: ffi::duckdb_v2_scalar_function_init_callback_fn,
    resolve_types_callback: ffi::duckdb_v2_scalar_function_resolve_types_callback_fn,
    stats_callback: ffi::duckdb_v2_scalar_function_stats_callback_fn,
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
            bind_callback: None,
            init_callback: None,
            resolve_types_callback: None,
            stats_callback: None,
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
    /// Override it per call with [`ScalarBindInput::set_argument_monotonicity`].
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

        if self.bind_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_bind_callback,
                handle.raw(),
                self.bind_callback
            )?;
        }
        if self.init_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_init_callback,
                handle.raw(),
                self.init_callback
            )?;
        }

        register_callback! {
            T = ScalarCallbacks,
            cb = ffi::duckdb_v2_scalar_function_set_exec_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
            exec = exec_callback,
        }?;

        // Only registered through `with_resolve_types`, so that DuckDB rejects
        // an ANY return type no callback resolves.
        if self.resolve_types_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_resolve_types_callback,
                handle.raw(),
                self.resolve_types_callback
            )?;
        }

        if self.stats_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_stats_callback,
                handle.raw(),
                self.stats_callback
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

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
