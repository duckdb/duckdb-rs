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

use crate::bind_arguments::ArgumentCounts;
use crate::bind_arguments::BindArguments;
use crate::builder_helpers::{
    ArgCount, OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, into_opaque_eq, register_callback,
};
use crate::data_chunk::{RowCount, VectorCollection};
use crate::enums::{FunctionMonotonicity, FunctionPropertyStability, ScalarFunctionProperty};
use crate::handles::ScalarFunctionBuilderHandle;
use crate::logical_type::LogicalType;
use crate::signature::SignatureBuilder;
use crate::stats::Stats;
use crate::value::Value;
use crate::vector::{Access, Unknown, Vector};
use crate::{
    Result, check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    raw::{FromRaw, RawExt},
};

mod micro;
pub use micro::MicroScalar;

/// What a stats callback reads about the call's arguments; borrowed for the callback only.
#[derive(Debug)]
pub struct ScalarStatsHandle<'a>(&'a ffi::duckdb_v2_scalar_function_stats_info_handle);

impl<'a> ScalarStatsHandle<'a> {
    /// Return the argument counts as the bind callback saw them; [`Self::arg_stats`] takes indices below their total.
    pub fn argument_counts(&self) -> Result<ArgumentCounts> {
        ArgumentCounts::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_stats_get_arg_count,
                *self.0,
                pf,
                pv,
                nf,
                nv
            )
        })
    }

    /// Return the read-only statistics of the argument at `index`.
    pub fn arg_stats(&self, index: usize) -> Result<Stats<'a>> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_stats_get_arg_stats,
            *self.0,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns; the handle's lifetime keeps them from escaping.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    }

    /// Narrow the result statistics through the declared monotonicity, as DuckDB does without a stats callback.
    /// Returns `false` when an argument is unbounded, its monotonicity is unknown, or a bound maps to NULL.
    pub fn propagate_monotone_bounds(&self) -> Result<bool> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_stats_propagate_monotone_bounds,
            *self.0,
            RET
        )
    }
}

/// Per-call overrides a bind callback can apply; borrowed for the callback only.
#[derive(Debug)]
pub struct ScalarBindHandle<'a>(&'a ffi::duckdb_v2_scalar_function_bind_info_handle);

impl ScalarBindHandle<'_> {
    /// Replace this call with `name` from the function's schema, passed the arguments at `indexes` in order.
    /// The replacement's overload, return type, bind data and properties apply; this bind's data is discarded.
    pub fn replace_call(&self, name: impl AsRef<str>, indexes: &[usize]) -> Result<()> {
        let name = name.as_ref();
        let indexes: Vec<u64> = indexes.iter().map(|&index| index as u64).collect();

        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_replace_call,
            *self.0,
            name.as_ptr().cast(),
            name.len() as u64,
            indexes.as_ptr(),
            indexes.len() as u64
        )
    }

    /// Override the registered stability for this call only.
    pub fn set_stability(&self, stability: FunctionPropertyStability) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_set_property,
            *self.0,
            ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_STABILITY,
            stability.into()
        )
    }

    /// Override the registered monotonicity in the argument at `index` for this call only.
    pub fn set_argument_monotonicity(&self, index: usize, monotonicity: FunctionMonotonicity) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_bind_set_argument_monotonicity,
            *self.0,
            index as u64,
            monotonicity.into()
        )
    }
}

fn resolve_types_callback<T: ScalarResolveTypesCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_scalar_function_resolve_types_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;
    let arguments = BindArguments::new(&info);
    let return_type = T::resolve_types(user_data, context, arguments)?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_resolve_types_set_return_type,
        result,
        return_type.handle
    )
}

fn bind_callback<T: ScalarBindCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_scalar_function_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;
    let arguments = BindArguments::new(&info);
    let data = T::bind(user_data, context, arguments, ScalarBindHandle(&result))?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_bind_set_bind_data,
        result,
        &mut into_opaque_eq(data)
    )
}

fn init_callback<T: ScalarInitCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_init_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&T::BindData>,
        ffi::duckdb_v2_scalar_function_init_get_bind_data,
        info
    )?;
    let result = T::init(user_data, context, bind_data)?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_init_set_init_data,
        info,
        &mut into_opaque(result)
    )
}

fn exec_callback<T: ScalarCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&T::BindData>,
        ffi::duckdb_v2_scalar_function_exec_get_bind_data,
        info
    )?;
    let init_data = get_callback_data!(
        Option<&mut T::InitData>,
        ffi::duckdb_v2_scalar_function_exec_get_init_data,
        info
    )?;

    let result_handle = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
    let result_vec = Vector::from_handle(&result_handle, Access::Writable)?;

    let arg_count = ArgCount::from_func(|pf, pv, nf, nv| {
        check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_arg_count, info, pf, pv, nf, nv)
    })?;
    let row_count = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;

    let mut handles = Vec::with_capacity(arg_count.total());
    for i in 0..arg_count.total() {
        let handle = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_arg, info, i as u64, RET)?;
        handles.push(handle);
    }

    let mut collection = VectorCollection::new(handles, Access::Exclusive, RowCount::Fixed(row_count));

    T::exec(user_data, context, bind_data, init_data, &mut collection, result_vec)?;

    Ok(())
}

fn stats_callback<T: ScalarStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_stats_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&T::BindData>,
        ffi::duckdb_v2_scalar_function_stats_get_bind_data,
        info
    )?;

    let mut stats = check_api_call!(ffi::duckdb_v2_scalar_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    T::stats(user_data, context, bind_data, &mut stats, ScalarStatsHandle(&info))
}

/// Builds and registers a user-defined scalar function.
#[derive(Debug)]
pub struct ScalarFunctionBuilder<T: ScalarCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    argument_monotonicity: HashMap<usize, FunctionMonotonicity>,
    generic_properties: HashMap<String, Value>,
    user_data: OpaqueHandle<T>,
    schema: Option<String>,
    bind_callback: ffi::duckdb_v2_scalar_function_bind_callback_fn,
    init_callback: ffi::duckdb_v2_scalar_function_init_callback_fn,
    resolve_types_callback: ffi::duckdb_v2_scalar_function_resolve_types_callback_fn,
    stats_callback: ffi::duckdb_v2_scalar_function_stats_callback_fn,
}

impl<T: ScalarBindCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarBindCallbacks::bind`] for each call site.
    pub fn with_bind(mut self) -> Self {
        self.bind_callback = callback_trampoline! {
            T = ScalarBindCallbacks,
            args = (
                info: ffi::duckdb_v2_function_bind_info_handle,
                result: ffi::duckdb_v2_scalar_function_bind_info_handle,
            ),
            exec = bind_callback,
        };
        self
    }
}

impl<T: ScalarInitCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarInitCallbacks::init`] for each executing worker.
    pub fn with_init(mut self) -> Self {
        self.init_callback = callback_trampoline! {
            T = ScalarInitCallbacks,
            args = (info: ffi::duckdb_v2_scalar_function_init_info_handle),
            exec = init_callback,
        };
        self
    }
}

impl<T: ScalarResolveTypesCallbacks> ScalarFunctionBuilder<T> {
    /// Resolve the return type per call site, enabling [`ScalarResolveTypesCallbacks`].
    ///
    /// Required when the signature declares an ANY return type: DuckDB rejects
    /// the registration without it.
    pub fn with_resolve_types(mut self) -> Self {
        self.resolve_types_callback = callback_trampoline! {
            T = ScalarResolveTypesCallbacks,
            args = (
                info: ffi::duckdb_v2_function_bind_info_handle,
                result: ffi::duckdb_v2_scalar_function_resolve_types_info_handle,
            ),
            exec = resolve_types_callback,
        };
        self
    }
}

impl<T: ScalarStatsCallbacks> ScalarFunctionBuilder<T> {
    /// Enable [`ScalarStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.stats_callback = callback_trampoline! {
            T = ScalarStatsCallbacks,
            args = (info: ffi::duckdb_v2_scalar_function_stats_info_handle),
            exec = stats_callback,
        };
        self
    }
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
    pub fn set_property(mut self, item: ScalarFunctionProperty) -> Self {
        let (key, value) = item.into();
        self.properties.insert(key, value);
        self
    }

    /// Set a named property read by the engine or extensions, e.g. `duckdb.collation.combinable`.
    pub fn set_generic_property(mut self, key: impl Into<String>, value: Value) -> Self {
        self.generic_properties.insert(key.into(), value);
        self
    }

    /// Declare how the result changes with the argument at `index`; [`ScalarBindHandle`] can override it per call.
    /// A monotonicity the function does not have produces wrong query results.
    pub fn set_argument_monotonicity(mut self, index: usize, monotonicity: FunctionMonotonicity) -> Self {
        self.argument_monotonicity.insert(index, monotonicity);
        self
    }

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

        if let Some(schema) = self.schema.as_ref() {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_set_schema,
                handle.raw(),
                schema.as_ptr().cast(),
                schema.len() as u64
            )?;
        }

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

/// Callback lifecycle for a user-defined scalar function.
///
/// Binding and worker initialization are opt-in through the builder.
pub trait ScalarCallbacks: Send + Sync + 'static {
    /// Immutable binding data; `PartialEq` determines bound call-site equality.
    type BindData: Any + Send + Sync + PartialEq;
    /// Worker-local data shared across execution batches.
    type InitData: Any + Send;

    /// Write exactly `vectors.row_count()?` rows, possibly one for all-constant inputs.
    /// Data is `None` when its bind or init callback was not enabled.
    fn exec(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()>;
}

/// Creates call-site data when enabled with [`ScalarFunctionBuilder::with_bind`].
pub trait ScalarBindCallbacks: ScalarCallbacks {
    /// **Bind:** validate a call site and create data shared by later phases.
    /// `handle` overrides properties of this call or replaces it with another function.
    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData>;
}

/// Creates worker-local data when enabled with [`ScalarFunctionBuilder::with_init`].
pub trait ScalarInitCallbacks: ScalarCallbacks {
    /// **Initialize:** create worker-local data; bind data is `None` without `with_bind`.
    fn init(&self, context: &Context, bind_data: Option<&Self::BindData>) -> Result<Self::InitData>;
}

/// Chooses the return type of each call site of a scalar function.
///
/// Implement this for functions whose result type depends on their arguments,
/// typically declared with an ANY return type in the signature. Enable the
/// callback with [`ScalarFunctionBuilder::with_resolve_types`]; it is ignored,
/// and never registered, without it.
pub trait ScalarResolveTypesCallbacks: ScalarCallbacks {
    /// **Resolve types:** return the concrete return type of a call site.
    ///
    /// Runs during query planning, before [`ScalarBindCallbacks::bind`] and before
    /// the arguments are cast to the parameter types, so
    /// [`BindArgument::logical_type`](crate::bind_arguments::BindArgument::logical_type)
    /// reports the types the caller passed.
    /// The returned type replaces the one declared in the signature.
    fn resolve_types(&self, context: &Context, arguments: BindArguments<'_>) -> Result<LogicalType>;
}

/// Narrows the statistics of a scalar function's result during query optimization.
///
/// Enable the callback with [`ScalarFunctionBuilder::with_stats`]; it is ignored,
/// and never registered, without it. DuckDB calls it for each bound call site, but
/// skips it when it can evaluate the call instead, such as when every argument is
/// a constant.
///
/// The result statistics start out unknown. Narrowing them is a guarantee DuckDB
/// uses to simplify the query: a result that breaks it produces wrong query results.
pub trait ScalarStatsCallbacks: ScalarCallbacks {
    /// **Stats:** narrow `stats`, reading the arguments' statistics through `handle`.
    /// Bind data is `None` without `with_bind`.
    fn stats<'a>(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        stats: &mut Stats<'a>,
        handle: ScalarStatsHandle<'a>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
