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
use std::marker::PhantomData;

use crate::ffi;

use crate::bind_arguments::{ArgumentCounts, BindArguments};
use crate::bound::Bound;
use crate::builder_helpers::{
    ArgCount, OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, into_opaque_eq, register_callback,
};
use crate::data_chunk::{RowCount, VectorCollection};
use crate::enums::FunctionProperty;
use crate::handles::ScalarFunctionBuilderHandle;
use crate::logical_type::LogicalType;
use crate::signature::SignatureBuilder;
use crate::stats::Stats;
use crate::vector::{Access, Unknown, Vector};
use crate::{
    Result, check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    raw::{FromRaw, RawExt},
};

mod micro;
pub use micro::MicroScalar;

fn resolve_types_callback<T: ScalarResolveTypesCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_scalar_function_resolve_types_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;
    let input = ScalarResolveTypesInput {
        arguments: BindArguments::new(&info),
    };
    let return_type = T::resolve_types(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_resolve_types_set_return_type,
        result,
        return_type.raw()
    )
}

fn bind_callback<T: ScalarBindCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_scalar_function_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;
    let arguments = BindArguments::new(&info);
    let arg_count = arguments.len()?;
    let data = T::bind(user_data, context, ScalarBindInput { arguments })?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_bind_set_bind_data,
        result,
        &mut into_opaque_eq(Bound::new(data, arg_count))
    )
}

fn init_callback<T: ScalarInitCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_init_get_user_data, info)?;
    let input = ScalarInitInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let result = T::init(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_scalar_function_init_set_init_data,
        info,
        &mut into_opaque(result)
    )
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

    let input = ScalarExecInput {
        info,
        bound,
        output: None,
    };
    T::exec(user_data, context, input, init_data, &mut collection)
}

fn stats_callback<T: ScalarStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_stats_get_user_data, info)?;

    let mut stats = check_api_call!(ffi::duckdb_v2_scalar_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let input = ScalarStatsInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::stats(user_data, context, input, &mut stats)
}

/// What [`ScalarResolveTypesCallbacks::resolve_types`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarResolveTypesInput<'a> {
    arguments: BindArguments<'a>,
}

impl<'a> ScalarResolveTypesInput<'a> {
    /// The arguments as the caller passed them, before they are cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }
}

/// What [`ScalarBindCallbacks::bind`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarBindInput<'a> {
    arguments: BindArguments<'a>,
}

impl<'a> ScalarBindInput<'a> {
    /// The arguments, cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }
}

/// What [`ScalarInitCallbacks::init`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarInitInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_scalar_function_init_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarInitInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_scalar_function_init_get_bind_data,
            self.info
        )
        .map(|bound| bound.map(|bound| &bound.data))
    }
}

/// What [`ScalarCallbacks::exec`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarExecInput<'a, T: ScalarCallbacks + ?Sized> {
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
    bound: Option<&'a Bound<T::BindData>>,
    output: Option<Vector<'a, Unknown>>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarExecInput<'a, T> {
    /// The result vector to write.
    pub fn output(&mut self) -> Result<&mut Vector<'a, Unknown>> {
        let output = match self.output.take() {
            Some(output) => output,
            None => self.fetch_output()?,
        };
        Ok(self.output.insert(output))
    }

    /// The result vector by value, for operations that consume it such as [`Vector::cast`].
    pub fn into_output(mut self) -> Result<Vector<'a, Unknown>> {
        match self.output.take() {
            Some(output) => Ok(output),
            None => self.fetch_output(),
        }
    }

    fn fetch_output(&self) -> Result<Vector<'a, Unknown>> {
        let handle = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, self.info, RET)?;
        let type_id = self.bound.map(|bound| bound.result_type_id(handle)).transpose()?;
        // SAFETY: the result type of a call site never changes.
        unsafe { Vector::from_known_handle(&handle, Access::Writable, None, type_id) }
    }

    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }
}

/// What [`ScalarStatsCallbacks::stats`] works with, valid for the callback.
#[derive(Debug)]
pub struct ScalarStatsInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: ScalarCallbacks + ?Sized> ScalarStatsInput<'a, T> {
    /// The call site's bind data; `None` without [`ScalarFunctionBuilder::with_bind`].
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_scalar_function_stats_get_bind_data,
            self.info
        )
        .map(|bound| bound.map(|bound| &bound.data))
    }

    /// The sizes of the four parts of the argument list.
    pub fn argument_counts(&self) -> Result<ArgumentCounts> {
        ArgumentCounts::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_scalar_function_stats_get_arg_count,
                self.info,
                pf,
                pv,
                nf,
                nv
            )
        })
    }

    /// The read-only statistics of the argument at `index < argument_counts()?.total()`.
    pub fn argument_stats(&self, index: usize) -> Result<Stats<'a>> {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_stats_get_arg_stats,
            self.info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns, which `'a` cannot outlive.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    }
}

/// Builds and registers a user-defined scalar function.
#[derive(Debug)]
pub struct ScalarFunctionBuilder<T: ScalarCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    user_data: OpaqueHandle<T>,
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

    fn build(&mut self, handle: &ScalarFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        let signature = check_api_call!(ffi::duckdb_v2_scalar_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_scalar_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        check_api_call!(
            ffi::duckdb_v2_scalar_function_set_name,
            handle.raw(),
            &mut (&self.name).into()
        )?;

        for (key, value) in &self.properties {
            check_api_call!(ffi::duckdb_v2_scalar_function_set_property, handle.raw(), *key, *value)?;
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

/// Callback lifecycle for a user-defined scalar function.
///
/// Binding and worker initialization are opt-in through the builder.
pub trait ScalarCallbacks: Send + Sync + 'static {
    /// Immutable binding data; `PartialEq` determines bound call-site equality.
    type BindData: Any + Send + Sync + PartialEq;
    /// Worker-local data shared across execution batches.
    type InitData: Any + Send;

    /// Write exactly `vectors.row_count()?` rows to [`ScalarExecInput::output`], possibly one
    /// for all-constant inputs. `init_data` is `None` without [`ScalarFunctionBuilder::with_init`].
    fn exec(
        &self,
        context: &Context,
        input: ScalarExecInput<'_, Self>,
        init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
    ) -> Result<()>;
}

/// Creates call-site data when enabled with [`ScalarFunctionBuilder::with_bind`].
pub trait ScalarBindCallbacks: ScalarCallbacks {
    /// **Bind:** validate a call site and create data shared by later phases.
    fn bind(&self, context: &Context, input: ScalarBindInput<'_>) -> Result<Self::BindData>;
}

/// Creates worker-local data when enabled with [`ScalarFunctionBuilder::with_init`].
pub trait ScalarInitCallbacks: ScalarCallbacks {
    /// **Initialize:** create worker-local data.
    fn init(&self, context: &Context, input: ScalarInitInput<'_, Self>) -> Result<Self::InitData>;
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
    fn resolve_types(&self, context: &Context, input: ScalarResolveTypesInput<'_>) -> Result<LogicalType>;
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
    /// **Stats:** narrow the result `stats` using [`ScalarStatsInput::argument_stats`].
    fn stats(&self, context: &Context, input: ScalarStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
