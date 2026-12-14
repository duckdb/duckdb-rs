//! User-defined scalar functions.
//!
//! Implement [`UnaryScalarCallbacks`] through [`QuinaryScalarCallbacks`] for functions of one to five
//! arguments evaluated row by row, registered with [`ScalarFunctionBuilder::unary`] through
//! [`ScalarFunctionBuilder::quinary`], or [`ScalarCallbacks`] to evaluate input chunks into an output vector.
//! Register with [`ScalarFunctionBuilder`]; opt into binding and worker-local
//! state with [`ScalarBindCallbacks`] and [`ScalarInitCallbacks`]. Functions whose concrete
//! result type depends on the arguments implement [`ScalarResolveTypesCallbacks`]
//! on top.

use std::any::Any;
use std::collections::HashMap;

use crate::ffi;

use crate::bind_arguments::ArgumentCounts;
use crate::bind_arguments::BindArguments;
use crate::bound::Bound;
use crate::builder_helpers::{
    ArgCount, OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, into_opaque_eq,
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

mod rows;
pub use rows::{
    ArgRef, Binary, BinaryArgs, BinaryScalarCallbacks, Quaternary, QuaternaryArgs, QuaternaryScalarCallbacks, Quinary,
    QuinaryArgs, QuinaryScalarCallbacks, ScalarTarget, Ternary, TernaryArgs, TernaryScalarCallbacks, Unary,
    UnaryScalarCallbacks,
};

#[cfg(test)]
mod test_support;
#[cfg(test)]
pub(crate) use test_support::TestScalar;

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
    let data = T::bind(user_data, context, arguments)?;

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
    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_scalar_function_init_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);
    let result = T::init(user_data, context, bind_data)?;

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
    let bind_data = bound.map(|bound| &bound.data);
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

    T::exec(user_data, context, bind_data, init_data, &mut collection, result_vec)?;

    Ok(())
}

fn stats_callback<T: ScalarStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_scalar_function_stats_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_scalar_function_stats_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let mut stats = check_api_call!(ffi::duckdb_v2_scalar_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let arg_counts = ArgumentCounts::from_func(|pf, pv, nf, nv| {
        check_api_call!(ffi::duckdb_v2_scalar_function_stats_get_arg_count, info, pf, pv, nf, nv)
    })?;

    let arg_col_stats_fn = |index: usize| {
        check_api_call!(
            ffi::duckdb_v2_scalar_function_stats_get_arg_stats,
            info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns; `T::stats`'s generic lifetime keeps them from escaping.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    };

    T::stats(user_data, context, bind_data, &mut stats, arg_counts, arg_col_stats_fn)
}

/// Builds and registers a user-defined scalar function.
#[derive(Debug)]
pub struct ScalarFunctionBuilder<T: ScalarCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    user_data: OpaqueHandle<T>,
    exec_callback: ffi::duckdb_v2_scalar_function_exec_callback_fn,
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
            exec_callback: callback_trampoline! {
                T = ScalarCallbacks,
                args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
                exec = exec_callback,
            },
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

        check_api_call!(
            ffi::duckdb_v2_scalar_function_set_exec_callback,
            handle.raw(),
            self.exec_callback
        )?;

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
    fn bind(&self, context: &Context, arguments: BindArguments<'_>) -> Result<Self::BindData>;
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
    /// **Stats:** narrow `stats` using `column_stats(i)` for argument `i < arguments.total()`.
    /// Argument statistics are read-only; bind data is `None` without `with_bind`.
    fn stats<'a>(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        stats: &mut Stats<'a>,
        arguments: ArgCount,
        column_stats: impl Fn(usize) -> Result<Stats<'a>>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
