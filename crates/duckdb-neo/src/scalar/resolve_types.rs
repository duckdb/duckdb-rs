use super::{ScalarCallbacks, ScalarFunctionBuilder};
use crate::{
    Result,
    bind_arguments::BindArguments,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    logical_type::LogicalType,
    raw::RawExt,
};

/// Chooses the return type of each call site of a scalar function.
///
/// Implement this for functions whose result type depends on their arguments,
/// typically declared with an ANY return type in the signature. Enable the
/// callback with [`ScalarFunctionBuilder::with_resolve_types`]; it is ignored,
/// and never registered, without it.
pub trait ScalarResolveTypesCallbacks: ScalarCallbacks {
    /// **Resolve types:** return the concrete return type of a call site.
    ///
    /// Runs during query planning, before
    /// [`ScalarBindCallbacks::bind`](super::ScalarBindCallbacks::bind) and before
    /// the arguments are cast to the parameter types, so
    /// [`BindArgument::logical_type`](crate::bind_arguments::BindArgument::logical_type)
    /// reports the types the caller passed.
    /// The returned type replaces the one declared in the signature.
    fn resolve_types(&self, context: &Context, input: ScalarResolveTypesInput<'_>) -> Result<LogicalType>;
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

impl<T: ScalarResolveTypesCallbacks> ScalarFunctionBuilder<T> {
    /// Resolve the return type per call site, enabling [`ScalarResolveTypesCallbacks`].
    ///
    /// Required when the signature declares an ANY return type: DuckDB rejects
    /// the registration without it.
    pub fn with_resolve_types(mut self) -> Self {
        self.callbacks.resolve_types = callback_trampoline! {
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
