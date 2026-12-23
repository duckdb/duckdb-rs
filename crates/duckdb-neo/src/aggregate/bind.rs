use super::AggregateCallbacks;
use crate::{
    Result,
    bind_arguments::BindArguments,
    bound::Bound,
    builder_helpers::{get_callback_data, into_opaque_eq},
    check_api_call,
    connection::Context,
    ffi,
    logical_type::LogicalType,
    raw::RawExt,
};

/// What [`AggregateCallbacks::bind`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateBindInput<'a> {
    arguments: BindArguments<'a>,
    result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
}

impl<'a> AggregateBindInput<'a> {
    /// The arguments, cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }

    /// Override the result type for the current bound call site.
    ///
    /// For example, a function declared to return `ANY` can derive a concrete
    /// type from its bound arguments. DuckDB copies the returned logical
    /// type, and the override is valid only during binding.
    pub fn override_return(&self, return_type: LogicalType) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_bind_set_return_type,
            self.result,
            return_type.raw()
        )
    }
}

pub(super) fn bind_callback<T: AggregateCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
) -> Result<()> {
    let arguments = BindArguments::new(&info);
    let arg_count = arguments.len()?;

    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;

    let data = T::bind(user_data, context, AggregateBindInput { arguments, result })?;

    check_api_call!(
        ffi::duckdb_v2_function_bind_set_bind_data,
        info,
        &mut into_opaque_eq(Bound::new(data, arg_count))
    )
}
