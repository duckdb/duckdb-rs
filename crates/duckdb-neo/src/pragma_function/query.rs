use alloc::string::String;

use super::{PragmaCallback, PragmaFunctionBuilder};
use crate::{
    Result,
    bind_arguments::BindArguments,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    ffi,
    signature::SignatureBuilder,
};

/// Callback of a query pragma.
pub trait PragmaQueryCallbacks: Send + Sync + 'static {
    /// Return the SQL to run in place of the `PRAGMA` statement.
    ///
    /// Called before the statement is bound. The SQL may hold several
    /// statements separated by semicolons.
    fn query(&self, context: &Context, input: PragmaQueryInput<'_>) -> Result<String>;
}

/// What [`PragmaQueryCallbacks::query`] works with, valid for the callback.
#[derive(Debug)]
pub struct PragmaQueryInput<'a> {
    arguments: BindArguments<'a>,
}

impl<'a> PragmaQueryInput<'a> {
    /// The pragma's constant arguments.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }
}

fn query_callback<T: PragmaQueryCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_pragma_function_query_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;

    let input = PragmaQueryInput {
        arguments: BindArguments::new(&info),
    };
    let query = T::query(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_pragma_function_query_set_query,
        result,
        query.as_ptr().cast(),
        query.len() as u64
    )
}

impl<T: PragmaQueryCallbacks> PragmaFunctionBuilder<T> {
    /// Create a query pragma from a name, signature, and callback implementation.
    pub fn query(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        Self::new(
            name,
            signature,
            PragmaCallback::Query(callback_trampoline! {
                T = PragmaQueryCallbacks,
                args = (
                    info: ffi::duckdb_v2_function_bind_info_handle,
                    result: ffi::duckdb_v2_pragma_function_query_info_handle,
                ),
                exec = query_callback,
            }),
            implementation,
        )
    }
}
