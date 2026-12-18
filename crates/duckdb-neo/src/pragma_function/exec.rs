use alloc::string::String;

use super::{PragmaCallback, PragmaFunctionBuilder};
use crate::{
    Result,
    bind_arguments::BindArguments,
    builder_helpers::{callback_trampoline, get_callback_data},
    connection::Context,
    ffi,
    signature::SignatureBuilder,
};

/// Callback of an exec pragma.
pub trait PragmaExecCallbacks: Send + Sync + 'static {
    /// Run the pragma for its side effects when the `PRAGMA` statement executes.
    fn exec(&self, context: &Context, input: PragmaExecInput<'_>) -> Result<()>;
}

/// What [`PragmaExecCallbacks::exec`] works with, valid for the callback.
#[derive(Debug)]
pub struct PragmaExecInput<'a> {
    arguments: BindArguments<'a>,
}

impl<'a> PragmaExecInput<'a> {
    /// The pragma's constant arguments.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }
}

fn exec_callback<T: PragmaExecCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;

    let input = PragmaExecInput {
        arguments: BindArguments::new(&info),
    };
    T::exec(user_data, context, input)
}

impl<T: PragmaExecCallbacks> PragmaFunctionBuilder<T> {
    /// Create an exec pragma from a name, signature, and callback implementation.
    pub fn exec(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        Self::new(
            name,
            signature,
            PragmaCallback::Exec(callback_trampoline! {
                T = PragmaExecCallbacks,
                args = (info: ffi::duckdb_v2_function_bind_info_handle),
                exec = exec_callback,
            }),
            implementation,
        )
    }
}
