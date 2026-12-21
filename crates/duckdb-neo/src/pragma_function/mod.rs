//! User-defined pragmas, called with the `PRAGMA` statement.
//!
//! A pragma is one of two kinds. A query pragma implements
//! [`PragmaQueryCallbacks`] and returns SQL that runs in place of the `PRAGMA`
//! statement. An exec pragma implements [`PragmaExecCallbacks`] and runs for its
//! side effects, producing no rows. Register either kind with
//! [`PragmaFunctionBuilder`].
//!
//! A pragma without parameters is called as `PRAGMA name`, one with parameters
//! as `PRAGMA name(...)`. Its arguments are constants, so
//! [`BindArgument::value`](crate::bind_arguments::BindArgument::value) always folds them.
//! Its signature cannot declare a return type.

use alloc::string::String;

use crate::ffi;

use crate::{
    Result,
    builder_helpers::OpaqueHandle,
    check_api_call,
    connection::{FunctionRegistrar, HasFactory},
    handles::PragmaFunctionBuilderHandle,
    raw::RawExt,
    signature::SignatureBuilder,
};

mod exec;
mod query;

pub use exec::{PragmaExecCallbacks, PragmaExecInput};
pub use query::{PragmaQueryCallbacks, PragmaQueryInput};

#[derive(Debug)]
enum PragmaCallback {
    Query(ffi::duckdb_v2_pragma_function_query_callback_fn),
    Exec(ffi::duckdb_v2_pragma_function_exec_callback_fn),
}

/// Builds and registers a user-defined pragma.
///
/// Create a query pragma with [`Self::query`] or an exec pragma with
/// [`Self::exec`].
#[derive(Debug)]
pub struct PragmaFunctionBuilder<T: Send + Sync + 'static> {
    name: String,
    signature: SignatureBuilder,
    callback: PragmaCallback,
    user_data: OpaqueHandle<T>,
}

impl<T: Send + Sync + 'static> PragmaFunctionBuilder<T> {
    fn new(name: impl Into<String>, signature: SignatureBuilder, callback: PragmaCallback, implementation: T) -> Self {
        Self {
            name: name.into(),
            signature,
            callback,
            user_data: OpaqueHandle::new(implementation),
        }
    }

    fn build(&mut self, handle: &PragmaFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_pragma_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        let signature = check_api_call!(ffi::duckdb_v2_pragma_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_pragma_function_get_docs, handle.raw(), RET)?;

        core::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        check_api_call!(
            ffi::duckdb_v2_pragma_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        match self.callback {
            PragmaCallback::Query(callback) => {
                check_api_call!(
                    ffi::duckdb_v2_pragma_function_set_query_callback,
                    handle.raw(),
                    callback
                )
            }
            PragmaCallback::Exec(callback) => {
                check_api_call!(ffi::duckdb_v2_pragma_function_set_exec_callback, handle.raw(), callback)
            }
        }
    }

    /// Register through a [`Connection`](crate::connection::Connection),
    /// consuming the builder and transferring ownership of its callback
    /// implementation to DuckDB.
    ///
    /// Fails when the signature declares a return type or a pragma of the same
    /// name already exists.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let handle = link.create_pragma_function_handle()?;
        self.build(&handle, link)?;

        link.register_pragma_function_handle(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
