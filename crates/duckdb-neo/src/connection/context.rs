use std::cell::OnceCell;

use crate::connection::Config;
use crate::raw::RawExt;
use crate::{
    Result,
    connection::{FFILink, Factory, HasFactory},
    error::check_api_call,
    ffi,
};
use duckdb_loadable_macros::{AsRaw, FromRaw};

/// A non-owning DuckDB context supplied for the duration of a callback invocation.
/// The handle must not outlive the invocation, including when wrapped with [`FromRaw::from_raw`](crate::FromRaw::from_raw).
///
/// Files opened and chunks copied through it may be kept in bind or init data for later callbacks,
/// but must not outlive the connection, for example by being stored in a `static`.
#[derive(AsRaw, FromRaw, Debug)]
pub struct Context {
    pub(crate) handle: ffi::duckdb_v2_context_handle,
    pub(crate) factory: OnceCell<Factory>,
}

impl Context {
    /// Access the callback's session and instance configuration.
    pub fn config(&self) -> Result<Config<'_>> {
        check_api_call!(ffi::duckdb_v2_context_get_config, self.raw(), RET).map(Config::new)
    }
}

impl HasFactory for Context {
    fn factory(&self) -> Result<&Factory> {
        if let Some(factory) = self.factory.get() {
            return Ok(factory);
        }

        let factory = Factory::new(check_api_call!(ffi::duckdb_v2_context_get_factory, self.raw(), RET)?);
        Ok(self.factory.get_or_init(|| factory))
    }
}

impl FFILink for Context {}
