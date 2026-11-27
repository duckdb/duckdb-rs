use alloc::{format, string::String};
use core::marker::PhantomData;

use duckdb_loadable_macros::AsRaw;

use crate::Error;

use crate::builder_helpers::{OpaqueHandle, register_callback};

use crate::ffi_str::DuckDBStr;

use crate::log::{LogLevel, LogScope};

use crate::raw::RawExt;

use crate::{
    Result,
    error::check_api_call,
    ffi,
    handles::{LogSinkBuilderHandle, LogSinkBuilderLink},
};

/// Callbacks may run concurrently on any DuckDB thread and must return quickly.
/// They must not log or change the logging configuration: DuckDB holds its log lock, so that deadlocks.
pub trait LogSinkCallbacks: Send + Sync + 'static {
    /// DuckDB decides when to flush, e.g. after a query; the default does nothing. Errors and panics are dropped.
    fn flush(&self, _input: LogSinkFlushInput<'_>) -> Result<()> {
        Ok(())
    }

    /// Called for each entry the logging configuration routes to the sink.
    /// Errors and panics are dropped along with the entry.
    fn write(&self, input: LogSinkWriteInput<'_>) -> Result<()>;
}

/// What [`LogSinkCallbacks::write`] works with: one log entry and the ids attached to it.
/// Valid only for the callback.
///
/// ```compile_fail
/// # use duckdb_neo::log_sink::LogSinkWriteInput;
/// fn keep(input: LogSinkWriteInput<'_>) -> LogSinkWriteInput<'static> {
///     input
/// }
/// ```
#[derive(Debug, AsRaw)]
pub struct LogSinkWriteInput<'a> {
    handle: ffi::duckdb_v2_log_sink_write_info_handle,
    timestamp: i64,
    level: ffi::DUCKDB_V2_LOG_LEVEL,
    scope: ffi::DUCKDB_V2_LOG_SCOPE,
    log_type: DuckDBStr<'a>,
    message: DuckDBStr<'a>,
    _callback: PhantomData<&'a ()>,
}

type IdGetter = unsafe extern "C" fn(
    ffi::duckdb_v2_log_sink_write_info_handle,
    *mut ffi::idx_t,
    *mut bool,
    *mut ffi::duckdb_v2_error_info_handle,
) -> ffi::DUCKDB_V2_ERROR;

impl<'a> LogSinkWriteInput<'a> {
    /// Microseconds since the Unix epoch (UTC).
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }

    /// The entry's severity.
    pub fn log_level(&self) -> Result<LogLevel> {
        self.level.try_into()
    }

    /// Whether the entry was logged for the database, a connection, or a thread.
    pub fn log_scope(&self) -> Result<LogScope> {
        self.scope.try_into()
    }

    /// The entry's type, such as `QueryLog`; fails when it is not valid UTF-8.
    pub fn log_type(&self) -> Result<&'a str> {
        entry_str(self.log_type, "log type")
    }

    /// The logged text; fails when it is not valid UTF-8.
    pub fn message(&self) -> Result<&'a str> {
        entry_str(self.message, "log message")
    }

    /// The id of the connection the entry was logged on, if any.
    pub fn connection_id(&self) -> Result<Option<u64>> {
        self.optional_id(ffi::duckdb_v2_log_sink_write_info_get_connection_id)
    }

    /// The id of the query the entry was logged in, if any.
    pub fn query_id(&self) -> Result<Option<u64>> {
        self.optional_id(ffi::duckdb_v2_log_sink_write_info_get_query_id)
    }

    /// The id of the thread that logged the entry, if known.
    pub fn thread_id(&self) -> Result<Option<u64>> {
        self.optional_id(ffi::duckdb_v2_log_sink_write_info_get_thread_id)
    }

    /// The id of the transaction the entry was logged in, if any.
    pub fn transaction_id(&self) -> Result<Option<u64>> {
        self.optional_id(ffi::duckdb_v2_log_sink_write_info_get_transaction_id)
    }

    fn optional_id(&self, getter: IdGetter) -> Result<Option<u64>> {
        // The getter leaves `id` unwritten when the record has none.
        let mut id: ffi::idx_t = 0;
        let mut is_present = false;
        check_api_call!(getter, self.raw(), &raw mut id, &raw mut is_present)?;

        Ok(is_present.then_some(id))
    }
}

/// What [`LogSinkCallbacks::flush`] works with, valid only for the callback.
#[derive(Debug)]
pub struct LogSinkFlushInput<'a> {
    _callback: PhantomData<&'a ()>,
}

fn flush_callback<T: LogSinkCallbacks>(
    _info: ffi::duckdb_v2_log_sink_flush_info_handle,
    user_data: *mut core::ffi::c_void,
) -> Result<()> {
    let user_data = unsafe { &*(user_data as *const T) };

    T::flush(user_data, LogSinkFlushInput { _callback: PhantomData })
}

fn entry_str<'a>(text: DuckDBStr<'a>, what: &str) -> Result<&'a str> {
    text.as_str()
        .ok_or_else(|| Error::api_error(format!("{what} is not valid UTF-8")))
}

#[allow(clippy::too_many_arguments)]
fn write_callback<T: LogSinkCallbacks>(
    info: ffi::duckdb_v2_log_sink_write_info_handle,
    user_data: *mut core::ffi::c_void,
    timestamp: i64,
    level: ffi::DUCKDB_V2_LOG_LEVEL,
    scope: ffi::DUCKDB_V2_LOG_SCOPE,
    type_: *const core::ffi::c_char,
    type_length: ffi::idx_t,
    message: *const core::ffi::c_char,
    message_length: ffi::idx_t,
) -> Result<()> {
    let user_data = unsafe { &*(user_data as *const T) };

    T::write(
        user_data,
        LogSinkWriteInput {
            handle: info,
            timestamp,
            level,
            scope,
            log_type: DuckDBStr::from_raw((type_, type_length)),
            message: DuckDBStr::from_raw((message, message_length)),
            _callback: PhantomData,
        },
    )
}

/// Builds a log sink; `SET logging_storage = '<name>'` routes entries to it once registered.
#[derive(Debug)]
pub struct LogSinkBuilder<T: LogSinkCallbacks> {
    name: String,
    user_data: OpaqueHandle<T>,
}

impl<T: LogSinkCallbacks> LogSinkBuilder<T> {
    /// Names are case-insensitive; registration fails for a built-in name (`memory`, `stdout`, `file`)
    /// or one already registered.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        LogSinkBuilder {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
        }
    }

    fn build(&self, handle: &LogSinkBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_log_sink_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_log_sink_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback! {
            T = LogSinkCallbacks,
            cb = ffi::duckdb_v2_log_sink_set_flush_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_log_sink_flush_info_handle,
                user_data: *mut core::ffi::c_void,
            ),
            exec = flush_callback,
        }?;

        register_callback! {
            T = LogSinkCallbacks,
            cb = ffi::duckdb_v2_log_sink_set_write_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_log_sink_write_info_handle,
                user_data: *mut core::ffi::c_void,
                timestamp: i64,
                level: ffi::DUCKDB_V2_LOG_LEVEL,
                scope: ffi::DUCKDB_V2_LOG_SCOPE,
                type_: *const core::ffi::c_char,
                type_length: ffi::idx_t,
                message: *const core::ffi::c_char,
                message_length: ffi::idx_t,
            ),
            exec = write_callback,
        }
    }

    /// Registers the sink on the instance for the instance's lifetime; this alone routes no entries to it.
    #[allow(private_bounds)] // Keep the handle factory private.
    pub fn register<C: LogSinkBuilderLink>(self, link: &C) -> Result<()> {
        let handle = link.create_log_sink_handle()?;
        self.build(&handle)?;
        link.register_log_sink(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
