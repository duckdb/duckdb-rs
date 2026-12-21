use std::cell::{Cell, OnceCell};
use std::marker::PhantomData;
use std::ptr::NonNull;
use std::sync::Arc;

use crate::api;
use crate::builder_helpers::copy_render_box;
use crate::connection::{Config, InnerConnection, InterruptHandle, IntoStatement, ProfilingFormat};
use crate::instance::Instance;
use crate::metrics::QueryMetrics;
use crate::query_result::{ArrowQueryResult, QueryResult};
use crate::raw::RawExt;
use crate::statement::{PreparedStatement, Statements};
use crate::{AsRaw, Parameters};
use crate::{
    Result,
    connection::{Factory, HasFactory},
    ffi,
};

/// A session connected to a DuckDB instance.
///
/// Connections have independent session settings and transactions while
/// sharing their instance's catalog and storage.
///
/// A connection can be moved to another thread but not shared between threads;
/// use [`InterruptHandle`] or [`QueryProgressTracker`](crate::query_progress::QueryProgressTracker)
/// from other threads.
///
/// ```compile_fail,E0277
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<duckdb_neo::connection::Connection>();
/// ```
#[derive(Debug)]
pub struct Connection {
    pub(crate) inner: Arc<InnerConnection>,
    // Not `Sync`: settings and connection-level registrations are not locked on the C side.
    pub(crate) _not_sync: PhantomData<Cell<()>>,

    pub(crate) factory: OnceCell<Factory>,
}

impl Connection {
    pub(crate) fn new(instance: &Instance) -> Result<Self> {
        api::call!(ffi::duckdb_v2_connection_create, instance.raw(), RET)
            .and_then(api::non_null)
            .map(|handle| Self::from_handle(handle, false))
    }

    pub(crate) fn from_handle(handle: NonNull<ffi::_duckdb_v2_connection>, in_callback_transaction: bool) -> Self {
        Connection {
            inner: Arc::new(InnerConnection {
                handle,
                in_callback_transaction,
            }),
            _not_sync: PhantomData,
            factory: OnceCell::new(),
        }
    }

    /// Parse SQL to run into an iterator over its statements; see [`Statements::parse`].
    pub fn parse(&self, query: impl AsRef<str>) -> Result<Statements> {
        Statements::parse(self, query)
    }

    /// Parse SQL only to inspect it; see [`Statements::parse_inspect`].
    pub fn parse_inspect(&self, query: impl AsRef<str>) -> Result<Statements> {
        Statements::parse_inspect(self, query)
    }

    /// Prepare a single statement; `require_cacheable` rejects plans that cannot be reused.
    pub fn prepare<'a>(
        &'a self,
        stmt: impl IntoStatement<'a>,
        require_cacheable: bool,
    ) -> Result<PreparedStatement<'a>> {
        stmt.into_statement(self)?.prepare(self, require_cacheable)
    }

    /// Access this connection's session and instance configuration.
    pub fn config(&self) -> Result<Config<'_>> {
        api::handle!(Config<'_>, ffi::duckdb_v2_connection_get_config, self.raw(), RET)
    }

    /// Execute a single statement to completion and return its changed-row count.
    ///
    /// Row-producing output is discarded. Results that do not report changed
    /// rows return zero.
    pub fn execute<'a>(&'a self, stmt: impl IntoStatement<'a>, params: Parameters<'_>) -> Result<usize> {
        let mut query_result = self.query(stmt, params)?;
        query_result.drain()
    }

    /// Start a single statement and return its lazy, streaming result.
    ///
    /// Execution advances as the result is stepped or iterated. The connection
    /// cannot start another statement while that result remains live.
    pub fn query<'a>(&'a self, stmt: impl IntoStatement<'a>, params: Parameters<'_>) -> Result<QueryResult<'a>> {
        stmt.into_statement(self)?.query(self, params)
    }

    /// Start a single statement and return its lazy, streaming Arrow result.
    ///
    /// Arrays hold at most `batch_size` rows; `None` or `Some(0)` selects
    /// DuckDB's default of 131,072. The connection cannot start another
    /// statement while that result remains live.
    pub fn arrow_query<'a>(
        &'a self,
        stmt: impl IntoStatement<'a>,
        params: Parameters<'_>,
        batch_size: Option<usize>,
    ) -> Result<ArrowQueryResult<'a>> {
        stmt.into_statement(self)?.arrow_query(self, params, batch_size)
    }

    /// Request cancellation of the active query, or do nothing if idle.
    pub fn interrupt_query(&self) -> Result<()> {
        api::call!(ffi::duckdb_v2_connection_interrupt, self.inner.handle.as_ptr())
    }

    /// Return an [`InterruptHandle`] that can cancel this connection's active query from another thread.
    pub fn interrupt_handle(&self) -> InterruptHandle {
        InterruptHandle {
            conn: Arc::downgrade(&self.inner),
        }
    }

    /// Enable or disable profiling for subsequent queries on this connection.
    ///
    /// Profiling collects [`QueryMetrics`] and prints each query's profile. Set
    /// `enable_profiling` to `no_output` to collect metrics without printing.
    pub fn set_profiling(&self, enabled: bool) -> Result<()> {
        api::call!(ffi::duckdb_v2_connection_enable_profiling, self.raw(), enabled)
    }

    /// Snapshot the metrics of this connection's last completed query.
    /// Returns an error while a query result is still live.
    pub fn query_metrics(&self) -> Result<QueryMetrics> {
        api::handle!(
            QueryMetrics,
            ffi::duckdb_v2_connection_get_query_metrics,
            self.raw(),
            RET
        )
    }

    /// Render the profile of the last query the connection profiled in `format`.
    ///
    /// Without profiling enabled, see [`set_profiling`](Self::set_profiling), this is DuckDB's note that
    /// profiling is disabled. Returns an error while a query result is still live.
    pub fn profiling_information(&self, format: ProfilingFormat) -> Result<String> {
        let format = format.as_str();
        let mut output = String::new();

        api::call!(
            ffi::duckdb_v2_connection_get_profiling_information,
            self.raw(),
            format.as_ptr().cast(),
            format.len() as u64,
            Some(copy_render_box),
            (&raw mut output).cast::<std::os::raw::c_void>(),
        )?;

        Ok(output)
    }
}

impl HasFactory for Connection {
    fn factory(&self) -> Result<&Factory> {
        if let Some(factory) = self.factory.get() {
            return Ok(factory);
        }

        let factory = Factory::new(api::call!(ffi::duckdb_v2_connection_get_factory, self.raw(), RET)?);
        Ok(self.factory.get_or_init(|| factory))
    }
}

impl AsRaw for Connection {
    type Raw = ffi::duckdb_v2_connection_handle;

    unsafe fn get_raw(&self) -> Self::Raw {
        self.inner.handle.as_ptr()
    }
}
