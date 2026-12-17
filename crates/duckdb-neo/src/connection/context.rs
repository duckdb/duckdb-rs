use std::cell::OnceCell;
use std::marker::PhantomData;
use std::ops::Deref;

use crate::connection::{Config, Connection};
use crate::raw::RawExt;
use crate::{
    AsRaw, Result,
    connection::{Factory, HasFactory},
    error::{DuckDBError, check_api_call},
    ffi,
};
use duckdb_loadable_macros::FromRaw;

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

    /// Open a connection in this context's transaction, closed before the callback returns.
    /// Returns an error when the context has no active transaction or it was aborted.
    pub fn connect_in_transaction(&self) -> Result<ContextConnection<'_>> {
        check_api_call!(ffi::duckdb_v2_connection_create_in_transaction, self.raw(), RET).map(|handle| {
            ContextConnection {
                conn: Connection::from_handle(handle, None),
                _context: PhantomData,
            }
        })
    }

    /// Whether the callback's query was interrupted or ran past `max_execution_time`.
    /// Cheap: long-running callbacks call it now and then, and return an error once it is `true`.
    pub fn was_interrupted(&self) -> Result<bool> {
        match check_api_call!(ffi::duckdb_v2_context_interrupt_check, self.raw()) {
            Ok(()) => Ok(false),
            Err(error) if error.code == DuckDBError::RuntimeInterrupt => Ok(true),
            Err(error) => Err(error),
        }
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

/// A [`Connection`] in the transaction of a callback's [`Context`], opened with
/// [`Context::connect_in_transaction`] and closed when dropped.
///
/// It sees everything the context's transaction sees, including uncommitted changes and temporary
/// objects, and its changes are part of that transaction. A failing statement invalidates the
/// transaction, and it cannot begin, commit or roll back a transaction itself.
///
/// It borrows the context, so it closes before the callback returns: a transaction committed while
/// it is still open would be rolled back. For the same reason, chunks and files created through it
/// do not keep it open; like those of a [`Context`], they must not outlive the instance.
///
/// It is bound to the callback's thread:
///
/// ```compile_fail,E0277
/// fn assert_send<T: Send>() {}
/// assert_send::<duckdb_neo::connection::ContextConnection<'static>>();
/// ```
#[derive(Debug)]
pub struct ContextConnection<'ctx> {
    conn: Connection,
    _context: PhantomData<&'ctx Context>,
}

impl Deref for ContextConnection<'_> {
    type Target = Connection;

    fn deref(&self) -> &Connection {
        &self.conn
    }
}

impl HasFactory for ContextConnection<'_> {
    fn factory(&self) -> Result<&Factory> {
        self.conn.factory()
    }
}

impl AsRaw for ContextConnection<'_> {
    type Raw = ffi::duckdb_v2_connection_handle;

    unsafe fn get_raw(&self) -> Self::Raw {
        unsafe { self.conn.get_raw() }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    use crate::{
        DuckDBType, Error, Parameters, Result,
        connection::{Connection, Context},
        data_chunk::{DataChunk, VectorCollection},
        environment::{Environment, StorageLocation},
        error::DuckDBError,
        scalar::{ScalarBindCallbacks, ScalarBindInput, ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder},
        signature::{FunctionParameter, SignatureBuilder},
        vector::{Unknown, Vector},
    };

    /// `sql_in_bind(sql)` runs `sql` in its bind callback and returns the first BIGINT, or -1 when it fails.
    /// Records, per bind, whether the connection closed while a chunk created through it was alive.
    struct SqlInBind {
        closed: Arc<Mutex<Vec<bool>>>,
    }

    impl ScalarCallbacks for SqlInBind {
        type BindData = i64;
        type InitData = ();

        fn exec(
            &self,
            _context: &Context,
            input: ScalarExecInput<'_, Self>,
            _init_data: Option<&mut ()>,
            vectors: &mut VectorCollection,
            output: Vector<'_, Unknown>,
        ) -> Result<()> {
            let value = input.bind_data()?.unwrap();
            let rows = vectors.row_count()?;
            let mut output = output.cast::<i64>()?;
            output.set_size(rows)?;
            for row in 0..rows {
                output.writer()?.set(row, value)?;
            }
            Ok(())
        }
    }

    impl ScalarBindCallbacks for SqlInBind {
        fn bind(&self, context: &Context, input: ScalarBindInput<'_>) -> Result<i64> {
            let sql = input.arguments().arg(0)?.resolved_value::<String>()?.flatten().unwrap();
            let conn = context.connect_in_transaction()?;
            let value = conn
                .query(sql, Parameters::None)
                .and_then(|mut result| {
                    let chunk = result.next_chunk()?.unwrap();
                    Ok(*chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.unwrap())
                })
                .unwrap_or(-1);

            let handle = conn.interrupt_handle();
            let chunk = DataChunk::create(&conn, [i64::logical_type(&conn)?], true)?.copy(&conn)?;
            drop(conn);
            self.closed.lock().unwrap().push(!handle.is_alive());
            drop(chunk);
            Ok(value)
        }
    }

    fn setup() -> Result<(Connection, Arc<Mutex<Vec<bool>>>)> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let closed = Arc::new(Mutex::new(Vec::new()));
        ScalarFunctionBuilder::new(
            "sql_in_bind",
            SignatureBuilder::new()
                .param(FunctionParameter::new::<String>("sql"))
                .return_type(i64::logical_type(&conn)?),
            SqlInBind { closed: closed.clone() },
        )
        .with_bind()
        .register(&conn)?;
        conn.execute(
            "CREATE TABLE tbl AS SELECT range::BIGINT AS i FROM range(1, 3)",
            Parameters::None,
        )?;
        Ok((conn, closed))
    }

    fn query_i64(conn: &Connection, sql: &str) -> Result<i64> {
        let mut result = conn.query(sql, Parameters::None)?;
        let value = *result
            .next_chunk()?
            .unwrap()
            .get_vector_at::<i64>(0)?
            .reader()?
            .get(0)?
            .unwrap();
        result.drain()?;
        Ok(value)
    }

    #[test]
    fn test_context_connection_auto_commit() -> Result<()> {
        let (conn, closed) = setup()?;
        assert_eq!(
            query_i64(&conn, "SELECT sql_in_bind('SELECT SUM(i)::BIGINT FROM tbl')")?,
            3
        );
        // A write of the bind callback commits with the statement.
        assert_eq!(query_i64(&conn, "SELECT sql_in_bind('INSERT INTO tbl VALUES (3)')")?, 1);
        assert_eq!(query_i64(&conn, "SELECT SUM(i)::BIGINT FROM tbl")?, 6);
        assert_eq!(*closed.lock().unwrap(), [true, true]);
        Ok(())
    }

    #[test]
    fn test_context_connection_sees_uncommitted_changes() -> Result<()> {
        let (conn, _) = setup()?;
        conn.execute("BEGIN TRANSACTION", Parameters::None)?;
        conn.execute("INSERT INTO tbl VALUES (10)", Parameters::None)?;
        conn.execute("CREATE TEMPORARY TABLE tmp AS SELECT 5::BIGINT AS i", Parameters::None)?;
        assert_eq!(
            query_i64(&conn, "SELECT sql_in_bind('SELECT SUM(i)::BIGINT FROM tbl')")?,
            13
        );
        assert_eq!(
            query_i64(&conn, "SELECT sql_in_bind('SELECT SUM(i)::BIGINT FROM tmp')")?,
            5
        );
        assert_eq!(
            query_i64(&conn, "SELECT sql_in_bind('INSERT INTO tbl VALUES (20)')")?,
            1
        );
        assert_eq!(query_i64(&conn, "SELECT SUM(i)::BIGINT FROM tbl")?, 33);
        conn.execute("ROLLBACK", Parameters::None)?;
        assert_eq!(query_i64(&conn, "SELECT SUM(i)::BIGINT FROM tbl")?, 3);
        Ok(())
    }

    #[test]
    fn test_context_connection_rejects_transaction_statements() -> Result<()> {
        let (conn, _) = setup()?;
        for statement in ["COMMIT", "ROLLBACK", "BEGIN TRANSACTION"] {
            let sql = format!("SELECT sql_in_bind('{statement}')");
            // The refused statement invalidates the transaction of the statement being bound.
            let error = conn.query(&sql, Parameters::None).map(|_| ()).unwrap_err();
            assert_eq!(error.code, DuckDBError::DatabaseTransaction, "{statement}: {error}");
        }
        Ok(())
    }

    /// `spin()` checks for an interrupt until its query is interrupted.
    struct Spin {
        checks: Arc<AtomicUsize>,
    }

    impl ScalarCallbacks for Spin {
        type BindData = ();
        type InitData = ();

        fn exec(
            &self,
            context: &Context,
            _input: ScalarExecInput<'_, Self>,
            _init_data: Option<&mut ()>,
            _vectors: &mut VectorCollection,
            _output: Vector<'_, Unknown>,
        ) -> Result<()> {
            while !context.was_interrupted()? {
                self.checks.fetch_add(1, Ordering::Relaxed);
            }
            Err(Error {
                code: DuckDBError::RuntimeInterrupt,
                message: "spin was interrupted".into(),
            })
        }
    }

    #[test]
    fn test_context_was_interrupted_by_max_execution_time() -> Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let checks = Arc::new(AtomicUsize::new(0));
        ScalarFunctionBuilder::new(
            "spin",
            SignatureBuilder::new().return_type(i64::logical_type(&conn)?),
            Spin { checks: checks.clone() },
        )
        .register(&conn)?;
        conn.execute("SET max_execution_time = 50", Parameters::None)?;
        let error = conn.execute("SELECT spin()", Parameters::None).unwrap_err();
        assert_eq!(error.code, DuckDBError::RuntimeInterrupt, "{error}");
        // The query ran uninterrupted at first.
        assert!(checks.load(Ordering::Relaxed) > 0);
        Ok(())
    }
}
