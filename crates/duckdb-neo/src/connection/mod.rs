//! Instance sessions, SQL execution, and connection-scoped operations.
//!
//! Create a [`Connection`] with [`crate::instance::Instance::connect`]. Each
//! connection has independent settings and transaction state while sharing its
//! instance's catalog and storage. SQL can be parsed into
//! [`crate::statement::Statement`] values, executed for a changed-row count, or
//! queried as a lazy [`crate::query_result::QueryResult`]. A connection supports
//! one live query result at a time.
//!
//! This module also provides option inspection and mutation, query
//! interruption, and [`Context`], the non-owning connection-like handle passed
//! to extension callbacks.

use std::{cell::Cell, marker::PhantomData, sync::Weak};

use crate::{
    AsRaw, DropHandle, FromRaw, Parameters, Result,
    builder_helpers::ffi_enum_redeclaration,
    error::{Error, check_api_call},
    ffi,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    statement::{Statement, Statements},
    value::{self, Value, ValueInput},
};

#[allow(clippy::module_inception)]
mod connection;
mod connection_options;
mod context;

pub use connection::Connection;
pub use connection_options::{Config, ConfigOption};
pub use context::Context;

ffi_enum_redeclaration! {
    /// The scope an option is written at or read from.
    pub enum SettingScope <- ffi::DUCKDB_V2_SETTING_SCOPE {
        /// Write only: resolve from the option's [`default_scope`](ConfigOption::default_scope).
        Default = DUCKDB_V2_SETTING_SCOPE_DEFAULT,
        /// Write through to the instance, making the setting visible to all connections.
        Global = DUCKDB_V2_SETTING_SCOPE_GLOBAL,
        /// Write to this connection's session only.
        Session = DUCKDB_V2_SETTING_SCOPE_SESSION
    }
}

/// A single statement accepted by [`Connection::execute`] and [`Connection::query`].
///
/// Implemented for SQL text, [`Statements`], and [`Statement`]. SQL text and
/// statement collections must contain exactly one statement.
pub trait IntoStatement<'a> {
    /// Convert into a single statement, parsing with `conn` if needed.
    fn into_statement(self, conn: &Connection) -> Result<Statement<'a>>;
}

impl<'a> IntoStatement<'a> for &str {
    fn into_statement(self, conn: &Connection) -> Result<Statement<'a>> {
        Statements::parse(conn, self)?.into_statement(conn)
    }
}

impl<'a> IntoStatement<'a> for String {
    fn into_statement(self, conn: &Connection) -> Result<Statement<'a>> {
        self.as_str().into_statement(conn)
    }
}

impl<'a> IntoStatement<'a> for &String {
    fn into_statement(self, conn: &Connection) -> Result<Statement<'a>> {
        self.as_str().into_statement(conn)
    }
}

impl<'a> IntoStatement<'a> for Statements {
    fn into_statement(mut self, _conn: &Connection) -> Result<Statement<'a>> {
        let statement = self
            .next()
            .ok_or_else(|| Error::invalid_input("No statements found in SQL string"))??;

        match self.next() {
            Some(Err(error)) => return Err(error),
            Some(Ok(_)) => return Err(Error::invalid_input("Multiple statements found in SQL string")),
            None => {}
        }

        Ok(statement)
    }
}

impl<'a, 'b: 'a> IntoStatement<'a> for Statement<'b> {
    fn into_statement(self, _conn: &Connection) -> Result<Statement<'a>> {
        Ok(self)
    }
}

/// A cross-thread query interruption handle; dependent objects can keep the connection open.
#[derive(Debug, Clone)]
pub struct InterruptHandle {
    conn: Weak<InnerConnection>,
}

impl InterruptHandle {
    /// Request cancellation, or do nothing if idle or the connection and its dependent objects are gone.
    pub fn interrupt(&self) -> Result<()> {
        // Upgrade once: the connection may close between a liveness check and the call.
        match self.conn.upgrade() {
            Some(conn) => check_api_call!(ffi::duckdb_v2_connection_interrupt, conn.handle),
            None => Ok(()),
        }
    }

    /// Return whether the connection or an object created through it still keeps the session open.
    pub fn is_alive(&self) -> bool {
        self.conn.strong_count() > 0
    }
}

#[derive(Debug, DropHandle)]
#[drop_handle(ffi::duckdb_v2_connection_destroy)]
pub(crate) struct InnerConnection {
    pub handle: ffi::duckdb_v2_connection_handle,
}

// SAFETY: `Connection` is `!Sync`, so the only concurrent calls on this handle come from
// `InterruptHandle` (an atomic store) and `QueryProgressTracker` (atomic progress reads).
unsafe impl Send for InnerConnection {}
unsafe impl Sync for InnerConnection {}

/// The scope values, types, data chunks and column data collections are created in.
///
/// A connection's or context's factory is thread-bound, since it reads that client's settings:
///
/// ```compile_fail,E0277
/// fn assert_sync<T: Sync>() {}
/// assert_sync::<duckdb_neo::connection::Factory>();
/// ```
#[derive(Debug, AsRaw, FromRaw)]
pub struct Factory {
    pub(crate) handle: ffi::duckdb_v2_factory_handle,
    // Not `Sync`: casts read the client's settings while `SET` writes them, neither under a lock.
    _not_sync: PhantomData<Cell<()>>,
}

unsafe impl Send for Factory {}

impl Factory {
    pub(crate) fn new(handle: ffi::duckdb_v2_factory_handle) -> Self {
        Factory {
            handle,
            _not_sync: PhantomData,
        }
    }
}

/// Provides the factory used to create types, values, and data containers.
pub trait HasFactory {
    /// Return this object's factory, initializing it if needed.
    fn factory(&self) -> Result<&Factory>;
}

impl HasFactory for Factory {
    fn factory(&self) -> Result<&Factory> {
        Ok(self)
    }
}

impl<T: HasFactory + ?Sized> HasFactory for &T {
    fn factory(&self) -> Result<&Factory> {
        (**self).factory()
    }
}

/// Type and value operations available through a connection or callback context.
pub trait FFILink: HasFactory {
    /// Create a logical type using this connection or context.
    fn logical_type_create(&self, name: &str, parameters: Parameters<'_>) -> Result<LogicalType> {
        LogicalType::create(self, name, parameters)
    }

    /// Create a logical type from its primitive ID using this connection or context.
    fn logical_type_create_from_id(&self, type_id: LogicalTypeID, parameters: Parameters<'_>) -> Result<LogicalType> {
        LogicalType::create_from_id(self, type_id, parameters)
    }

    /// Cast a value using this connection or context.
    fn value_cast(&self, value: &Value, target_type: &LogicalType) -> Result<Value> {
        value.cast(self, target_type)
    }

    #[doc(hidden)]
    fn create_value(&self, input: ValueInput<'_>) -> Result<Value> {
        value::create(self.factory()?, input)
    }

    /// Find a type that all `logical_types` can implicitly cast to, as in a SQL list literal.
    /// Returns an error for an empty slice, `ANY`, or types with no common type.
    fn common_type(&self, logical_types: &[LogicalType]) -> Result<LogicalType> {
        let types = logical_types.iter().map(|x| x.handle).collect::<Vec<_>>();
        check_api_call!(
            ffi::duckdb_v2_factory_create_common_type,
            self.factory()?.raw(),
            types.as_ptr(),
            types.len() as u64,
            RET
        )
        .map(|handle| LogicalType { handle })
    }
}

impl FFILink for Connection {}

mod sealed {
    use crate::{connection::Connection, extension::Extension, handles::*, links::ConnectionOrigin};

    #[allow(private_bounds)]
    pub trait Sealed:
        ScalarFunctionBuilderLink
        + AggregateFunctionBuilderLink
        + TableFunctionBuilderLink
        + CustomOptionBuilderLink
        + PragmaFunctionBuilderLink
        + CastFunctionLink
        + CopyFunctionBuilderLink
        + CustomTypeBuilderLink
        + MultiFileFunctionLink
        + ReplacementScanBuilderLink
        + ConnectionOrigin
    {
    }

    impl Sealed for Connection {}
    impl Sealed for Extension {}
}

/// What functions, types, casts and options register on: a [`Connection`] or an
/// [`Extension`](crate::extension::Extension).
///
/// Lets one function register an extension's functionality from its entrypoint and on a
/// connection alike, for example in tests. Macro functions and log sinks
/// register on an extension only.
///
/// ```
/// use duckdb_neo::{
///     Parameters, Result,
///     connection::FunctionRegistrar,
///     environment::{Environment, StorageLocation},
///     scalar::MicroScalar,
///     vector::Vector,
/// };
///
/// fn register_functions(link: &impl FunctionRegistrar) -> Result<()> {
///     MicroScalar::create("negate", |_ctx, input: Vector<'_, i32>, mut output: Vector<'_, i32>| {
///         let mut writer = output.writer()?;
///         for (row, value) in input.reader()?.iter().enumerate() {
///             writer.set_option(row, value.map(|value| -value).as_ref())?;
///         }
///         Ok(())
///     })
///     .register(link)
/// }
///
/// # fn main() -> Result<()> {
/// let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
/// register_functions(&conn)?;
/// let chunk = conn.query("SELECT negate(7)", Parameters::None)?.next_chunk()?.unwrap();
/// assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&-7));
/// # Ok(())
/// # }
/// ```
///
/// It is sealed:
///
/// ```compile_fail,E0277
/// use duckdb_neo::connection::{FFILink, Factory, FunctionRegistrar, HasFactory};
///
/// struct Mine;
/// impl HasFactory for Mine {
///     fn factory(&self) -> duckdb_neo::Result<&Factory> {
///         unimplemented!()
///     }
/// }
/// impl FFILink for Mine {}
/// impl FunctionRegistrar for Mine {}
/// ```
pub trait FunctionRegistrar: sealed::Sealed + FFILink {}

impl FunctionRegistrar for Connection {}
impl FunctionRegistrar for crate::extension::Extension {}

impl<T: FFILink + ?Sized> FFILink for &T {
    fn logical_type_create(&self, name: &str, parameters: Parameters<'_>) -> Result<LogicalType> {
        (*self).logical_type_create(name, parameters)
    }

    fn logical_type_create_from_id(&self, type_id: LogicalTypeID, parameters: Parameters<'_>) -> Result<LogicalType> {
        (*self).logical_type_create_from_id(type_id, parameters)
    }

    fn value_cast(&self, value: &Value, target_type: &LogicalType) -> Result<Value> {
        (*self).value_cast(value, target_type)
    }

    fn create_value(&self, input: ValueInput<'_>) -> Result<Value> {
        (*self).create_value(input)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {

    use crate::{
        Parameters,
        connection::FFILink,
        environment::{Environment, StorageLocation},
        error::DuckDBError,
        logical_type::{LogicalType, LogicalTypeID},
        types::{DuckDBType, List},
    };

    #[test]
    fn test_connection_execute() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

        conn.execute("CREATE TABLE test(x INTEGER)", Parameters::None)?;

        let count = conn.execute(
            "INSERT INTO test FROM range(0,10000) as x where x % $1 = 0",
            Parameters::positional(&[&10]),
        )?;

        assert_eq!(count, 1000);

        Ok(())
    }

    #[test]
    fn test_connection_owned_sql_and_prepare() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let sql = String::from("CREATE TABLE owned_sql(i INTEGER)");
        conn.execute(&sql, Parameters::None)?;
        conn.execute(String::from("INSERT INTO owned_sql VALUES (7)"), Parameters::None)?;
        let chunk = conn
            .query(format!("SELECT i + {} FROM owned_sql", 1), Parameters::None)?
            .next_chunk()?
            .unwrap();
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&8));

        let prepared = conn.prepare(String::from("SELECT $1::INTEGER"), true)?;
        for value in [42_i32, 84] {
            let mut result = prepared.execute(Parameters::positional(&[&value]))?;
            let chunk = result.next_chunk()?.unwrap();
            assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&value));
            assert!(result.next_chunk()?.is_none());
        }
        assert!(prepared.reuses_plan()?);
        Ok(())
    }

    #[test]
    fn test_connection_query() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

        let chunk = conn
            .query(
                "SELECT $1::INTEGER WHERE $2 = 'hello'",
                Parameters::positional(&[&10_i32, &"hello"]),
            )?
            .next_chunk()?
            .unwrap();
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&10));

        conn.execute("SELECT $1", Parameters::positional(&[&(42_i32, "duck")]))?;

        let chunk = conn
            .query("SELECT $test", Parameters::named(&[("test", &2)]))?
            .next_chunk()?
            .unwrap();
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&2));

        let mut result = conn.query(
            "SELECT * FROM range(0, 20000) as x where x % $mod = 0",
            Parameters::named(&[("mod", &5)]),
        )?;

        let mut i = 0;

        while let Some(chunk) = result.next_chunk()? {
            let vector = chunk.get_vector_at::<i64>(0)?;

            for value in vector.reader()?.iter() {
                assert_eq!(value, Some(&(i as i64 * 5)));
                i += 1;
            }
        }
        assert_eq!(i, 4000);

        Ok(())
    }

    #[test]
    fn test_connection_rejects_invalid_statement_counts() -> crate::Result<()> {
        use crate::error::DuckDBError;

        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

        for sql in ["", "  ;  ", "SELECT 1; SELECT 2"] {
            let error = conn.execute(sql, Parameters::None).unwrap_err();
            assert_eq!(error.code, DuckDBError::InputInvalid);
            let error = conn.query(sql, Parameters::None).unwrap_err();
            assert_eq!(error.code, DuckDBError::InputInvalid);
        }
        assert!(conn.parse("SELECT '\0'").is_err());

        Ok(())
    }

    #[test]
    fn test_connection_preserves_second_statement_parse_error() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let sql = "SELECT 1; SELECT FROM";
        let mut statements = conn.parse(sql)?;
        statements.next().unwrap()?;
        let expected = statements.next().unwrap().unwrap_err();

        let error = conn.execute(sql, Parameters::None).unwrap_err();
        assert_eq!(error.code, expected.code);
        assert_eq!(error.message, expected.message);

        Ok(())
    }

    #[test]
    fn test_connection_query_parsed_statements() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let statements = conn.parse("SELECT 42")?;
        let mut result = conn.query(statements, Parameters::None)?;
        let chunk = result.next_chunk()?.unwrap();

        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));

        Ok(())
    }

    #[test]
    fn test_connection_idle_interrupt() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        conn.interrupt_query()?;
        let chunk = conn.query("SELECT 42", Parameters::None)?.next_chunk()?.unwrap();
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
        Ok(())
    }

    #[test]
    fn test_interrupt_handle_kept_alive_by_chunk() -> crate::Result<()> {
        use crate::{DuckDBType, data_chunk::DataChunk};

        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let handle = conn.interrupt_handle();
        let chunk = DataChunk::create(&conn, [i32::logical_type(&conn)?], true)?.copy(&conn)?;
        drop(conn);
        assert!(handle.is_alive());
        handle.interrupt()?;
        drop(chunk);
        assert!(!handle.is_alive());
        Ok(())
    }

    #[test]
    fn test_context_config() -> crate::Result<()> {
        use crate::{
            DuckDBType, FromValue,
            connection::{Context, SettingScope},
            data_chunk::VectorCollection,
            scalar::{ScalarCallbacks, ScalarFunctionBuilder},
            signature::SignatureBuilder,
            vector::{Unknown, Vector},
        };

        struct ReadThreads;
        impl ScalarCallbacks for ReadThreads {
            type BindData = ();
            type InitData = ();

            fn exec(
                &self,
                context: &Context,
                _bind_data: Option<&()>,
                _init_data: Option<&mut ()>,
                _input: &mut VectorCollection,
                output: Vector<'_, Unknown>,
            ) -> crate::Result<()> {
                let (value, _) = context.config()?.get_value("threads")?;
                let mut output = output.cast::<i64>()?;
                output.set_size(1)?;
                output.writer()?.set_option(0, i64::from_value(&value)?.as_ref())
            }
        }

        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        conn.config()?.set_text("threads", "2", SettingScope::Global)?;
        ScalarFunctionBuilder::new(
            "context_threads",
            SignatureBuilder::new().return_type(i64::logical_type(&conn)?),
            ReadThreads,
        )
        .register(&conn)?;
        let chunk = conn
            .query("SELECT context_threads()", Parameters::None)?
            .next_chunk()?
            .unwrap();
        assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&2));
        Ok(())
    }

    #[test]
    fn test_interrupt_handle_clone() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let handle = conn.interrupt_handle();
        let cloned = handle.clone();
        assert!(handle.is_alive());
        assert!(cloned.is_alive());
        drop(conn);
        assert!(!handle.is_alive());
        assert!(!cloned.is_alive());
        cloned.interrupt()?;
        Ok(())
    }

    #[test]
    fn test_interrupt_after_connection_close() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let interrupt = conn.interrupt_handle();

        let statements = conn.parse("SELECT * FROM RANGE(0, 10_000)")?;

        let mut result = conn.query(statements, Parameters::None)?;

        let _ = result.next_chunk()?.unwrap();

        assert!(interrupt.is_alive());

        interrupt.interrupt()?;

        assert!(result.next_chunk().is_err());

        drop(result);
        drop(conn);

        assert!(!interrupt.is_alive());

        interrupt.interrupt()?;

        Ok(())
    }

    #[test]
    fn test_common_type() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        assert_eq!(
            conn.common_type(&[i16::logical_type(&conn)?, i32::logical_type(&conn)?])?
                .id()?,
            LogicalTypeID::Integer
        );

        assert!(
            conn.common_type(&[List::<i16>::logical_type(&conn)?, i32::logical_type(&conn)?])
                .is_err(),
        );

        assert_eq!(
            conn.common_type(&[bool::logical_type(&conn)?, u64::logical_type(&conn)?])?
                .id()?,
            LogicalTypeID::UBigInt
        );

        let common_text = |types: &[&str]| -> crate::Result<String> {
            let types = types
                .iter()
                .map(|text| LogicalType::from_text(&conn, text))
                .collect::<crate::Result<Vec<_>>>()?;
            conn.common_type(&types)?.to_text()
        };
        assert_eq!(common_text(&["DECIMAL(4,1)", "DECIMAL(5,4)"])?, "DECIMAL(7,4)");
        assert_eq!(common_text(&["INTEGER[]", "BIGINT[]"])?, "BIGINT[]");
        assert_eq!(common_text(&["VARCHAR"])?, "VARCHAR");

        let error = conn.common_type(&[]).unwrap_err();
        assert_eq!(error.code, DuckDBError::InputInvalid);
        let error = common_text(&["INTEGER[]", "INTEGER"]).unwrap_err();
        assert_eq!(error.code, DuckDBError::QueryNotImplemented);

        Ok(())
    }
}
