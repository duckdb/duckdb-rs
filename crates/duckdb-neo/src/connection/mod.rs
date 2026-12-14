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
//! to extension callbacks, which can run SQL on a connection in its transaction.

use std::{cell::Cell, marker::PhantomData, sync::Weak};

use crate::{
    AsRaw, DropHandle, FromRaw, Result,
    builder_helpers::ffi_enum_redeclaration,
    error::{Error, check_api_call},
    ffi,
    statement::{Statement, Statements},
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

/// A connection handle, which keeps its database alive without its [`Instance`](crate::instance::Instance).
///
/// A connection in a callback's transaction must close before its callback returns, so nothing created
/// through it keeps it open.
#[derive(Debug, DropHandle)]
#[drop_handle(ffi::duckdb_v2_connection_destroy)]
pub(crate) struct InnerConnection {
    pub handle: ffi::duckdb_v2_connection_handle,
    pub in_callback_transaction: bool,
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

/// How [`Connection::profiling_information`] renders a query profile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ProfilingFormat {
    /// A JSON object with the query, its metrics and its operator tree.
    Json,
    /// A text operator tree with a summary, as DuckDB prints it by default.
    Text,
    /// A YAML operator tree.
    Yaml,
    /// The same as [`Text`](Self::Text), under the name of the `enable_profiling` option.
    QueryTree,
    /// The same as [`Text`](Self::Text), under the name of the `enable_profiling` option.
    QueryTreeOptimizer,
    /// A standalone HTML page.
    Html,
    /// A Graphviz `digraph`.
    Graphviz,
    /// A Mermaid flowchart.
    Mermaid,
    /// Nothing: an empty string.
    None,
}

impl ProfilingFormat {
    /// Return the name DuckDB knows the format by, e.g. `json` or `no_output`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Text => "text",
            Self::Yaml => "yaml",
            Self::QueryTree => "query_tree",
            Self::QueryTreeOptimizer => "query_tree_optimizer",
            Self::Html => "html",
            Self::Graphviz => "graphviz",
            Self::Mermaid => "mermaid",
            Self::None => "no_output",
        }
    }
}

impl std::fmt::Display for ProfilingFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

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
        + SecretFunctionBuilderLink
        + ReplacementScanBuilderLink
        + VirtualFileSystemBuilderLink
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
///     connection::{Context, FunctionRegistrar},
///     environment::{Environment, StorageLocation},
///     scalar::{ScalarFunctionBuilder, ScalarTarget, UnaryScalarCallbacks},
/// };
///
/// struct Negate;
///
/// impl UnaryScalarCallbacks for Negate {
///     type Input = i32;
///     type Output = i32;
///     type BindData = ();
///     type InitData = ();
///
///     fn invoke(&self, _: &Context, _: &(), _: &mut (), value: Option<&i32>, target: &mut ScalarTarget<'_, '_, i32>) -> Result<()> {
///         target.set_option(value.map(|value| -value).as_ref())
///     }
/// }
///
/// fn register_functions(link: &impl FunctionRegistrar) -> Result<()> {
///     ScalarFunctionBuilder::unary("negate", Negate).register(link)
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
/// use duckdb_neo::connection::{Factory, FunctionRegistrar, HasFactory};
///
/// struct Mine;
/// impl HasFactory for Mine {
///     fn factory(&self) -> duckdb_neo::Result<&Factory> {
///         unimplemented!()
///     }
/// }
/// impl FunctionRegistrar for Mine {}
/// ```
pub trait FunctionRegistrar: sealed::Sealed + HasFactory {}

impl FunctionRegistrar for Connection {}
impl FunctionRegistrar for crate::extension::Extension {}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {

    use crate::{
        Parameters,
        connection::{Connection, ProfilingFormat, SettingScope},
        environment::{Environment, StorageLocation},
        error::DuckDBError,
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
        // SQL is passed with its length, so an embedded NUL is part of the text.
        assert!(conn.parse("SELECT '\0'")?.next().unwrap().is_ok());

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
            scalar::{ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder},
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
                _input: ScalarExecInput<'_, Self>,
                _init_data: Option<&mut ()>,
                _vectors: &mut VectorCollection,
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

    /// A connection that profiles its queries without printing the profiles.
    fn profiling_connection() -> crate::Result<Connection> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        conn.config()?
            .set_text("enable_profiling", "no_output", SettingScope::Session)?;
        conn.set_profiling(true)?;
        Ok(conn)
    }

    #[test]
    fn test_profiling_information_without_profiling() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        conn.execute("SELECT 42", Parameters::None)?;
        let text = conn.profiling_information(ProfilingFormat::Text)?;
        assert!(text.contains("profiling is disabled"), "{text}");
        Ok(())
    }

    #[test]
    fn test_profiling_information_formats() -> crate::Result<()> {
        let conn = profiling_connection()?;
        conn.execute("SELECT 42 AS answer", Parameters::None)?;
        let render = |format| conn.profiling_information(format);

        let json = render(ProfilingFormat::Json)?;
        assert!(json.trim_start().starts_with('{'), "{json}");
        assert!(
            json.contains("SELECT 42 AS answer") && json.contains("\"operator\""),
            "{json}"
        );

        let text = render(ProfilingFormat::Text)?;
        assert!(
            text.contains("Projections: answer") && text.contains("Dummy Scan"),
            "{text}"
        );
        // The query tree names render the same profile the same way.
        assert_eq!(render(ProfilingFormat::QueryTree)?, text);
        assert_eq!(render(ProfilingFormat::QueryTreeOptimizer)?, text);

        let yaml = render(ProfilingFormat::Yaml)?;
        assert!(yaml.contains("name: \"PROJECTION\""), "{yaml}");
        let html = render(ProfilingFormat::Html)?;
        assert!(html.trim_start().starts_with("<!DOCTYPE html>"), "{html}");
        let graphviz = render(ProfilingFormat::Graphviz)?;
        assert!(graphviz.trim_start().starts_with("digraph"), "{graphviz}");
        let mermaid = render(ProfilingFormat::Mermaid)?;
        assert!(mermaid.trim_start().starts_with("flowchart"), "{mermaid}");

        assert_eq!(render(ProfilingFormat::None)?, "");
        Ok(())
    }

    #[test]
    fn test_profiling_information_follows_profiled_queries() -> crate::Result<()> {
        let conn = profiling_connection()?;
        conn.execute("SELECT 1 AS first_query", Parameters::None)?;
        conn.execute("SELECT 2 AS second_query", Parameters::None)?;
        let text = conn.profiling_information(ProfilingFormat::Text)?;
        assert!(text.contains("second_query") && !text.contains("first_query"), "{text}");

        // Unavailable while a query result is still live.
        let result = conn.query("SELECT * FROM range(1000)", Parameters::None)?;
        let error = conn.profiling_information(ProfilingFormat::Text).unwrap_err();
        assert_eq!(error.code, DuckDBError::ResourceInUse);
        drop(result);

        conn.set_profiling(false)?;
        let text = conn.profiling_information(ProfilingFormat::Text)?;
        assert!(text.contains("profiling is disabled"), "{text}");
        Ok(())
    }
}
