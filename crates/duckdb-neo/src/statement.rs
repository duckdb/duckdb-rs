//! Parsing, binding, and preparing SQL statements.

use std::ptr::NonNull;

use std::sync::Arc;

use crate::api;
use crate::column_data_collection::ColumnDataCollection;
use crate::ffi_str::{DuckDBStr, str_arrays};
use crate::{
    AsRaw, DropHandle, FromRaw, Parameters, Result,
    connection::Connection,
    ffi,
    parameter::ParameterValue,
    query_result::{ArrowQueryResult, QueryResult, StatementType},
    raw::RawExt,
    schema::Schema,
};

/// Parameter buffers passed to an execute call.
///
/// Owns the converted values, so their handles stay valid for the call.
struct ParameterBuffers<'a> {
    _values: Vec<ParameterValue<'a>>,
    handles: Vec<ffi::duckdb_v2_value_handle>,
    names: Option<(Vec<*const std::os::raw::c_char>, Vec<ffi::idx_t>)>,
}

impl ParameterBuffers<'_> {
    fn names_ptr(&self) -> *const *const std::os::raw::c_char {
        self.names
            .as_ref()
            .filter(|(names, _)| !names.is_empty())
            .map_or(std::ptr::null(), |(names, _)| names.as_ptr())
    }

    fn names_lengths_ptr(&self) -> *const ffi::idx_t {
        self.names
            .as_ref()
            .filter(|(_, lengths)| !lengths.is_empty())
            .map_or(std::ptr::null(), |(_, lengths)| lengths.as_ptr())
    }

    fn values_ptr(&self) -> *const ffi::duckdb_v2_value_handle {
        if self.handles.is_empty() {
            std::ptr::null()
        } else {
            self.handles.as_ptr()
        }
    }

    fn len(&self) -> u64 {
        self.handles.len() as u64
    }
}

/// Schemas resolved while binding a statement.
#[derive(Debug)]
pub struct SchemaBind {
    /// The statement's result columns.
    pub schema: Schema,
    /// The statement's parameters.
    pub parameters: Schema,
}

/// Parsed statements from one SQL string.
///
/// Parsing does not bind names, access the catalog, or execute SQL. Errors may
/// be reported when the iterator reaches the affected statement.
///
/// # Example
/// ```
/// use duckdb_neo::{environment::Environment, environment::StorageLocation};
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let env = Environment::new()?;
/// let instance = env.open(StorageLocation::InMemory)?;
/// let conn = instance.connect()?;
///
/// let statements = conn.parse("SELECT 1; SELECT 2; ; SELECT 42")?;
///
/// assert_eq!(statements.count(), 3);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, AsRaw, FromRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_statement_iterator_destroy)]
pub struct Statements {
    pub(crate) handle: NonNull<ffi::_duckdb_v2_statement_iterator>,
}

impl Statements {
    /// Parse SQL to run, without binding; a syntax error aborts the active transaction like a failed execution.
    ///
    /// Uses the connection's parser configuration. Syntax errors surface from the iterator.
    pub fn parse(conn: &Connection, sql: impl AsRef<str>) -> Result<Statements> {
        Self::parse_sql(conn, sql.as_ref(), true)
    }

    /// Parse SQL only to inspect it, e.g. with [`Statement::bind`]; a syntax error leaves the transaction usable.
    pub fn parse_inspect(conn: &Connection, sql: impl AsRef<str>) -> Result<Statements> {
        Self::parse_sql(conn, sql.as_ref(), false)
    }

    fn parse_sql(conn: &Connection, sql: &str, invalidate: bool) -> Result<Statements> {
        api::handle!(
            Statements,
            ffi::duckdb_v2_parse_sql,
            conn.raw(),
            sql.as_ptr().cast(),
            sql.len() as ffi::idx_t,
            invalidate,
            RET
        )
    }
}

impl Iterator for Statements {
    type Item = Result<Statement<'static>>;

    fn next(&mut self) -> Option<Self::Item> {
        let handle = match api::call!(ffi::duckdb_v2_statement_iterator_next, self.raw(), RET) {
            Ok(handle) => handle,
            Err(e) => return Some(Err(e)),
        };
        // DuckDB returns a null statement at the end of the input.
        NonNull::new(handle).map(|handle| {
            Ok(Statement {
                handle,
                collections: BoundCollections::default(),
            })
        })
    }
}

/// The collections bound to a statement with [`Statement::add_collection`].
///
/// The statement, its prepared copies and every result executing it share them,
/// since DuckDB reads them for as long as any of those is live.
#[derive(Debug, Default, Clone)]
pub struct BoundCollections<'a>(Vec<Arc<ColumnDataCollection<'a>>>);

/// A single parsed SQL statement.
///
/// A statement can be bound to inspect its input and output schemas,
/// prepared for repeated execution, or passed to
/// [`Connection::query`].
#[derive(Debug, AsRaw, FromRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_sql_statement_destroy)]
pub struct Statement<'a> {
    /// The owned DuckDB statement handle.
    pub(crate) handle: NonNull<ffi::_duckdb_v2_sql_statement>,
    collections: BoundCollections<'a>,
}

impl<'a> Statement<'a> {
    /// Bind the statement and return its result and parameter schemas.
    pub fn bind(&self, conn: &Connection) -> Result<SchemaBind> {
        let mut out_parameters = std::ptr::null_mut();

        let schema = api::handle!(
            Schema,
            ffi::duckdb_v2_statement_bind,
            conn.raw(),
            self.raw(),
            RET,
            &raw mut out_parameters
        )?;
        let parameters = Schema {
            handle: api::non_null(out_parameters)?,
        };
        Ok(SchemaBind { schema, parameters })
    }

    /// Bind `collection` under `name`, so the statement can read it like a table.
    ///
    /// The statement takes ownership: the collection lives as long as the
    /// statement, its prepared copies, or any result executing it.
    ///
    /// Accepts SELECT, INSERT, UPDATE, DELETE and MERGE INTO statements only.
    /// Empty names and names already defined as common table expressions are rejected.
    ///
    /// Columns use their explicit names from [`ColumnParameter::Named`](crate::column_data_collection::ColumnParameter::Named),
    /// or `col1` through `colN` for positional columns; empty column names are rejected.
    pub fn add_collection(mut self, collection: ColumnDataCollection<'a>, name: &str) -> Result<Self> {
        let column_names = collection
            .column_names
            .as_ref()
            .map(|names| str_arrays(names.iter().map(String::as_str)));

        api::call!(
            ffi::duckdb_v2_statement_add_collection,
            self.raw(),
            name.as_ptr().cast(),
            name.len() as ffi::idx_t,
            collection.raw(),
            column_names
                .as_ref()
                .map_or(std::ptr::null(), |(ptrs, _)| ptrs.as_ptr()),
            column_names
                .as_ref()
                .map_or(std::ptr::null(), |(_, lengths)| lengths.as_ptr()),
            column_names.as_ref().map_or(0, |(ptrs, _)| ptrs.len() as u64)
        )?;

        self.collections.0.push(Arc::new(collection));
        Ok(self)
    }

    fn prepare_params<'p>(conn: &Connection, params: Parameters<'p>) -> Result<ParameterBuffers<'p>> {
        let (names, values) = params.into_values(conn)?;
        let handles = values.iter().map(|value| value.as_value().raw()).collect();
        let names = names.map(str_arrays);

        Ok(ParameterBuffers {
            _values: values,
            handles,
            names,
        })
    }

    /// Start the statement and return its lazy, streaming result.
    ///
    /// Execution advances as the result is stepped or iterated. The connection
    /// cannot start another statement while that result remains live.
    pub fn query<'conn>(&self, conn: &'conn Connection, params: Parameters<'_>) -> Result<QueryResult<'conn>>
    where
        'a: 'conn,
    {
        let params = Self::prepare_params(conn, params)?;

        api::call!(
            ffi::duckdb_v2_statement_execute,
            conn.raw(),
            self.raw(),
            params.names_ptr(),
            params.names_lengths_ptr(),
            params.values_ptr(),
            params.len(),
            RET
        )
        .and_then(api::non_null)
        .map(|handle| QueryResult::new(handle, self.collections.clone()))
    }

    /// Start the statement and return its lazy, streaming Arrow result.
    ///
    /// Arrays hold at most `batch_size` rows; `None` or `Some(0)` selects
    /// DuckDB's default of 131,072. The connection cannot start another
    /// statement while that result remains live.
    pub fn arrow_query<'conn>(
        &self,
        conn: &'conn Connection,
        params: Parameters<'_>,
        batch_size: Option<usize>,
    ) -> Result<ArrowQueryResult<'conn>>
    where
        'a: 'conn,
    {
        let params = Self::prepare_params(conn, params)?;

        api::call!(
            ffi::duckdb_v2_statement_execute_arrow,
            conn.raw(),
            self.raw(),
            params.names_ptr(),
            params.names_lengths_ptr(),
            params.values_ptr(),
            params.len(),
            batch_size.unwrap_or_default() as u64,
            RET
        )
        .and_then(api::non_null)
        .map(|handle| ArrowQueryResult::new(handle, self.collections.clone()))
    }

    /// Prepare the statement for repeated execution.
    ///
    /// When `require_cacheable` is true, preparation fails unless the compiled
    /// plan can be reused.
    pub fn prepare<'conn>(&self, conn: &'conn Connection, require_cacheable: bool) -> Result<PreparedStatement<'conn>>
    where
        'a: 'conn,
    {
        api::call!(
            ffi::duckdb_v2_prepared_statement_create,
            conn.raw(),
            self.raw(),
            require_cacheable,
            RET
        )
        .and_then(api::non_null)
        .map(|handle| PreparedStatement {
            connection: conn,
            handle,
            collections: self.collections.clone(),
        })
    }

    /// Borrow this statement's SQL text.
    ///
    /// Includes the trailing terminator and whitespace, but excludes whitespace
    /// and comments before the first token.
    pub fn get_text(&self) -> Result<&str> {
        api::call!(ffi::duckdb_v2_sql_statement_get_text, self.raw(), RET, RET_2)
            .map(|x| DuckDBStr::from_raw(x).as_str().unwrap_or_default())
    }

    /// Return the statement type as classified by the parser, before execution-time rewrites.
    pub fn get_type(&self) -> Result<StatementType> {
        let val = api::call!(ffi::duckdb_v2_sql_statement_get_type, self.raw(), RET)?;
        val.try_into()
    }

    /// Return the number of distinct parameters found by the parser, counting repeated uses once.
    pub fn parameter_count(&self) -> Result<usize> {
        api::call!(ffi::duckdb_v2_sql_statement_get_parameter_count, self.raw(), RET).map(|x| x as usize)
    }

    /// Return the parameter's binding key at the zero-based index in binding order.
    ///
    /// Keys omit the `$` prefix: `"1"` for `$1`, or `"name"` for `$name`.
    /// Positional keys may have gaps.
    pub fn parameter_name(&self, index: usize) -> Result<&str> {
        api::call!(
            ffi::duckdb_v2_sql_statement_get_parameter_name,
            self.raw(),
            index as u64,
            RET,
            RET_2
        )
        .map(|x| DuckDBStr::from_raw(x).as_str().unwrap_or_default())
    }

    /// Borrow all parameter binding keys in binding order.
    pub fn parameter_names(&self) -> Result<Vec<&str>> {
        (0..self.parameter_count()?)
            .map(|index| self.parameter_name(index))
            .collect()
    }
}

/// A statement bound and planned for repeated execution.
///
/// Execution accepts named or positional [`Parameters`] and is
/// lazy: work begins when the returned [`QueryResult`] is consumed. The
/// prepared statement remains associated with the connection used to create it.
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_prepared_statement_destroy)]
pub struct PreparedStatement<'a> {
    connection: &'a Connection,
    /// The owned DuckDB prepared-statement handle.
    pub(crate) handle: NonNull<ffi::_duckdb_v2_prepared_statement>,
    collections: BoundCollections<'a>,
}

impl<'a> PreparedStatement<'a> {
    /// Execute with optional positional or named parameters.
    pub fn execute(&self, parameters: Parameters<'_>) -> Result<QueryResult<'a>> {
        let params = Statement::prepare_params(self.connection, parameters)?;

        api::call!(
            ffi::duckdb_v2_prepared_statement_execute,
            self.raw(),
            params.names_ptr(),
            params.names_lengths_ptr(),
            params.values_ptr(),
            params.len(),
            RET
        )
        .and_then(api::non_null)
        .map(|handle| QueryResult::new(handle, self.collections.clone()))
    }

    /// Start execution with positional or named parameters and return a lazy Arrow result.
    ///
    /// Arrays hold at most `batch_size` rows; `None` or `Some(0)` selects
    /// DuckDB's default of 131,072.
    pub fn execute_arrow(&self, parameters: Parameters<'_>, batch_size: Option<usize>) -> Result<ArrowQueryResult<'a>> {
        let params = Statement::prepare_params(self.connection, parameters)?;

        api::call!(
            ffi::duckdb_v2_prepared_statement_execute_arrow,
            self.raw(),
            params.names_ptr(),
            params.names_lengths_ptr(),
            params.values_ptr(),
            params.len(),
            batch_size.unwrap_or_default() as u64,
            RET
        )
        .and_then(api::non_null)
        .map(|handle| ArrowQueryResult::new(handle, self.collections.clone()))
    }

    /// Return whether executions reuse the compiled plan.
    pub fn reuses_plan(&self) -> Result<bool> {
        api::call!(ffi::duckdb_v2_prepared_statement_reuses_plan, self.raw(), RET)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use arrow_array::ffi::FFI_ArrowArray;

    use crate::{
        DuckDBType, Parameters,
        column_data_collection::ColumnDataCollection,
        connection::Connection,
        data_chunk::DataChunk,
        environment::{Environment, StorageLocation},
        ffi,
        statement::Statements,
    };

    #[test]
    fn test_statement_borrowed_text_and_parameter_names() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let statement = conn.parse("SELECT $lo, $hi, $lo; ")?.next().unwrap()?;

        let text: &str = statement.get_text()?;
        assert_eq!(text, "SELECT $lo, $hi, $lo; ");
        let first: &str = statement.parameter_name(0)?;
        assert_eq!(first, "lo");
        assert_eq!(statement.parameter_names()?, ["lo", "hi"]);
        assert_eq!(statement.parameter_name(0)?.as_ptr(), first.as_ptr());
        Ok(())
    }

    fn parse_error_in_transaction(
        parse: impl Fn(&Connection, &str) -> crate::Result<Statements>,
        invalidates: bool,
    ) -> crate::Result<i64> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)?;
        conn.execute("BEGIN", Parameters::None)?;
        conn.execute("INSERT INTO t VALUES (1)", Parameters::None)?;

        let error = parse(&conn, "SELEC 1")?
            .next()
            .expect("one statement")
            .expect_err("parse should fail");
        assert!(error.message.contains("syntax error"), "{error}");

        let insert = conn.execute("INSERT INTO t VALUES (2)", Parameters::None);
        assert_eq!(insert.is_ok(), !invalidates, "{insert:?}");
        conn.execute("COMMIT", Parameters::None)?;

        let chunk = conn
            .query("SELECT count(*)::BIGINT FROM t", Parameters::None)?
            .next_chunk()?
            .expect("one chunk");
        Ok(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.copied().unwrap())
    }

    #[test]
    fn test_parse_inspect_error_keeps_transaction() -> crate::Result<()> {
        assert_eq!(
            parse_error_in_transaction(|c, s| Statements::parse_inspect(c, s), false)?,
            2
        );
        assert_eq!(parse_error_in_transaction(|c, s| c.parse_inspect(s), false)?, 2);
        Ok(())
    }

    #[test]
    fn test_parse_error_aborts_transaction() -> crate::Result<()> {
        assert_eq!(parse_error_in_transaction(|c, s| Statements::parse(c, s), true)?, 0);
        assert_eq!(parse_error_in_transaction(|c, s| c.parse(s), true)?, 0);
        Ok(())
    }

    #[test]
    fn test_prepared_statement_named_parameters() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let mut statements = Statements::parse(
            &conn,
            "SELECT x FROM range(0, 100) as t(x) WHERE x >= $lo AND x < $hi ORDER BY x",
        )?;
        let statement = statements.next().unwrap()?.prepare(&conn, true)?;

        // Bind in a different order than they appear in the SQL, so binding
        // only succeeds if the names reach DuckDB intact.
        let mut query = statement.execute(crate::Parameters::named(&[("hi", &15), ("lo", &10)]))?;

        let mut values = Vec::new();
        while let Some(chunk) = query.next_chunk()? {
            values.extend(chunk.get_vector_at::<i64>(0)?.reader()?.iter().flatten().copied());
        }
        assert_eq!(values, (10..15).collect::<Vec<i64>>());

        Ok(())
    }

    #[test]
    fn test_prepared_statement_arrow() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let mut statements = Statements::parse(
            &conn,
            "SELECT x FROM range(0, 10_000) as t(x) WHERE x >= $lo AND x < $hi ORDER BY x",
        )?;
        let statement = statements.next().unwrap()?.prepare(&conn, true)?;

        // Bind in a different order than they appear in the SQL, so binding
        // only succeeds if the names reach DuckDB intact.
        let mut query = statement.execute_arrow(crate::Parameters::named(&[("hi", &9000), ("lo", &42)]), Some(10))?;

        let mut total_len = 0;
        let mut total_batches = 0;
        while let Some(array) = query.next_array()? {
            // Inspect through arrow-rs, as a caller using its FFI types would.
            let array = unsafe { std::mem::transmute::<ffi::ArrowArray, FFI_ArrowArray>(array.into_raw()) };
            assert_eq!(array.num_children(), 1);
            total_len += array.len();
            total_batches += 1;
        }

        assert_eq!(total_len, 9000 - 42);
        assert_eq!(total_batches, 896);

        Ok(())
    }

    #[test]
    fn test_append_column_data_collection() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let cdc = ColumnDataCollection::new(&conn, [(String::logical_type(&conn)?, "title")])?;

        let mut cdc = cdc.to_append()?;
        let mut chunk = DataChunk::create(&conn, &[String::logical_type(&conn)?], true)?;

        let mut vec = chunk.get_vector_at_mut::<String>(0)?;
        vec.set_size(3)?;
        vec.writer()?.set(0, "first")?;
        vec.writer()?.set_null(1)?;
        vec.writer()?.set(2, "third")?;

        cdc.append(&mut chunk)?;

        let cdc = cdc.to_normal();

        let mut statements = Statements::parse(&conn, "SELECT title from cdc")?;
        let statement = statements.next().unwrap()?.add_collection(cdc, "cdc")?;

        let mut query = statement.query(&conn, Parameters::None)?;

        let chunk = query.next_chunk()?.expect("one result chunk");
        let vec = chunk.get_vector_at::<String>(0)?;
        let vec_reader = vec.reader()?;

        assert_eq!(vec.len(), 3);

        assert_eq!(vec_reader.get(0)?, Some("first"));
        assert_eq!(vec_reader.get(1)?, None);
        assert_eq!(vec_reader.get(2)?, Some("third"));
        assert!(query.next_chunk()?.is_none());

        Ok(())
    }

    #[test]
    fn test_collection_outlives_statement() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let mut cdc = ColumnDataCollection::new(&conn, [(i64::logical_type(&conn)?, "x")])?.to_append()?;
        let mut chunk = DataChunk::create(&conn, &[i64::logical_type(&conn)?], true)?;
        let mut vec = chunk.get_vector_at_mut::<i64>(0)?;
        vec.set_size(2)?;
        vec.writer()?.set(0, &1)?;
        vec.writer()?.set(1, &2)?;
        cdc.append(&mut chunk)?;

        let statement = Statements::parse(&conn, "SELECT sum(x)::BIGINT FROM cdc")?
            .next()
            .unwrap()?
            .add_collection(cdc.to_normal(), "cdc")?;
        // Both outlive the statement that owns the collection.
        let prepared = statement.prepare(&conn, false)?;
        let mut query = statement.query(&conn, Parameters::None)?;
        drop(statement);

        let chunk = query.next_chunk()?.expect("one chunk");
        assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.copied(), Some(3));
        drop(query);

        let chunk = prepared.execute(Parameters::None)?.next_chunk()?.expect("one chunk");
        assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.copied(), Some(3));

        Ok(())
    }
}
