//! Prepared statements cache for faster execution.

use crate::{Connection, Result, Statement, raw_statement::RawStatement};
use hashlink::LruCache;
use std::{
    cell::RefCell,
    ops::{Deref, DerefMut},
    sync::Arc,
};

impl Connection {
    /// Prepare a SQL statement for execution, returning a previously prepared
    /// (but not currently in-use) statement if one is available. The
    /// returned statement will be cached for reuse by future calls to
    /// [`prepare_cached`](Connection::prepare_cached) once it is dropped.
    ///
    /// SQL with multiple statements is not cached. Each call executes the
    /// preceding statements and prepares the last one.
    ///
    /// ```rust,no_run
    /// # use duckdb::{Connection, Result};
    /// fn insert_new_people(conn: &Connection) -> Result<()> {
    ///     {
    ///         let mut stmt = conn.prepare_cached("INSERT INTO People (name) VALUES (?)")?;
    ///         stmt.execute(["Joe Smith"])?;
    ///     }
    ///     {
    ///         // This will return the same underlying DuckDB statement handle without
    ///         // having to prepare it again.
    ///         let mut stmt = conn.prepare_cached("INSERT INTO People (name) VALUES (?)")?;
    ///         stmt.execute(["Bob Jones"])?;
    ///     }
    ///     Ok(())
    /// }
    /// ```
    ///
    /// # Failure
    ///
    /// Will return `Err` if `sql` cannot be converted to a C-compatible string
    /// or if the underlying DuckDB call fails.
    #[inline]
    pub fn prepare_cached(&self, sql: &str) -> Result<CachedStatement<'_>> {
        self.cache.get(self, sql)
    }

    /// Set the maximum number of cached prepared statements this connection
    /// will hold. By default, a connection will hold a relatively small
    /// number of cached statements. If you need more, or know that you
    /// will not use cached statements, you
    /// can set the capacity manually using this method.
    #[inline]
    pub fn set_prepared_statement_cache_capacity(&self, capacity: usize) {
        self.cache.set_capacity(capacity);
    }

    /// Remove/finalize all prepared statements currently in the cache.
    #[inline]
    pub fn flush_prepared_statement_cache(&self) {
        self.cache.flush();
    }
}

/// Prepared statements LRU cache.
#[derive(Debug)]
pub struct StatementCache(RefCell<LruCache<Arc<str>, RawStatement>>);

#[allow(clippy::non_send_fields_in_send_ty)]
unsafe impl Send for StatementCache {}

/// Cacheable statement.
///
/// Statement will return automatically to the cache by default.
/// If you want the statement to be discarded, call
/// [`discard()`](CachedStatement::discard) on it.
pub struct CachedStatement<'conn> {
    stmt: Option<Statement<'conn>>,
    cache: &'conn StatementCache,
}

impl<'conn> Deref for CachedStatement<'conn> {
    type Target = Statement<'conn>;

    #[inline]
    fn deref(&self) -> &Statement<'conn> {
        self.stmt.as_ref().unwrap()
    }
}

impl<'conn> DerefMut for CachedStatement<'conn> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Statement<'conn> {
        self.stmt.as_mut().unwrap()
    }
}

impl Drop for CachedStatement<'_> {
    #[inline]
    fn drop(&mut self) {
        if let Some(stmt) = self.stmt.take() {
            self.cache.cache_stmt(unsafe { stmt.into_raw() });
        }
    }
}

impl CachedStatement<'_> {
    #[inline]
    fn new<'conn>(stmt: Statement<'conn>, cache: &'conn StatementCache) -> CachedStatement<'conn> {
        CachedStatement {
            stmt: Some(stmt),
            cache,
        }
    }

    /// Discard the statement, preventing it from being returned to its
    /// [`Connection`]'s collection of cached statements.
    #[inline]
    pub fn discard(mut self) {
        self.stmt = None;
    }
}

impl StatementCache {
    /// Create a statement cache.
    #[inline]
    pub fn with_capacity(capacity: usize) -> Self {
        Self(RefCell::new(LruCache::new(capacity)))
    }

    #[inline]
    fn set_capacity(&self, capacity: usize) {
        self.0.borrow_mut().set_capacity(capacity);
    }

    // Search the cache for a prepared-statement object that implements `sql`.
    // If no such prepared-statement can be found, allocate and prepare a new one.
    //
    // # Failure
    //
    // Will return `Err` if no cached statement can be found and the underlying
    // DuckDB prepare call fails.
    fn get<'conn>(&'conn self, conn: &'conn Connection, sql: &str) -> Result<CachedStatement<'conn>> {
        let trimmed = sql.trim();
        let stmt = match self.0.borrow_mut().remove(trimmed) {
            Some(raw_stmt) => Statement::new(conn, raw_stmt),
            None => {
                let (mut stmt, count) = conn.db.borrow_mut().prepare(conn, trimmed)?;
                // Only the last statement survives preparation.
                if count == 1 {
                    stmt.stmt.set_statement_cache_key(trimmed);
                }
                stmt
            }
        };
        Ok(CachedStatement::new(stmt, self))
    }

    // Return a statement to the cache.
    fn cache_stmt(&self, mut stmt: RawStatement) {
        if stmt.is_null() {
            return;
        }
        if let Some(sql) = stmt.statement_cache_key() {
            stmt.clear_bindings();
            stmt.reset_result();
            self.0.borrow_mut().insert(sql, stmt);
        }
    }

    #[inline]
    fn flush(&self) {
        let mut cache = self.0.borrow_mut();
        cache.clear();
    }
}

#[cfg(test)]
mod test {
    use super::StatementCache;
    use crate::{Connection, Result, core::LogicalTypeId, types::Value};
    use arrow::array::Int32Array;
    use fallible_iterator::FallibleIterator;

    impl StatementCache {
        fn clear(&self) {
            self.0.borrow_mut().clear();
        }

        fn len(&self) -> usize {
            self.0.borrow().len()
        }

        fn capacity(&self) -> usize {
            self.0.borrow().capacity()
        }
    }

    #[test]
    fn test_cache() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let cache = &db.cache;
        let initial_capacity = cache.capacity();
        assert_eq!(0, cache.len());
        assert!(initial_capacity > 0);

        let sql = "PRAGMA database_list";
        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());

        cache.clear();
        assert_eq!(0, cache.len());
        assert_eq!(initial_capacity, cache.capacity());
        Ok(())
    }

    #[test]
    fn test_prepare_cached_runs_preceding_statements_each_time() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE t (i INTEGER)")?;
        for expected in 1..=2 {
            let mut stmt = db.prepare_cached("INSERT INTO t VALUES (1); SELECT count(*) FROM t")?;
            assert_eq!(stmt.query_row([], |row| row.get::<_, i64>(0))?, expected);
        }
        Ok(())
    }

    #[test]
    fn test_cached_statement_clears_unread_result() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let sql = "SELECT 42";
        {
            let mut stmt = db.prepare_cached(sql)?;
            let _rows = stmt.query([])?;
        }
        assert_eq!(1, db.cache.len());

        let mut stmt = db.prepare_cached(sql)?;
        assert_eq!(0, db.cache.len());
        assert!(stmt.step()?.is_none());
        assert_eq!(42, stmt.query_row([], |r| r.get::<_, i32>(0))?);
        Ok(())
    }

    #[test]
    fn test_set_capacity() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let cache = &db.cache;

        let sql = "PRAGMA database_list";
        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());

        db.set_prepared_statement_cache_capacity(0);
        assert_eq!(0, cache.len());

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(0, cache.len());

        db.set_prepared_statement_cache_capacity(8);
        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());
        Ok(())
    }

    #[test]
    fn test_discard() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let cache = &db.cache;

        let sql = "PRAGMA database_list";
        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
            stmt.discard();
        }
        assert_eq!(0, cache.len());
        Ok(())
    }

    #[test]
    fn test_ddl() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            r#"
            CREATE TABLE foo (x INT);
            INSERT INTO foo VALUES (1);
        "#,
        )?;

        let sql = "SELECT * FROM foo";

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(Ok(Some(1i32)), stmt.query([])?.map(|r| r.get(0)).next());
        }

        db.execute_batch(
            r#"
            ALTER TABLE foo ADD COLUMN y INT;
            UPDATE foo SET y = 2;
        "#,
        )?;

        {
            // Rebinding statement after catalog change resulted in change of types
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(
                Ok(Some((1i32, 2i32))),
                stmt.query([])?.map(|r| <(i32, i32)>::try_from(r)).next()
            );
        }
        Ok(())
    }

    #[test]
    fn test_ddl_with_trailing_geometry_uses_executed_metadata() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            r#"
            CREATE TABLE foo (x INT);
            INSERT INTO foo VALUES (1);
        "#,
        )?;

        let sql = "SELECT * FROM foo";

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(Ok(Some(1i32)), stmt.query([])?.map(|r| r.get(0)).next());
        }

        db.execute_batch(
            r#"
            ALTER TABLE foo ADD COLUMN geom GEOMETRY;
            UPDATE foo SET geom = 'POINT EMPTY'::GEOMETRY;
        "#,
        )?;

        {
            let mut stmt = db.prepare_cached(sql)?;
            let got = stmt.query([])?.map(|r| r.get_ref(1).map(|v| v.to_owned())).next()?;
            let point_empty_wkb = vec![
                0x01, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xF8, 0x7F, 0, 0, 0, 0, 0, 0, 0xF8, 0x7F,
            ];
            match got {
                Some(Value::Geometry(wkb)) => assert_eq!(wkb, point_empty_wkb),
                other => panic!("expected trailing geometry column, got {other:?}"),
            }
        }
        Ok(())
    }

    #[test]
    fn test_ddl_with_trailing_ambiguous_decimal_uses_executed_metadata() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            r#"
            CREATE TABLE foo (x INT);
            INSERT INTO foo VALUES (1);
        "#,
        )?;

        let sql = "SELECT * FROM foo";

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(Ok(Some(1i32)), stmt.query([])?.map(|r| r.get(0)).next());
        }

        db.execute_batch(
            r#"
            ALTER TABLE foo ADD COLUMN y UHUGEINT;
            UPDATE foo SET y = 340282366920938463463374607431768211455::UHUGEINT;
        "#,
        )?;

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(
                Ok(Some((Value::Int(1), Value::UHugeInt(u128::MAX)))),
                stmt.query([])?
                    .map(|r| Ok((r.get_ref(0)?.to_owned(), r.get_ref(1)?.to_owned())))
                    .next()
            );
        }
        Ok(())
    }

    #[test]
    fn test_ddl_with_same_index_ambiguous_logical_type_uses_executed_metadata() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            r#"
            CREATE TABLE foo (x HUGEINT);
            INSERT INTO foo VALUES (0);
        "#,
        )?;

        let sql = "SELECT * FROM foo";

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(
                Ok(Some(Value::HugeInt(0))),
                stmt.query([])?.map(|r| r.get_ref(0).map(|v| v.to_owned())).next()
            );
        }

        db.execute_batch(
            r#"
            DROP TABLE foo;
            CREATE TABLE foo (x UHUGEINT);
            INSERT INTO foo VALUES (340282366920938463463374607431768211455::UHUGEINT);
        "#,
        )?;

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(
                Ok(Some(Value::UHugeInt(u128::MAX))),
                stmt.query([])?.map(|r| r.get_ref(0).map(|v| v.to_owned())).next()
            );
        }
        Ok(())
    }

    #[test]
    fn test_ddl_with_same_index_ambiguous_logical_type_updates_column_logical_type() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch(
            r#"
            CREATE TABLE foo (x HUGEINT);
            INSERT INTO foo VALUES (0);
        "#,
        )?;

        let sql = "SELECT * FROM foo";

        {
            let mut stmt = db.prepare_cached(sql)?;
            let value = {
                let mut rows = stmt.query([])?;
                rows.next()?.unwrap().get_ref(0)?.to_owned()
            };
            assert_eq!(Value::HugeInt(0), value);
            assert_eq!(LogicalTypeId::Hugeint, stmt.column_logical_type(0).id());
        }

        db.execute_batch(
            r#"
            DROP TABLE foo;
            CREATE TABLE foo (x UHUGEINT);
            INSERT INTO foo VALUES (340282366920938463463374607431768211455::UHUGEINT);
        "#,
        )?;

        {
            let mut stmt = db.prepare_cached(sql)?;
            let value = {
                let mut rows = stmt.query([])?;
                rows.next()?.unwrap().get_ref(0)?.to_owned()
            };
            assert_eq!(Value::UHugeInt(u128::MAX), value);
            assert_eq!(LogicalTypeId::UHugeint, stmt.column_logical_type(0).id());
        }
        Ok(())
    }

    #[test]
    fn test_ddl_with_stale_variant_uses_executed_streaming_metadata() -> Result<()> {
        let db = Connection::open_in_memory()?;
        db.execute_batch("CREATE TABLE foo (x VARIANT);")?;

        let sql = "SELECT * FROM foo";

        {
            let stmt = db.prepare_cached(sql)?;
            assert_eq!(LogicalTypeId::Variant, stmt.column_logical_type(0).id());
        }

        db.execute_batch(
            r#"
            DROP TABLE foo;
            CREATE TABLE foo (x INTEGER);
            INSERT INTO foo VALUES (42);
        "#,
        )?;

        {
            let mut stmt = db.prepare_cached(sql)?;
            let batches = stmt.stream_arrow([])?.collect::<Result<Vec<_>>>()?;
            assert_eq!(1, batches.len());

            let values = batches[0].column(0).as_any().downcast_ref::<Int32Array>().unwrap();
            assert_eq!(42, values.value(0));
            assert_eq!(LogicalTypeId::Integer, stmt.column_logical_type(0).id());
        }
        Ok(())
    }

    #[test]
    fn test_prepare_cached_multichunk_reexecution_resets_result_chunks() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let sql = "SELECT i FROM range(3000) AS t(i) ORDER BY i";

        for _ in 0..2 {
            let mut stmt = db.prepare_cached(sql)?;
            let values = stmt
                .query_map([], |row| row.get::<_, i64>(0))?
                .collect::<Result<Vec<_>>>()?;

            assert_eq!(values.len(), 3000);
            assert_eq!(values[0], 0);
            assert_eq!(values[2048], 2048);
            assert_eq!(values[2999], 2999);
        }

        Ok(())
    }

    #[test]
    fn test_connection_close() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        conn.prepare_cached("SELECT * FROM sqlite_master;")?;

        conn.close().expect("connection not closed");
        Ok(())
    }

    #[test]
    fn test_cache_key() -> Result<()> {
        let db = Connection::open_in_memory()?;
        let cache = &db.cache;
        assert_eq!(0, cache.len());

        let sql = "PRAGMA database_list; ";
        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());

        {
            let mut stmt = db.prepare_cached(sql)?;
            assert_eq!(0, cache.len());
            assert_eq!("memory", stmt.query_row([], |r| r.get::<_, String>(1))?);
        }
        assert_eq!(1, cache.len());
        Ok(())
    }

    #[test]
    fn test_cannot_prepare_empty_stmt() -> Result<()> {
        let conn = Connection::open_in_memory()?;
        let result = conn.prepare_cached("");
        assert!(result.is_err());
        Ok(())
    }
}
