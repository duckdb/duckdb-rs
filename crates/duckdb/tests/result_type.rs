use duckdb::{Connection, Error, Result, ResultType, StatementType, ffi};

#[test]
fn distinguishes_updates_with_identical_rows() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch("CREATE TABLE t (i BIGINT); INSERT INTO t VALUES (42)")?;

    // Both results contain one BIGINT named Count with value 0. Only the
    // second is a result set rather than the number of rows changed.
    for (sql, expected) in [
        ("UPDATE t SET i = 0 WHERE false", ResultType::ChangedRows),
        ("UPDATE t SET i = 0 RETURNING i AS Count", ResultType::QueryResult),
    ] {
        let mut stmt = conn.prepare(sql)?;
        assert_eq!(stmt.statement_type(), StatementType::Update);
        assert_eq!(stmt.result_type(), None);

        let mut rows = stmt.query([])?;
        assert_eq!(rows.as_ref().unwrap().result_type(), Some(expected));
        assert_eq!(rows.next()?.unwrap().get::<_, i64>("Count")?, 0);
        assert!(rows.next()?.is_none());
        assert_eq!(stmt.result_type(), Some(expected));
    }
    Ok(())
}

#[test]
fn distinguishes_empty_results_from_no_output() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    let mut ddl = conn.prepare("CREATE TABLE t (i INTEGER)")?;
    ddl.execute([])?;
    assert_eq!(ddl.result_type(), Some(ResultType::Nothing));

    let mut update = conn.prepare("UPDATE t SET i = 1 RETURNING i")?;
    assert!(update.query([])?.next()?.is_none());
    assert_eq!(update.result_type(), Some(ResultType::QueryResult));

    let mut select = conn.prepare("SELECT i FROM t")?;
    assert!(select.stream_arrow([])?.next().is_none());
    assert_eq!(select.result_type(), Some(ResultType::QueryResult));
    Ok(())
}

#[test]
fn result_type_follows_execution_and_cache_reset() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    let sql = "SELECT CAST(? AS INTEGER)";
    {
        let mut stmt = conn.prepare_cached(sql)?;
        let _rows = stmt.query(["1"])?;
        assert_eq!(stmt.result_type(), Some(ResultType::QueryResult));
        // Binding fails before execution starts; the CAST fails during execution.
        assert!(matches!(stmt.query([]), Err(Error::InvalidParameterCount(0, 1))));
        assert_eq!(stmt.result_type(), Some(ResultType::QueryResult));
        assert!(stmt.query(["not an integer"]).is_err());
        assert_eq!(stmt.result_type(), None);
        let _rows = stmt.query(["2"])?;
        assert_eq!(stmt.result_type(), Some(ResultType::QueryResult));
    }
    assert_eq!(conn.prepare_cached(sql)?.result_type(), None);
    Ok(())
}

#[test]
fn maps_unknown_result_type_codes() {
    assert_eq!(
        ResultType::from(ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_INVALID),
        ResultType::Unknown
    );
    assert_eq!(ResultType::from(ffi::duckdb_result_type::MAX), ResultType::Unknown);
}
