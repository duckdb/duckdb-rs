use duckdb::{Connection, Result, StatementType, ffi};

#[test]
fn classifies_prepared_statements_before_execution() -> Result<()> {
    let conn = Connection::open_in_memory()?;
    conn.execute_batch("CREATE TABLE t (i INTEGER)")?;

    for (sql, expected) in [
        ("SELECT ?", StatementType::Select),
        ("INSERT INTO t VALUES (?)", StatementType::Insert),
        ("UPDATE t SET i = 2", StatementType::Update),
        ("DELETE FROM t", StatementType::Delete),
        ("CREATE TABLE u (j INTEGER)", StatementType::Create),
        ("PRAGMA disable_profiling", StatementType::Pragma),
        ("PRAGMA disable_optimizer", StatementType::Set),
        ("PRAGMA version", StatementType::Select),
        ("SHOW TABLES", StatementType::Select),
        ("INSERT INTO t VALUES (1) RETURNING i", StatementType::Insert),
        ("CONNECT", StatementType::Unknown),
    ] {
        assert_eq!(conn.prepare(sql)?.statement_type(), expected, "{sql}");
    }
    Ok(())
}

#[test]
fn maps_v1_statement_type_codes() {
    use StatementType::*;

    // In duckdb_statement_type order, starting at DUCKDB_STATEMENT_TYPE_INVALID (0).
    let expected = [
        Unknown,
        Select,
        Insert,
        Update,
        Explain,
        Delete,
        Prepare,
        Create,
        Execute,
        Alter,
        Transaction,
        Copy,
        Analyze,
        VariableSet,
        CreateFunc,
        Drop,
        Export,
        Pragma,
        Vacuum,
        Call,
        Set,
        Load,
        Relation,
        Extension,
        LogicalPlan,
        Attach,
        Detach,
        Multi,
        CopyDatabase,
        UpdateExtensions,
        MergeInto,
    ];
    for (code, kind) in expected.into_iter().enumerate() {
        assert_eq!(StatementType::from(code as ffi::duckdb_statement_type), kind);
    }
    assert_eq!(StatementType::from(ffi::duckdb_statement_type::MAX), Unknown);
}
