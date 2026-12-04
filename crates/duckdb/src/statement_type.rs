use crate::ffi;

/// DuckDB's classification of a prepared SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StatementType {
    /// A type DuckDB's C API does not report, such as `CONNECT` or `DISCONNECT`.
    Unknown,
    /// A query, including `SELECT` and `SHOW`.
    Select,
    /// An `INSERT` statement, including `INSERT ... RETURNING`.
    Insert,
    /// An `UPDATE` statement.
    Update,
    /// An `EXPLAIN` statement.
    Explain,
    /// A `DELETE` statement.
    Delete,
    /// A `PREPARE` statement.
    Prepare,
    /// A `CREATE` statement.
    Create,
    /// An `EXECUTE` statement.
    Execute,
    /// An `ALTER` statement.
    Alter,
    /// A transaction control statement such as `BEGIN` or `COMMIT`.
    Transaction,
    /// A `COPY` statement.
    Copy,
    /// An `ANALYZE` statement.
    Analyze,
    /// A variable assignment.
    VariableSet,
    /// A function creation statement.
    CreateFunc,
    /// A `DROP` statement.
    Drop,
    /// An `EXPORT` statement.
    Export,
    /// A `PRAGMA` that retains its type after preparation.
    Pragma,
    /// A `VACUUM` statement.
    Vacuum,
    /// A `CALL` statement.
    Call,
    /// A `SET` statement.
    Set,
    /// A `LOAD` statement.
    Load,
    /// A relation statement.
    Relation,
    /// An extension-defined statement.
    Extension,
    /// A logical plan statement.
    LogicalPlan,
    /// An `ATTACH` statement.
    Attach,
    /// A `DETACH` statement.
    Detach,
    /// A statement containing multiple statements.
    Multi,
    /// A database copy statement.
    CopyDatabase,
    /// An `UPDATE EXTENSIONS` statement.
    UpdateExtensions,
    /// A `MERGE INTO` statement.
    MergeInto,
}

impl From<ffi::duckdb_statement_type> for StatementType {
    fn from(value: ffi::duckdb_statement_type) -> Self {
        match value {
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SELECT => Self::Select,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_INSERT => Self::Insert,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_UPDATE => Self::Update,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPLAIN => Self::Explain,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DELETE => Self::Delete,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PREPARE => Self::Prepare,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CREATE => Self::Create,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXECUTE => Self::Execute,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ALTER => Self::Alter,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_TRANSACTION => Self::Transaction,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_COPY => Self::Copy,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ANALYZE => Self::Analyze,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_VARIABLE_SET => Self::VariableSet,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CREATE_FUNC => Self::CreateFunc,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DROP => Self::Drop,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXPORT => Self::Export,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_PRAGMA => Self::Pragma,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_VACUUM => Self::Vacuum,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_CALL => Self::Call,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_SET => Self::Set,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOAD => Self::Load,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_RELATION => Self::Relation,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_EXTENSION => Self::Extension,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_LOGICAL_PLAN => Self::LogicalPlan,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_ATTACH => Self::Attach,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_DETACH => Self::Detach,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_MULTI => Self::Multi,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_COPY_DATABASE => Self::CopyDatabase,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_UPDATE_EXTENSIONS => Self::UpdateExtensions,
            ffi::duckdb_statement_type_DUCKDB_STATEMENT_TYPE_MERGE_INTO => Self::MergeInto,
            _ => Self::Unknown,
        }
    }
}
