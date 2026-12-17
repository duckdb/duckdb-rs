use crate::ffi;

/// The kind of output produced by an executed statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResultType {
    /// DuckDB reported an unrecognized result type, or fetching the result failed.
    Unknown,
    /// The number of rows changed, as for an `INSERT` without `RETURNING`.
    ChangedRows,
    /// No output, as for `CREATE TABLE`.
    Nothing,
    /// A result set, possibly empty, as for `SELECT` or `INSERT ... RETURNING`.
    QueryResult,
}

impl From<ffi::duckdb_result_type> for ResultType {
    fn from(value: ffi::duckdb_result_type) -> Self {
        match value {
            ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_CHANGED_ROWS => Self::ChangedRows,
            ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_NOTHING => Self::Nothing,
            ffi::duckdb_result_type_DUCKDB_RESULT_TYPE_QUERY_RESULT => Self::QueryResult,
            _ => Self::Unknown,
        }
    }
}
