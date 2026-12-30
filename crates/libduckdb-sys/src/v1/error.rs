use super::{duckdb_error_type, duckdb_state};
use std::{error, fmt};

/// Error Codes
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorCode {
    /// Internal logic error in SQLite
    InternalMalfunction,
    /// Access permission denied
    PermissionDenied,
    /// Callback routine requested an abort
    OperationAborted,
    /// The database file is locked
    DatabaseBusy,
    /// A table in the database is locked
    DatabaseLocked,
    /// A malloc() failed
    OutOfMemory,
    /// Attempt to write a readonly database
    ReadOnly,
    /// Operation terminated by sqlite3_interrupt()
    OperationInterrupted,
    /// Some kind of disk I/O error occurred
    SystemIoFailure,
    /// The database disk image is malformed
    DatabaseCorrupt,
    /// Unknown opcode in sqlite3_file_control()
    NotFound,
    /// Insertion failed because database is full
    DiskFull,
    /// Unable to open the database file
    CannotOpen,
    /// Database lock protocol error
    FileLockingProtocolFailed,
    /// The database schema changed
    SchemaChanged,
    /// String or BLOB exceeds size limit
    TooBig,
    /// Abort due to constraint violation
    ConstraintViolation,
    /// Data type mismatch
    TypeMismatch,
    /// Library used incorrectly
    ApiMisuse,
    /// Uses OS features not supported on host
    NoLargeFileSupport,
    /// Authorization denied
    AuthorizationForStatementDenied,
    /// 2nd parameter to sqlite3_bind out of range
    ParameterOutOfRange,
    /// File opened that is not a database file
    NotADatabase,
    /// SQL error or missing database
    Unknown,
    /// HTTP request failed
    Http,
    /// Extension is used but not loaded
    MissingExtension,
    /// Extension failed to autoload
    Autoload,
    /// Sequence limit reached or no value yet
    Sequence,
    /// Invalid configuration
    InvalidConfiguration,
    /// A resource is already in use
    ResourceInUse,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Error {
    pub code: ErrorCode,
    pub extended_code: duckdb_state,
}

impl Error {
    pub fn new(result_code: duckdb_state) -> Self {
        Self {
            code: ErrorCode::Unknown,
            extended_code: result_code,
        }
    }
    /// Build the full `Error` using the typed code and the raw result code, which is stored in `extended_code`.
    pub fn from_error_type(error_type: duckdb_error_type, result_code: duckdb_state) -> Self {
        Self {
            code: ErrorCode::from_duckdb_error_type(error_type),
            extended_code: result_code,
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Error code {}: {}",
            self.extended_code,
            code_to_str(self.extended_code)
        )
    }
}

impl error::Error for Error {
    fn description(&self) -> &str {
        code_to_str(self.extended_code)
    }
}

pub fn code_to_str(_: duckdb_state) -> &'static str {
    "Unknown error code"
}

impl ErrorCode {
    /// Map `duckdb_error_type` values to Rust variants
    /// Falls back to `Unknown`
    pub fn from_duckdb_error_type(error_type: duckdb_error_type) -> Self {
        match error_type {
            super::duckdb_error_type_DUCKDB_ERROR_HTTP => Self::Http,
            super::duckdb_error_type_DUCKDB_ERROR_AUTOLOAD => Self::Autoload,
            super::duckdb_error_type_DUCKDB_ERROR_SEQUENCE => Self::Sequence,
            super::duckdb_error_type_DUCKDB_INVALID_CONFIGURATION => Self::InvalidConfiguration,
            super::duckdb_error_type_DUCKDB_ERROR_RESOURCE_IN_USE => Self::ResourceInUse,
            super::duckdb_error_type_DUCKDB_ERROR_MISSING_EXTENSION => Self::MissingExtension,

            super::duckdb_error_type_DUCKDB_ERROR_INTERNAL => Self::InternalMalfunction,
            super::duckdb_error_type_DUCKDB_ERROR_PERMISSION => Self::PermissionDenied,
            super::duckdb_error_type_DUCKDB_ERROR_OUT_OF_MEMORY => Self::OutOfMemory,
            super::duckdb_error_type_DUCKDB_ERROR_INTERRUPT => Self::OperationInterrupted,
            super::duckdb_error_type_DUCKDB_ERROR_IO => Self::SystemIoFailure,
            super::duckdb_error_type_DUCKDB_ERROR_DATA_CORRUPTION => Self::DatabaseCorrupt,
            super::duckdb_error_type_DUCKDB_ERROR_CATALOG => Self::NotFound,
            super::duckdb_error_type_DUCKDB_ERROR_CONSTRAINT => Self::ConstraintViolation,
            super::duckdb_error_type_DUCKDB_ERROR_OUT_OF_RANGE => Self::ParameterOutOfRange,
            super::duckdb_error_type_DUCKDB_ERROR_MISMATCH_TYPE
            | super::duckdb_error_type_DUCKDB_ERROR_INVALID_TYPE
            | super::duckdb_error_type_DUCKDB_ERROR_CONVERSION
            | super::duckdb_error_type_DUCKDB_ERROR_UNKNOWN_TYPE => Self::TypeMismatch,
            _ => Self::Unknown,
        }
    }
}
