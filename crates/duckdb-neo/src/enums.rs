//! Enumerations mirrored from the C API, including token classes and function properties.

use crate::{builder_helpers::ffi_enum_redeclaration, ffi};

ffi_enum_redeclaration! {
    /// DuckDB's logical type identifier, independent of type parameters and aliases.
    pub enum LogicalTypeID: u32 <- ffi::DUCKDB_V2_LOGICAL_TYPE_ID {
        /// Invalid or unset type.
        Invalid = DUCKDB_V2_LOGICAL_TYPE_ID_INVALID,
        /// The type of a NULL constant.
        SqlNull = DUCKDB_V2_LOGICAL_TYPE_ID_SQLNULL,
        /// An unresolved parameter's type.
        Unknown = DUCKDB_V2_LOGICAL_TYPE_ID_UNKNOWN,
        /// A function-signature wildcard accepting any type.
        Any = DUCKDB_V2_LOGICAL_TYPE_ID_ANY,
        /// A logical type carried as a value.
        Type = DUCKDB_V2_LOGICAL_TYPE_ID_TYPE,
        Boolean = DUCKDB_V2_LOGICAL_TYPE_ID_BOOLEAN,
        TinyInt = DUCKDB_V2_LOGICAL_TYPE_ID_TINYINT,
        SmallInt = DUCKDB_V2_LOGICAL_TYPE_ID_SMALLINT,
        Integer = DUCKDB_V2_LOGICAL_TYPE_ID_INTEGER,
        BigInt = DUCKDB_V2_LOGICAL_TYPE_ID_BIGINT,
        Date = DUCKDB_V2_LOGICAL_TYPE_ID_DATE,
        Time = DUCKDB_V2_LOGICAL_TYPE_ID_TIME,
        TimestampSec = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP_SEC,
        TimestampMs = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP_MS,
        Timestamp = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP,
        TimestampNs = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP_NS,
        Decimal = DUCKDB_V2_LOGICAL_TYPE_ID_DECIMAL,
        Float = DUCKDB_V2_LOGICAL_TYPE_ID_FLOAT,
        Double = DUCKDB_V2_LOGICAL_TYPE_ID_DOUBLE,
        Varchar = DUCKDB_V2_LOGICAL_TYPE_ID_VARCHAR,
        Blob = DUCKDB_V2_LOGICAL_TYPE_ID_BLOB,
        Interval = DUCKDB_V2_LOGICAL_TYPE_ID_INTERVAL,
        UTinyInt = DUCKDB_V2_LOGICAL_TYPE_ID_UTINYINT,
        USmallInt = DUCKDB_V2_LOGICAL_TYPE_ID_USMALLINT,
        UInteger = DUCKDB_V2_LOGICAL_TYPE_ID_UINTEGER,
        UBigInt = DUCKDB_V2_LOGICAL_TYPE_ID_UBIGINT,
        TimestampTz = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP_TZ,
        TimestampTzNs = DUCKDB_V2_LOGICAL_TYPE_ID_TIMESTAMP_TZ_NS,
        TimeTz = DUCKDB_V2_LOGICAL_TYPE_ID_TIME_TZ,
        TimeNs = DUCKDB_V2_LOGICAL_TYPE_ID_TIME_NS,
        Bit = DUCKDB_V2_LOGICAL_TYPE_ID_BIT,
        BigNum = DUCKDB_V2_LOGICAL_TYPE_ID_BIGNUM,
        UHugeInt = DUCKDB_V2_LOGICAL_TYPE_ID_UHUGEINT,
        HugeInt = DUCKDB_V2_LOGICAL_TYPE_ID_HUGEINT,
        Uuid = DUCKDB_V2_LOGICAL_TYPE_ID_UUID,
        Geometry = DUCKDB_V2_LOGICAL_TYPE_ID_GEOMETRY,
        Geography = DUCKDB_V2_LOGICAL_TYPE_ID_GEOGRAPHY,
        Struct = DUCKDB_V2_LOGICAL_TYPE_ID_STRUCT,
        List = DUCKDB_V2_LOGICAL_TYPE_ID_LIST,
        Map = DUCKDB_V2_LOGICAL_TYPE_ID_MAP,
        Enum = DUCKDB_V2_LOGICAL_TYPE_ID_ENUM,
        Union = DUCKDB_V2_LOGICAL_TYPE_ID_UNION,
        Array = DUCKDB_V2_LOGICAL_TYPE_ID_ARRAY,
        Variant = DUCKDB_V2_LOGICAL_TYPE_ID_VARIANT,
        /// An unnamed struct with positional fields.
        Tuple = DUCKDB_V2_LOGICAL_TYPE_ID_TUPLE,
    }
}

ffi_enum_redeclaration! {
    /// Flags controlling how a file is opened by DuckDB's file system API.
    pub enum FileFlag <- ffi::DUCKDB_V2_FILE_FLAG {
        /// Invalid zero value; passing it is an error.
        Invalid = DUCKDB_V2_FILE_FLAG_INVALID,
        /// Open the file with read capabilities.
        Read = DUCKDB_V2_FILE_FLAG_READ,
        /// Open the file with write capabilities.
        Write = DUCKDB_V2_FILE_FLAG_WRITE,
        /// Create the file if it does not exist; otherwise open it as it is.
        Create = DUCKDB_V2_FILE_FLAG_CREATE,
        /// Create the file if it does not exist; otherwise truncate it to empty.
        CreateNew = DUCKDB_V2_FILE_FLAG_CREATE_NEW,
        /// Open the file in append mode.
        Append = DUCKDB_V2_FILE_FLAG_APPEND,
        /// Fail if the file already exists; meaningful only with `Create`.
        ExclusiveCreate = DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE,
        /// Indicate concurrent reads or writes at explicit offsets.
        ParallelAccess = DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS,
        /// Read through DuckDB's external file cache; meaningful only for reading.
        ExternalFileCache = DUCKDB_V2_FILE_FLAG_EXTERNAL_FILE_CACHE,
        /// Hold a shared lock while the file is open.
        SharedLock = DUCKDB_V2_FILE_FLAG_SHARED_LOCK,
        /// Hold an exclusive lock while the file is open.
        ExclusiveLock = DUCKDB_V2_FILE_FLAG_EXCLUSIVE_LOCK,
        /// Create readable and writable only by the owner; fail if it already exists.
        Private = DUCKDB_V2_FILE_FLAG_PRIVATE,
        /// Disable logging of this file's operations to the file system log.
        DisableLogging = DUCKDB_V2_FILE_FLAG_DISABLE_LOGGING,
    }
}

ffi_enum_redeclaration! {
    /// Properties describing the capabilities and location of a file.
    pub enum FileProperty <- ffi::DUCKDB_V2_FILE_PROPERTY {
        /// Invalid zero value; setting it is an error.
        Invalid = DUCKDB_V2_FILE_PROPERTY_INVALID,
        /// Whether the file supports reads and writes at arbitrary offsets; defaults to true.
        /// Set to false for forward-only reads or writes restricted to the end of the file.
        IsSeekable = DUCKDB_V2_FILE_PROPERTY_IS_SEEKABLE,
        /// Whether the file is a plain local-disk file where random reads are cheap; defaults to false.
        IsOnDisk = DUCKDB_V2_FILE_PROPERTY_IS_ON_DISK,
        /// Sentinel marking the maximum enum value.
        MaxEnum = DUCKDB_V2_FILE_PROPERTY_MAX_ENUM,
    }
}

ffi_enum_redeclaration! {
    /// The kind of path reported by DuckDB's file system API.
    pub enum FileType <- ffi::DUCKDB_V2_FILE_TYPE {
        /// Invalid zero value; setting it is an error.
        Invalid = DUCKDB_V2_FILE_TYPE_INVALID,
        /// A regular file, which can be opened.
        Regular = DUCKDB_V2_FILE_TYPE_REGULAR,
        /// A directory, which can be listed.
        Directory = DUCKDB_V2_FILE_TYPE_DIRECTORY,
        /// A forward-only stream, which can be opened but neither seeked nor listed.
        Pipe = DUCKDB_V2_FILE_TYPE_PIPE,
        /// Another existing path, such as a socket or device, which is unusable by the engine.
        Other = DUCKDB_V2_FILE_TYPE_OTHER,
    }
}

ffi_enum_redeclaration! {
    /// The lexical class of a token, as reported by [`SqlTokenIterator`](crate::tokens::SqlTokenIterator).
    pub enum TokenType <- ffi::DUCKDB_V2_TOKEN_TYPE {
        /// FFI failure sentinel; [`SqlTokenIterator`](crate::tokens::SqlTokenIterator) returns an error instead.
        Invalid = DUCKDB_V2_TOKEN_TYPE_INVALID,
        /// A keyword of the connection's grammar.
        Keyword = DUCKDB_V2_TOKEN_TYPE_KEYWORD,
        /// A bare or double-quoted identifier, quotes included.
        Identifier = DUCKDB_V2_TOKEN_TYPE_IDENTIFIER,
        /// A quoted or dollar-quoted string, delimiters included.
        StringLiteral = DUCKDB_V2_TOKEN_TYPE_STRING_LITERAL,
        /// A numeric literal.
        NumberLiteral = DUCKDB_V2_TOKEN_TYPE_NUMBER_LITERAL,
        /// An operator or punctuation run other than the statement terminator.
        Operator = DUCKDB_V2_TOKEN_TYPE_OPERATOR,
        /// A line or block comment, delimiters included.
        Comment = DUCKDB_V2_TOKEN_TYPE_COMMENT,
        /// A statement-terminating semicolon.
        Terminator = DUCKDB_V2_TOKEN_TYPE_TERMINATOR,
        /// FFI exhaustion sentinel; [`SqlTokenIterator`](crate::tokens::SqlTokenIterator) returns `None` instead.
        EndOfInput = DUCKDB_V2_TOKEN_TYPE_END_OF_INPUT,
    }
}

ffi_enum_redeclaration! {
    /// How consistently a function maps the same inputs to the same result.
    pub enum FunctionPropertyStability <- ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE {
        /// The same inputs always produce the same result.
        Consistent = DUCKDB_V2_FUNCTION_PROPERTY_STABILITY_CONSISTENT,
        /// The result may differ for each row, as with `random()`.
        Volatile = DUCKDB_V2_FUNCTION_PROPERTY_STABILITY_VOLATILE,
        /// The result is stable within one query but may change between queries.
        ConsistentWithinQuery = DUCKDB_V2_FUNCTION_PROPERTY_STABILITY_CONSISTENT_WITHIN_QUERY,
    }
}

ffi_enum_redeclaration! {
    /// How a function handles collations on its arguments.
    pub enum FunctionPropertyCollation <- ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE {
        /// Combine input collations and propagate them to the result.
        Propagate = DUCKDB_V2_FUNCTION_PROPERTY_COLLATION_HANDLING_PROPAGATE,
        /// Apply combinable collations to inputs before invoking the function.
        PushCombinable = DUCKDB_V2_FUNCTION_PROPERTY_COLLATION_HANDLING_PUSH_COMBINABLE,
        /// Ignore argument collations.
        Ignore = DUCKDB_V2_FUNCTION_PROPERTY_COLLATION_HANDLING_IGNORE,
    }
}

ffi_enum_redeclaration! {
    /// How a scalar function's result changes with one argument while the others stay the same.
    ///
    /// The optimizer relies on it, e.g. to skip row groups by the argument's statistics: declaring a
    /// monotonicity the function does not have produces wrong query results. NULLs are outside the claim.
    pub enum FunctionMonotonicity <- ffi::DUCKDB_V2_FUNCTION_MONOTONICITY {
        /// Nothing is known about how the result changes with the argument (default).
        Unknown = DUCKDB_V2_FUNCTION_MONOTONICITY_UNKNOWN,
        /// The result does not change with the argument.
        Constant = DUCKDB_V2_FUNCTION_MONOTONICITY_CONSTANT,
        /// A greater argument never gives a smaller result.
        NonDecreasing = DUCKDB_V2_FUNCTION_MONOTONICITY_NON_DECREASING,
        /// A greater argument always gives a greater result.
        StrictlyIncreasing = DUCKDB_V2_FUNCTION_MONOTONICITY_STRICTLY_INCREASING,
        /// A greater argument never gives a greater result.
        NonIncreasing = DUCKDB_V2_FUNCTION_MONOTONICITY_NON_INCREASING,
        /// A greater argument always gives a smaller result.
        StrictlyDecreasing = DUCKDB_V2_FUNCTION_MONOTONICITY_STRICTLY_DECREASING,
    }
}

/// An optimizer property to apply when registering a function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FunctionProperty {
    /// Set result stability across rows and queries; defaults to [`FunctionPropertyStability::Consistent`].
    Stability(FunctionPropertyStability),
    /// Whether null arguments reach the function; defaults to `false` (NULL in, NULL out).
    HasSpecialNullHandling(bool),
    /// Whether the function may raise runtime errors; defaults to `true`.
    /// Setting `false` promises callbacks never return `Err` or panic; doing so becomes an internal error.
    IsFallible(bool),
    /// Set argument collation handling; defaults to [`FunctionPropertyCollation::Propagate`].
    CollationHandling(FunctionPropertyCollation),
}

/// An optimizer property to apply when registering an aggregate function.
///
/// Wraps the shared [`FunctionProperty`] values and adds the aggregate-only ones,
/// which DuckDB rejects on other function types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AggregateFunctionProperty {
    /// A property shared by every function type.
    Shared(FunctionProperty),
    /// Whether an aggregate's result depends on input order; defaults to `true`.
    AggregateOrderDependent(bool),
    /// Whether `DISTINCT` can affect an aggregate's result; defaults to `true`.
    AggregateDistinctDependent(bool),
}

impl From<FunctionProperty> for AggregateFunctionProperty {
    fn from(property: FunctionProperty) -> Self {
        AggregateFunctionProperty::Shared(property)
    }
}

impl From<AggregateFunctionProperty>
    for (
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY,
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE,
    )
{
    fn from(property: AggregateFunctionProperty) -> Self {
        match property {
            AggregateFunctionProperty::Shared(property) => property.into(),
            AggregateFunctionProperty::AggregateOrderDependent(is_order_dependent) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_AGG_ORDER_DEPENDENT,
                if is_order_dependent {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_AGG_ORDER_DEPENDENT_YES
                } else {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_AGG_ORDER_DEPENDENT_NO
                },
            ),
            AggregateFunctionProperty::AggregateDistinctDependent(is_distinct_dependent) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_AGG_DISTINCT_DEPENDENT,
                if is_distinct_dependent {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_AGG_DISTINCT_DEPENDENT_YES
                } else {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_AGG_DISTINCT_DEPENDENT_NO
                },
            ),
        }
    }
}

impl From<FunctionProperty>
    for (
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY,
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE,
    )
{
    fn from(property: FunctionProperty) -> Self {
        match property {
            FunctionProperty::Stability(stability) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_STABILITY,
                stability.into(),
            ),
            FunctionProperty::HasSpecialNullHandling(has_special_null_handling) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_NULL_HANDLING,
                if has_special_null_handling {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_NULL_HANDLING_SPECIAL
                } else {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_NULL_HANDLING_DEFAULT
                },
            ),
            FunctionProperty::IsFallible(is_fallible) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_FALLIBILITY,
                if is_fallible {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_FALLIBILITY_FALLIBLE
                } else {
                    ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_FALLIBILITY_INFALLIBLE
                },
            ),
            FunctionProperty::CollationHandling(collation_handling) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_COLLATION_HANDLING,
                collation_handling.into(),
            ),
        }
    }
}

ffi_enum_redeclaration! {
    /// How a query names the rows of a table function.
    pub enum TableFunctionReturnType <- ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE {
        /// The call is a table, which an alias names.
        Table = DUCKDB_V2_FUNCTION_PROPERTY_TABLE_RETURN_TYPE_TABLE,
        /// The call is a set of values, as PostgreSQL's `generate_series`: an alias of a call with a single
        /// column names that column.
        Set = DUCKDB_V2_FUNCTION_PROPERTY_TABLE_RETURN_TYPE_SET,
    }
}

/// An optimizer property to apply when registering a table function.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TableFunctionProperty {
    /// Set scan stability; defaults to [`FunctionPropertyStability::Volatile`].
    /// [`FunctionPropertyStability::ConsistentWithinQuery`] lets the optimizer share identical scans.
    Stability(FunctionPropertyStability),
    /// Set how a query names the function's rows; defaults to [`TableFunctionReturnType::Table`].
    ReturnType(TableFunctionReturnType),
}

impl From<TableFunctionProperty>
    for (
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY,
        ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE,
    )
{
    fn from(property: TableFunctionProperty) -> Self {
        match property {
            TableFunctionProperty::Stability(stability) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_STABILITY,
                stability.into(),
            ),
            TableFunctionProperty::ReturnType(return_type) => (
                ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY::DUCKDB_V2_FUNCTION_PROPERTY_TABLE_RETURN_TYPE,
                return_type.into(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_logical_type_id_round_trip() -> crate::Result<()> {
        use LogicalTypeID::*;

        for id in [
            Invalid,
            SqlNull,
            Unknown,
            Any,
            Type,
            Boolean,
            TinyInt,
            SmallInt,
            Integer,
            BigInt,
            Date,
            Time,
            TimestampSec,
            TimestampMs,
            Timestamp,
            TimestampNs,
            Decimal,
            Float,
            Double,
            Varchar,
            Blob,
            Interval,
            UTinyInt,
            USmallInt,
            UInteger,
            UBigInt,
            TimestampTz,
            TimestampTzNs,
            TimeTz,
            TimeNs,
            Bit,
            BigNum,
            UHugeInt,
            HugeInt,
            Uuid,
            Geometry,
            Geography,
            Struct,
            List,
            Map,
            Enum,
            Union,
            Array,
            Variant,
            Tuple,
        ] {
            let raw = ffi::DUCKDB_V2_LOGICAL_TYPE_ID::from(id);
            assert_eq!(id as u32, raw as u32);
            assert_eq!(LogicalTypeID::try_from(raw)?, id);
        }
        Ok(())
    }

    #[test]
    fn test_logical_type_id_rejects_ffi_sentinel() {
        let error =
            LogicalTypeID::try_from(ffi::DUCKDB_V2_LOGICAL_TYPE_ID::DUCKDB_V2_LOGICAL_TYPE_ID_MAX_ENUM).unwrap_err();
        assert!(error.to_string().contains("Unknown LogicalTypeID"));
    }

    #[test]
    fn test_push_combinable() {
        assert_eq!(
            ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::from(FunctionPropertyCollation::PushCombinable),
            ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE::DUCKDB_V2_FUNCTION_PROPERTY_COLLATION_HANDLING_PUSH_COMBINABLE
        );
    }

    const _: () = {
        const fn assert_traits<T: Copy + Eq + std::hash::Hash>() {}

        assert_traits::<LogicalTypeID>();
        assert_traits::<FunctionPropertyStability>();
        assert_traits::<FunctionPropertyCollation>();
        assert_traits::<FunctionProperty>();
        assert_traits::<FunctionMonotonicity>();
        assert_traits::<AggregateFunctionProperty>();
        assert_traits::<TableFunctionReturnType>();
        assert_traits::<TableFunctionProperty>();
    };
}
