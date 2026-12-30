use core::marker::PhantomData;

use crate::raw::RawExt;
use duckdb_loadable_macros::{AsRaw, FromRaw};

use crate::{Result, connection::HasFactory, error::check_api_call, ffi, logical_type::LogicalType, value::Value};

/// Statistics of a function argument, function result, or table column: nullability, bounds, and more,
/// see [`Stats::value`].
///
/// The statistics a stats callback receives are borrowed for the duration of the callback; argument
/// statistics are read-only, and their setters fail. Statistics built with [`Stats::new`] are owned.
#[derive(Debug, AsRaw, FromRaw)]
pub struct Stats<'a> {
    pub(crate) handle: ffi::duckdb_v2_stats_handle,
    _marker: PhantomData<&'a ()>,
    owned: bool,
}

impl Stats<'_> {
    /// Create unknown statistics for a column of `logical_type`, owned by the caller.
    pub fn new<C: HasFactory + ?Sized>(link: &C, logical_type: &LogicalType) -> Result<Self> {
        check_api_call!(
            ffi::duckdb_v2_stats_create,
            link.factory()?.raw(),
            logical_type.raw(),
            RET
        )
        .map(|handle| Stats {
            handle,
            _marker: PhantomData,
            owned: true,
        })
    }

    /// Whether a value can be NULL; `false` guarantees none is.
    pub fn can_have_null(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_stats_can_have_null, self.raw(), RET)
    }

    /// Whether a value can be non-NULL; `false` guarantees every value is NULL.
    pub fn can_have_valid(&self) -> Result<bool> {
        check_api_call!(ffi::duckdb_v2_stats_can_have_valid, self.raw(), RET)
    }

    /// Set whether a value can be non-NULL; `false` is a guarantee, while `true` is always safe.
    pub fn set_can_have_valid(&mut self, value: bool) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_stats_set_can_have_valid, self.raw(), value)
    }

    /// Set whether a value can be NULL; `false` is a guarantee, while `true` is always safe.
    pub fn set_can_have_null(&mut self, value: bool) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_stats_set_can_have_null, self.raw(), value)
    }

    /// Replace these statistics with a copy of `other`, e.g. to report statistics built with [`new`](Self::new).
    /// Both must describe the same type.
    pub fn assign(&mut self, other: &Stats<'_>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_stats_assign, self.raw(), other.raw())
    }

    /// Widen these statistics to also cover the values `other` describes. Both must describe the same type.
    pub fn merge(&mut self, other: &Stats<'_>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_stats_merge, self.raw(), other.raw())
    }

    /// Return the statistics as a STRUCT value, shaped like the output of the SQL function `stats()`.
    pub fn value(&self) -> Result<Value> {
        check_api_call!(ffi::duckdb_v2_stats_get_value, self.raw(), RET).map(|handle| Value { handle })
    }

    /// Narrow the statistics from a STRUCT value shaped like [`value`](Self::value), e.g. `{'min': 1, 'max': 5}`.
    /// NULL and absent fields leave their statistic unchanged.
    pub fn set_value(&mut self, value: &Value) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_stats_set_value, self.raw(), value.raw())
    }
}

impl Drop for Stats<'_> {
    fn drop(&mut self) {
        if self.owned {
            // SAFETY: the wrapper owns the handle, and nothing uses it after drop.
            let code = unsafe { ffi::duckdb_v2_stats_destroy(&mut self.handle) };
            assert!(
                code == ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE,
                "Failed to destroy Stats: {code:?}"
            );
        }
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use super::*;
    use crate::{
        DuckDBType, ToValue,
        connection::Connection,
        environment::{Environment, StorageLocation},
        error::DuckDBError,
        value::ValueInput,
    };

    fn connect() -> Result<(Environment, Connection)> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        Ok((env, conn))
    }

    /// Integer statistics with the given bounds and no NULLs.
    fn bounded(conn: &Connection, min: i32, max: i32) -> Result<Stats<'static>> {
        let mut stats = Stats::new(conn, &i32::logical_type(conn)?)?;
        let value = Value::create(
            conn,
            ValueInput::Struct {
                names: &["min", "max", "has_null"],
                children: &[min.value(conn)?, max.value(conn)?, false.value(conn)?],
            },
        )?;
        stats.set_value(&value)?;
        Ok(stats)
    }

    #[test]
    fn test_new_stats_are_unknown() -> Result<()> {
        let (_env, conn) = connect()?;
        let mut stats = Stats::new(&conn, &i32::logical_type(&conn)?)?;
        assert!(stats.can_have_null()?);
        assert!(stats.can_have_valid()?);

        stats.set_can_have_null(false)?;
        assert!(!stats.can_have_null()?);
        stats.set_can_have_valid(false)?;
        assert!(!stats.can_have_valid()?);
        Ok(())
    }

    #[test]
    fn test_set_value_and_value() -> Result<()> {
        let (_env, conn) = connect()?;
        let mut stats = bounded(&conn, 20, 30)?;
        assert!(!stats.can_have_null()?);
        let shown = stats.value()?.dbg_string()?;
        assert!(shown.contains("'min': 20"), "{shown}");
        assert!(shown.contains("'max': 30"), "{shown}");

        // A failure leaves the statistics as they were.
        let bogus = Value::create(
            &conn,
            ValueInput::Struct {
                names: &["no_such_field"],
                children: &[1_i32.value(&conn)?],
            },
        )?;
        assert_eq!(stats.set_value(&bogus).unwrap_err().code, DuckDBError::InputInvalid);
        assert_eq!(
            stats.set_value(&1_i32.value(&conn)?).unwrap_err().code,
            DuckDBError::InputInvalid
        );
        assert_eq!(stats.value()?.dbg_string()?, shown);
        Ok(())
    }

    #[test]
    fn test_merge_and_assign() -> Result<()> {
        let (_env, conn) = connect()?;
        let mut merged = bounded(&conn, 20, 30)?;
        let other = bounded(&conn, 5, 10)?;
        merged.merge(&other)?;
        let shown = merged.value()?.dbg_string()?;
        assert!(shown.contains("'min': 5"), "{shown}");
        assert!(shown.contains("'max': 30"), "{shown}");
        assert!(other.value()?.dbg_string()?.contains("'max': 10"), "other is unchanged");

        let mut assigned = Stats::new(&conn, &i32::logical_type(&conn)?)?;
        assigned.assign(&other)?;
        assert_eq!(assigned.value()?.dbg_string()?, other.value()?.dbg_string()?);

        // Both must describe the same type.
        let strings = Stats::new(&conn, &String::logical_type(&conn)?)?;
        assert_eq!(merged.merge(&strings).unwrap_err().code, DuckDBError::InputInvalid);
        assert_eq!(merged.assign(&strings).unwrap_err().code, DuckDBError::InputInvalid);
        Ok(())
    }
}
