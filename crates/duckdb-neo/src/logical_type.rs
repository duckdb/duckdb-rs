//! Construct and inspect DuckDB logical types.

pub use crate::enums::LogicalTypeID;

use std::ptr::NonNull;

use crate::connection::HasFactory;
use crate::ffi_str::DuckDBStr;
use crate::{
    AsRaw, FromRaw, Parameters, Result, check_api_call, check_api_call_string, ffi, qualified_name::QualifiedName,
    raw::RawExt, value::Value,
};

/// An owned DuckDB logical type.
///
/// Types can be created from primitive IDs, parsed SQL, or a type name with
/// value parameters. Parameter inspection exposes the information needed to
/// reconstruct parameterized types such as `DECIMAL`, `MAP`, and `STRUCT`.
///
/// A type resolved from the catalog, such as an ENUM made with `CREATE TYPE`,
/// shares instance-owned storage and holds no reference to its instance.
///
/// # Example
/// ```
/// use duckdb_neo::{environment::Environment, environment::StorageLocation};
/// use duckdb_neo::logical_type::{LogicalType, LogicalTypeID};
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let env = Environment::new()?;
/// let instance = env.open(StorageLocation::InMemory)?;
/// let conn = instance.connect()?;
/// let logical_type = LogicalType::from_text(&conn, "MAP(VARCHAR, INTEGER)")?;
///
/// assert_eq!(
///     logical_type.id()?,
///     LogicalTypeID::Map
/// );
/// assert_eq!(logical_type.param_count()?, 2);
/// # Ok(())
/// # }
/// ```
pub struct LogicalType {
    handle: NonNull<ffi::_duckdb_v2_logical_type>,
}

impl AsRaw for LogicalType {
    type Raw = ffi::duckdb_v2_logical_type_handle;

    unsafe fn get_raw(&self) -> Self::Raw {
        self.handle.as_ptr()
    }
}

impl FromRaw for LogicalType {
    /// Panics if `raw` is null.
    unsafe fn from_raw(raw: Self::Raw) -> Self {
        Self::from_handle(raw)
    }
}

impl Drop for LogicalType {
    fn drop(&mut self) {
        let mut handle = self.handle.as_ptr();
        // SAFETY: the wrapper owns the handle, and nothing uses it after drop.
        let code = unsafe { ffi::duckdb_v2_logical_type_destroy(&mut handle) };
        assert!(
            code == ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE,
            "Failed to destroy LogicalType: {code:?}"
        );
    }
}

// SAFETY: an owned C++ `LogicalType` that `&self` methods only read; shared parts are atomically
// refcounted. A catalog-resolved type shares instance storage, so it must not outlive the instance.
unsafe impl Send for LogicalType {}
unsafe impl Sync for LogicalType {}

fn with_type_parameters<C: HasFactory + ?Sized, T>(
    link: &C,
    parameters: Parameters<'_>,
    call: impl FnOnce(
        *const *const std::os::raw::c_char,
        *const ffi::idx_t,
        *const ffi::duckdb_v2_value_handle,
        u64,
    ) -> Result<T>,
) -> Result<T> {
    let (names, parameter_values) = parameters.into_values(&link)?;
    let names = names.map(crate::ffi_str::str_arrays);
    let values = parameter_values
        .iter()
        .map(|value| value.as_value().handle)
        .collect::<Vec<_>>();
    let (names_ptr, lengths_ptr) = names
        .as_ref()
        .filter(|(names, _)| !names.is_empty())
        .map_or((std::ptr::null(), std::ptr::null()), |(names, lengths)| {
            (names.as_ptr(), lengths.as_ptr())
        });
    let values_ptr = if values.is_empty() {
        std::ptr::null()
    } else {
        values.as_ptr()
    };
    call(names_ptr, lengths_ptr, values_ptr, values.len() as u64)
}

impl LogicalType {
    /// Take ownership of a handle DuckDB returned; panics if it is null.
    pub(crate) fn from_handle(handle: ffi::duckdb_v2_logical_type_handle) -> Self {
        Self {
            handle: NonNull::new(handle).expect("logical type handles are non-null"),
        }
    }

    /// Construct a primitive or parameterized type by ID; empty parameter names mean positional arguments.
    /// Child types must be TYPE values from [`Value::from_logical_type`]; catalog types borrow instance storage.
    pub fn create_from_id<C: HasFactory + ?Sized>(
        link: &C,
        type_id: LogicalTypeID,
        parameters: Parameters<'_>,
    ) -> Result<Self> {
        with_type_parameters(link, parameters, |names, name_lengths, values, count| {
            check_api_call!(
                ffi::duckdb_v2_factory_create_type_from_id,
                link.factory()?.raw(),
                type_id.into(),
                names,
                name_lengths,
                values,
                count,
                RET
            )
            .map(LogicalType::from_handle)
        })
    }

    /// Return a copy of this type named `alias`.
    pub fn with_alias<C: HasFactory + ?Sized>(&self, link: &C, alias: &str) -> Result<Self> {
        check_api_call!(
            ffi::duckdb_v2_factory_create_type_with_alias,
            link.factory()?.raw(),
            self.raw(),
            alias.as_ptr().cast(),
            alias.len() as u64,
            RET
        )
        .map(LogicalType::from_handle)
    }

    /// Parse a SQL type using a connection or callback context.
    pub fn from_text<C: HasFactory + ?Sized>(link: &C, text: &str) -> Result<Self> {
        check_api_call!(
            ffi::duckdb_v2_factory_create_type_from_text,
            link.factory()?.raw(),
            text.as_ptr().cast(),
            text.len() as u64,
            RET
        )
        .map(Self::from_handle)
    }

    /// Resolve a SQL-qualified or quoted type `name`; empty parameter names mean positional arguments.
    /// Child types must be TYPE values from [`Value::from_logical_type`]; catalog types borrow instance storage.
    pub fn create<C: HasFactory + ?Sized>(link: &C, name: &str, parameters: Parameters<'_>) -> Result<Self> {
        with_type_parameters(link, parameters, |names, name_lengths, values, count| {
            let qname = QualifiedName::from_sql(name)?;
            check_api_call!(
                ffi::duckdb_v2_factory_create_type_from_name,
                link.factory()?.raw(),
                qname.raw(),
                names,
                name_lengths,
                values,
                count,
                RET
            )
            .map(LogicalType::from_handle)
        })
    }

    /// Find a type that all `logical_types` can implicitly cast to, as in a SQL list literal.
    /// Returns an error for an empty slice, `ANY`, or types with no common type.
    pub fn common_type<C: HasFactory + ?Sized>(link: &C, logical_types: &[LogicalType]) -> Result<Self> {
        let types = logical_types.iter().map(|x| x.raw()).collect::<Vec<_>>();
        check_api_call!(
            ffi::duckdb_v2_factory_create_common_type,
            link.factory()?.raw(),
            types.as_ptr(),
            types.len() as u64,
            RET
        )
        .map(LogicalType::from_handle)
    }

    /// Return the logical type ID.
    pub fn id(&self) -> Result<LogicalTypeID> {
        check_api_call!(ffi::duckdb_v2_logical_type_get_id, self.raw(), RET)?.try_into()
    }

    /// Return the alias or canonical type name.
    pub fn name(&self) -> Result<&str> {
        check_api_call!(ffi::duckdb_v2_logical_type_get_name, self.raw(), RET, RET_2)
            .map(|name| DuckDBStr::from_raw(name).as_str().unwrap_or_default())
    }

    /// Render the type as SQL text.
    pub fn to_text(&self) -> Result<String> {
        check_api_call_string!(ffi::duckdb_v2_logical_type_to_text, self.raw())
    }

    /// Return the number of value parameters carried by the type.
    pub fn param_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_logical_type_get_param_count, self.raw(), RET).map(|count| count as usize)
    }

    /// Return a parameter's name, empty when positional, and owned value.
    ///
    /// An out-of-range index returns an error.
    pub fn get_param(&self, index: usize) -> Result<(&str, Value)> {
        let mut value = std::ptr::null_mut();

        let name = check_api_call!(
            ffi::duckdb_v2_logical_type_get_param,
            self.raw(),
            index as u64,
            RET,
            RET_2,
            &raw mut value
        )?;

        let name = DuckDBStr::from_raw(name).as_str().unwrap_or_default();

        Ok((name, Value { handle: value }))
    }

    /// Return all parameter names and values in declaration order.
    pub fn get_params(&self) -> Result<Vec<(String, Value)>> {
        let count = self.param_count()?;
        let mut params = Vec::with_capacity(count);

        for i in 0..count {
            let (name, value) = self.get_param(i)?;
            params.push((name.to_string(), value));
        }

        Ok(params)
    }

    pub(crate) fn copy_handle(handle: &mut ffi::duckdb_v2_logical_type_handle) -> Result<LogicalType> {
        check_api_call!(ffi::duckdb_v2_logical_type_copy, *handle, RET).map(LogicalType::from_handle)
    }
}

impl crate::ToValue for LogicalType {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::from_logical_type(link, self)
    }
}

impl std::fmt::Display for LogicalType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.to_text().map_err(|_| std::fmt::Error)?)
    }
}

impl std::fmt::Debug for LogicalType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = self.to_text().unwrap_or_else(|error| format!("<{error}>"));
        f.debug_tuple("LogicalType").field(&text).finish()
    }
}

impl Eq for LogicalType {}

impl PartialEq for LogicalType {
    fn eq(&self, other: &Self) -> bool {
        check_api_call!(ffi::duckdb_v2_logical_type_is_equal, self.raw(), other.raw(), RET)
            .expect("Failed to compare logical types")
    }
}

impl Clone for LogicalType {
    fn clone(&self) -> Self {
        let handle =
            check_api_call!(ffi::duckdb_v2_logical_type_copy, self.raw(), RET).expect("Failed to clone logical type");

        LogicalType::from_handle(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod test {
    use crate::{
        DuckDBType,
        environment::Environment,
        environment::StorageLocation,
        error::DuckDBError,
        types::{List, Map},
    };

    use super::*;

    #[test]
    fn test_logical_type_as_parameter() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        let child = i32::logical_type(&conn)?;
        let list = LogicalType::create(&conn, "LIST", Parameters::positional(&[&child]))?;
        assert_eq!(list.to_text()?, "INTEGER[]");
        assert_eq!(list.get_param(0)?.1.get::<LogicalType>()?, Some(child));
        Ok(())
    }

    #[test]
    fn test_logical_type_formatting_and_equality() -> crate::Result<()> {
        fn assert_eq_type<T: Eq>() {}
        assert_eq_type::<LogicalType>();
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        for text in ["INTEGER", "MAP(VARCHAR, INTEGER)"] {
            let logical_type = LogicalType::from_text(&conn, text)?;
            assert_eq!(logical_type.to_text()?, text);
            assert_eq!(format!("{logical_type}"), text);
            assert_eq!(format!("{logical_type:?}"), format!("LogicalType({text:?})"));
            assert_eq!(logical_type, logical_type.clone());
        }
        let alias = i32::logical_type(&conn)?.with_alias(&conn, "temperature")?;
        assert_eq!(format!("{alias}"), "temperature");
        assert_eq!(format!("{alias:?}"), "LogicalType(\"temperature\")");
        assert_ne!(alias, i32::logical_type(&conn)?);
        Ok(())
    }

    #[test]
    fn test_empty_type_parameters_use_null_buffers() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
        for parameters in [Parameters::None, Parameters::positional(&[]), Parameters::named(&[])] {
            with_type_parameters(&conn, parameters, |names, name_lengths, values, count| {
                assert!(names.is_null());
                assert!(name_lengths.is_null());
                assert!(values.is_null());
                assert_eq!(count, 0);
                Ok(())
            })?;
        }
        assert_eq!(
            LogicalType::create(&conn, "INTEGER", Parameters::None)?.name()?,
            "INTEGER"
        );
        assert_eq!(
            LogicalType::create_from_id(&conn, LogicalTypeID::Integer, Parameters::None)?.name()?,
            "INTEGER"
        );
        Ok(())
    }

    #[test]
    fn test_create_from_id_named() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

        let int_type = Value::from_logical_type(&conn, &i32::logical_type(&conn)?)?;
        let text_type = Value::from_logical_type(&conn, &String::logical_type(&conn)?)?;
        let ltype = LogicalType::create_from_id(
            &conn,
            LogicalTypeID::Struct,
            Parameters::named(&[("id", &int_type), ("label", &text_type)]),
        )?;

        assert_eq!(ltype.id()?, LogicalTypeID::Struct);
        let params = ltype.get_params()?;
        assert_eq!(
            params.iter().map(|(name, _)| name.as_str()).collect::<Vec<_>>(),
            ["id", "label"]
        );
        assert_eq!(params[1].1.type_value_get_inner()?.id()?, LogicalTypeID::Varchar);

        Ok(())
    }

    #[test]
    fn test_geography_type() -> crate::Result<()> {
        let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

        let plain = LogicalType::from_text(&conn, "GEOGRAPHY")?;
        assert_eq!(plain.id()?, LogicalTypeID::Geography);
        assert_eq!(plain.to_text()?, "GEOGRAPHY");
        assert_eq!(plain.param_count()?, 0);

        let crs = LogicalType::from_text(&conn, "GEOGRAPHY('OGC:CRS84')")?;
        assert_eq!(crs.id()?, LogicalTypeID::Geography);
        assert_eq!(crs.to_text()?, "GEOGRAPHY('OGC:CRS84')");
        assert_eq!(crs.param_count()?, 1);
        assert_eq!(crs.get_param(0)?.1.get::<String>()?.as_deref(), Some("OGC:CRS84"));
        assert_ne!(plain, crs);

        let schema = conn
            .query("SELECT 'POINT (1 2)'::GEOGRAPHY AS g", Parameters::None)?
            .schema()?;
        assert_eq!(schema.name(0)?, "g");
        assert_eq!(schema.field_type(0)?, plain);
        Ok(())
    }

    #[test]
    fn test_logical_type_alias() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let key_type = Value::from_logical_type(&conn, &i32::logical_type(&conn)?)?;
        let value_type = Value::from_logical_type(&conn, &String::logical_type(&conn)?)?;
        let ltype = LogicalType::create(&conn, "map", Parameters::positional(&[&key_type, &value_type]))?;
        assert_eq!(ltype.name()?, "MAP");
        assert_eq!(ltype, Map::<i32, String>::logical_type(&conn)?);

        let alias_ltype = ltype.with_alias(&conn, "my_map")?;

        assert_eq!(alias_ltype.name()?, "my_map");
        assert_eq!(alias_ltype.param_count()?, 2);
        assert_eq!(alias_ltype.id()?, LogicalTypeID::Map);

        assert_eq!(
            alias_ltype.get_param(0)?.1.type_value_get_inner()?.id()?,
            LogicalTypeID::Integer
        );
        assert_eq!(
            alias_ltype.get_param(1)?.1.type_value_get_inner()?.id()?,
            LogicalTypeID::Varchar
        );

        Ok(())
    }

    #[test]
    fn test_logical_type_get_from_text() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let lt = LogicalType::from_text(&conn, "UNION(text VARCHAR, num INTEGER, delim TINYINT)")?;

        assert_eq!(lt.name()?, "UNION");
        assert_eq!(lt.param_count()?, 3);
        assert_eq!(lt.get_param(0)?.1.type_value_get_inner()?.id()?, LogicalTypeID::Varchar);
        assert_eq!(lt.get_param(1)?.1.type_value_get_inner()?.id()?, LogicalTypeID::Integer);
        assert_eq!(lt.get_param(2)?.1.type_value_get_inner()?.id()?, LogicalTypeID::TinyInt);

        Ok(())
    }

    #[test]
    fn test_common_type() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        assert_eq!(
            LogicalType::common_type(&conn, &[i16::logical_type(&conn)?, i32::logical_type(&conn)?])?.id()?,
            LogicalTypeID::Integer
        );

        assert!(
            LogicalType::common_type(&conn, &[List::<i16>::logical_type(&conn)?, i32::logical_type(&conn)?]).is_err(),
        );

        assert_eq!(
            LogicalType::common_type(&conn, &[bool::logical_type(&conn)?, u64::logical_type(&conn)?])?.id()?,
            LogicalTypeID::UBigInt
        );

        let common_text = |types: &[&str]| -> crate::Result<String> {
            let types = types
                .iter()
                .map(|text| LogicalType::from_text(&conn, text))
                .collect::<crate::Result<Vec<_>>>()?;
            LogicalType::common_type(&conn, &types)?.to_text()
        };
        assert_eq!(common_text(&["DECIMAL(4,1)", "DECIMAL(5,4)"])?, "DECIMAL(7,4)");
        assert_eq!(common_text(&["INTEGER[]", "BIGINT[]"])?, "BIGINT[]");
        assert_eq!(common_text(&["VARCHAR"])?, "VARCHAR");

        let error = LogicalType::common_type(&conn, &[]).unwrap_err();
        assert_eq!(error.code, DuckDBError::InputInvalid);
        let error = common_text(&["INTEGER[]", "INTEGER"]).unwrap_err();
        assert_eq!(error.code, DuckDBError::QueryNotImplemented);

        Ok(())
    }
}
