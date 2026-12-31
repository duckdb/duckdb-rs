use crate::{
    Result,
    connection::HasFactory,
    error::Error,
    logical_type::LogicalType,
    types::{DuckDBType, FromValue, ToValue},
    value::Value,
};
use url::Url;

impl DuckDBType for Url {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        str::logical_type(link)
    }
}

impl ToValue for Url {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        self.as_str().value(link)
    }
}

impl FromValue for Url {
    fn _get_inner(value: &Value) -> Result<Self> {
        let text = String::_get_inner(value)?;
        Url::parse(&text).map_err(|err| Error::invalid_input(format!("Url not parsing: {text:?}: {err}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::environment::{Environment, StorageLocation};

    #[test]
    fn test_url_round_trip() -> Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let text = "https://duckdb.org/";
        let my_url = Url::parse(text).unwrap();
        let duck_url = my_url.value(&conn)?;
        let return_url = duck_url.get::<Url>()?;
        assert_eq!(return_url, Some(my_url));
        Ok(())
    }

    #[test]
    fn test_non_url() -> Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let text = "Hello World!";
        let duck_str = text.value(&conn)?;
        let return_str = duck_str.get::<Url>();
        assert!(return_str.is_err());
        Ok(())
    }
}
