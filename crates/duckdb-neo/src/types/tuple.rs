//! Rust tuples of arity 0–8 map to `TUPLE`; reads use `(Option<A>, …)` and reject `STRUCT` values.
//! Vectors have no typed tuple element yet: [`super::Struct`] accepts `TUPLE` vectors, and
//! [`crate::vector::Vector::get_value_slow`] reads their rows as tuples.

use alloc::{format, vec, vec::Vec};

use super::{DuckDBType, FromValue, ToValue};
use crate::{
    Parameters, Result,
    connection::HasFactory,
    error::Error,
    logical_type::{LogicalType, LogicalTypeID},
    value::{Value, ValueInput},
};

fn validate_tuple(value: &Value, expected_len: usize) -> Result<()> {
    let logical_type = value.logical_type()?;
    if logical_type.id()? != LogicalTypeID::Tuple {
        return Err(Error::invalid_input(format!(
            "Expected TUPLE value, found {}",
            logical_type.to_text()?
        )));
    }
    let actual_len = value.child_count()?;
    if actual_len != expected_len {
        return Err(Error::invalid_input(format!(
            "TUPLE has {actual_len} fields, expected {expected_len}"
        )));
    }
    Ok(())
}

impl DuckDBType for () {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create(link, "TUPLE", Parameters::None)
    }
}

impl ToValue for () {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::create(link, ValueInput::Tuple(&[]))
    }
}

impl FromValue for () {
    fn _get_inner(value: &Value) -> Result<Self> {
        validate_tuple(value, 0)
    }
}

macro_rules! impl_tuple_value {
    ($(($type:ident, $index:tt)),+ $(,)?) => {
        impl<$($type: DuckDBType),+> DuckDBType for ($($type,)+) {
            fn logical_type<L: HasFactory + ?Sized>(link: &L) -> Result<LogicalType> {
                let types = vec![
                    $(Value::from_logical_type(link, &$type::logical_type(link)?)?),+
                ];
                let parameters = types
                    .iter()
                    .map(|value| value as &dyn crate::parameter::QueryParameter)
                    .collect::<Vec<_>>();
                LogicalType::create(link, "TUPLE", Parameters::positional(&parameters))
            }
        }

        impl<$($type: ToValue),+> ToValue for ($($type,)+) {
            fn value<L: HasFactory + ?Sized>(&self, link: &L) -> Result<Value> {
                let children = vec![$(self.$index.value(link)?),+];
                Value::create(link, ValueInput::Tuple(&children))
            }
        }

        impl<$($type: FromValue),+> FromValue for ($(Option<$type>,)+) {
            fn _get_inner(value: &Value) -> Result<Self> {
                const FIELD_COUNT: usize = 0 $(+ { let _ = stringify!($type); 1 })+;
                validate_tuple(value, FIELD_COUNT)?;
                Ok(($($type::from_value(&value.get_child($index)?)?,)+))
            }
        }
    };
}

impl_tuple_value!((A, 0));
impl_tuple_value!((A, 0), (B, 1));
impl_tuple_value!((A, 0), (B, 1), (C, 2));
impl_tuple_value!((A, 0), (B, 1), (C, 2), (D, 3));
impl_tuple_value!((A, 0), (B, 1), (C, 2), (D, 3), (E, 4));
impl_tuple_value!((A, 0), (B, 1), (C, 2), (D, 3), (E, 4), (F, 5));
impl_tuple_value!((A, 0), (B, 1), (C, 2), (D, 3), (E, 4), (F, 5), (G, 6));
impl_tuple_value!((A, 0), (B, 1), (C, 2), (D, 3), (E, 4), (F, 5), (G, 6), (H, 7));
