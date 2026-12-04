//! The self-describing `VARIANT` logical type.

use super::{DuckDBType, ToValue};
use crate::{
    Parameters, Result,
    connection::HasFactory,
    logical_type::{LogicalType, LogicalTypeID},
    value::Value,
    vector::{NativeElement, ReadableNativeElement, WritableNativeElement},
};

/// [`VectorReader::get`](crate::vector::VectorReader::get) reads each row through an owned [`Value`].
/// [`VectorWriter::set`](crate::vector::VectorWriter::set) accepts a [`Value`] cast to `VARIANT`.
#[derive(Debug)]
pub struct Variant;

// SAFETY: rows are read only through DuckDB's value API.
unsafe impl NativeElement for Variant {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Variant;

    /// VARIANT has no fixed physical layout; rows use the per-cell value API.
    type Native<'a> = ();
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for Variant {
    type Ref<'a> = Value;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        reader: &crate::vector::VectorReader<'a, U>,
        _physical: usize,
        logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: Sized + 'a,
    {
        reader.vector().get_value_slow(logical).unwrap()
    }
}

// SAFETY: rows are written only through DuckDB's value API.
unsafe impl WritableNativeElement for Variant {
    type Write = Value;

    #[inline]
    unsafe fn write(
        writer: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        writer.write_value_slow(index, value)
    }

    #[inline]
    unsafe fn write_null(writer: &mut crate::vector::VectorWriter<'_, Self>, index: usize) -> Result<()> {
        writer.set_null_slow(index)
    }
}

/// A value converted to DuckDB's self-describing `VARIANT` type.
#[derive(Debug)]
pub struct VariantValue<T>(pub T);

impl DuckDBType for Variant {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create(link, "VARIANT", Parameters::None)
    }
}

impl<T> DuckDBType for VariantValue<T> {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        Variant::logical_type(link)
    }
}

impl<T: ToValue> ToValue for VariantValue<T> {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        let value = self.0.value(link)?;
        value.cast(link, &Self::logical_type(link)?)
    }
}
