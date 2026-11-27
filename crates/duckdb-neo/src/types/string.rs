//! `VARCHAR`, `BLOB`, and `BIT` byte-oriented logical types.
//!
//! [`str`], [`String`], [`UncheckedString`], and [`Varchar`] represent `VARCHAR`;
//! [`BlobValue`] and [`BitValue`] wrap `BLOB` and `BIT` payloads.
//! All share DuckDB's [`crate::bytes::DuckDBBytes`] wire representation.

use alloc::{format, string::String, vec::Vec};

use super::{DuckDBType, FromValue, ToValue};
use crate::ffi_str::{DuckDBStr, bytes_view};
use crate::{
    Parameters, Result,
    bytes::DuckDBBytes,
    check_api_call,
    connection::HasFactory,
    error::Error,
    ffi,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    value::{Value, ValueInput},
    vector::{HasDuckDBBytes, NativeElement, ReadableNativeElement, WritableNativeElement},
};
/// Copy bytes DuckDB just returned; `raw` must be null or valid for the duration of the call.
pub(crate) fn owned_bytes(raw: (*const core::ffi::c_char, ffi::idx_t)) -> Result<Vec<u8>> {
    if raw.1 == 0 {
        return Ok(Vec::new());
    }
    DuckDBStr::from_raw(raw)
        .as_bytes()
        .map(<[u8]>::to_vec)
        .ok_or_else(|| Error::api_error("DuckDB returned a null pointer for a non-empty value"))
}

impl FromValue for String {
    fn _get_inner(value: &Value) -> Result<Self> {
        let raw = check_api_call!(ffi::duckdb_v2_value_get_varchar, value.raw(), RET, RET_2)?;
        String::from_utf8(owned_bytes(raw)?).map_err(|_| Error::api_error("DuckDB returned invalid UTF-8"))
    }
}

impl DuckDBType for str {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create_from_id(link, LogicalTypeID::Varchar, Parameters::None)
    }
}

impl ToValue for str {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::create(link, ValueInput::Varchar(self))
    }
}

impl DuckDBType for String {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        str::logical_type(link)
    }
}

impl ToValue for String {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        self.as_str().value(link)
    }
}

/// A `VARCHAR` vector marker that reads borrowed strings without validating UTF-8.
///
/// # Safety
/// Every non-NULL row read through this marker must contain valid UTF-8.
/// Invalid UTF-8 causes undefined behavior. Use [`String`] for checked reads.
#[derive(Debug)]
pub struct UncheckedString(pub String);

impl FromValue for UncheckedString {
    fn _get_inner(value: &Value) -> Result<Self> {
        let raw = check_api_call!(ffi::duckdb_v2_value_get_varchar, value.raw(), RET, RET_2)?;
        Ok(unsafe { UncheckedString(String::from_utf8_unchecked(owned_bytes(raw)?)) })
    }
}

impl DuckDBType for UncheckedString {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create_from_id(link, LogicalTypeID::Varchar, Parameters::None)
    }
}

impl ToValue for UncheckedString {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::create(link, ValueInput::Varchar(&self.0))
    }
}

/// A `VARCHAR` read as raw bytes, skipping the UTF-8 check that [`String`] performs.
///
/// Writes still validate UTF-8, since DuckDB requires every `VARCHAR` to be valid UTF-8.
#[repr(transparent)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Varchar(pub Vec<u8>);

#[inline]
fn check_utf8(bytes: &[u8]) -> Result<&str> {
    core::str::from_utf8(bytes).map_err(invalid_utf8)
}

#[cold]
fn invalid_utf8(e: core::str::Utf8Error) -> Error {
    Error::invalid_input(format!("VARCHAR must be valid UTF-8: {e}"))
}

impl DuckDBType for Varchar {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        str::logical_type(link)
    }
}

impl ToValue for Varchar {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::create(link, ValueInput::Varchar(check_utf8(&self.0)?))
    }
}

impl FromValue for Varchar {
    fn _get_inner(value: &Value) -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_value_get_varchar, value.raw(), RET, RET_2)
            .and_then(owned_bytes)
            .map(Self)
    }
}

/// A byte string represented as a DuckDB `BLOB`.
#[repr(transparent)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlobValue(pub Vec<u8>);

impl DuckDBType for BlobValue {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create_from_id(link, LogicalTypeID::Blob, Parameters::None)
    }
}

impl ToValue for BlobValue {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        Value::create(link, ValueInput::Blob(self.0.as_ref()))
    }
}

impl FromValue for BlobValue {
    fn _get_inner(value: &Value) -> Result<Self> {
        let logical_type = value.logical_type()?;
        if logical_type.id()? != LogicalTypeID::Blob {
            return Err(Error::invalid_input(format!(
                "Expected BLOB value, found {}",
                logical_type.to_text()?
            )));
        }
        let raw = check_api_call!(ffi::duckdb_v2_value_get_blob, value.raw(), RET, RET_2)?;
        Ok(Self(owned_bytes(raw)?))
    }
}

/// A BIT value in DuckDB's padding-header wire representation.
///
/// The first byte counts the padding bits, below 8, which lead the first data byte and must be set.
#[repr(transparent)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BitValue(pub Vec<u8>);

/// Reject bytes DuckDB would misread as BIT; a padding count of 8 or more makes it write out of bounds.
fn check_bit(bytes: &[u8]) -> Result<()> {
    let [padding, first, ..] = bytes else {
        return Err(Error::invalid_input(
            "BIT storage needs a padding byte and at least one data byte",
        ));
    };
    if *padding >= 8 {
        return Err(Error::invalid_input(format!("BIT padding {padding} must be below 8")));
    }
    let padding_bits = !(u8::MAX >> padding);
    if first & padding_bits != padding_bits {
        return Err(Error::invalid_input("BIT padding bits must be set"));
    }
    Ok(())
}

impl DuckDBType for BitValue {
    fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
        LogicalType::create_from_id(link, LogicalTypeID::Bit, Parameters::None)
    }
}

impl ToValue for BitValue {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        check_bit(&self.0)?;
        Value::create(link, ValueInput::Bit(self.0.as_ref()))
    }
}

impl FromValue for BitValue {
    fn _get_inner(value: &Value) -> Result<Self> {
        let logical_type = value.logical_type()?;
        if logical_type.id()? != LogicalTypeID::Bit {
            return Err(Error::invalid_input(format!(
                "Expected BIT value, found {}",
                logical_type.to_text()?
            )));
        }
        let raw = check_api_call!(ffi::duckdb_v2_value_get_blob, value.raw(), RET, RET_2)?;
        Ok(Self(owned_bytes(raw)?))
    }
}

impl HasDuckDBBytes for String {}
impl HasDuckDBBytes for UncheckedString {}
impl HasDuckDBBytes for Varchar {}
impl HasDuckDBBytes for BlobValue {}
impl HasDuckDBBytes for BitValue {}

// SAFETY: `DuckDBBytes` matches DuckDB's string storage.
unsafe impl NativeElement for BlobValue {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Blob;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for BlobValue {
    type Ref<'a> = &'a [u8];

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: 'a,
    {
        let data_ptr = vector.as_ptr() as *const DuckDBBytes<'a>;
        unsafe { &*data_ptr.add(physical) }.get_data()
    }
}

// SAFETY: `DuckDBBytes` matches DuckDB's string storage.
unsafe impl NativeElement for BitValue {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Bit;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for BitValue {
    type Ref<'a> = &'a [u8];

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: Sized + 'a,
    {
        let data_ptr = vector.as_ptr() as *const DuckDBBytes<'a>;
        unsafe { &*data_ptr.add(physical) }.get_data()
    }
}

/// # Panics
/// Panics when a VARCHAR row contains invalid UTF-8.
// SAFETY: `DuckDBBytes` matches DuckDB's string storage.
unsafe impl NativeElement for String {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Varchar;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for String {
    type Ref<'a> = &'a str;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: Sized + 'a,
    {
        let data_ptr = vector.as_ptr() as *const ffi::duckdb_v2_bytes;

        let string_view = unsafe { &*data_ptr.add(physical) };

        core::str::from_utf8(bytes_view(string_view)).expect("DuckDB VARCHAR is not valid UTF-8")
    }
}

// SAFETY: Same storage as `String`; users of this marker must guarantee valid UTF-8.
unsafe impl NativeElement for UncheckedString {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Varchar;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for UncheckedString {
    type Ref<'a> = &'a str;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: 'a,
    {
        let data_ptr = vector.as_ptr() as *const ffi::duckdb_v2_bytes;
        let string_view = unsafe { &*data_ptr.add(physical) };
        unsafe { core::str::from_utf8_unchecked(bytes_view(string_view)) }
    }
}

// SAFETY: Same storage as `String`.
unsafe impl NativeElement for Varchar {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Varchar;

    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for Varchar {
    type Ref<'a> = &'a [u8];

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: 'a,
    {
        let data_ptr = vector.as_ptr() as *const DuckDBBytes<'a>;
        unsafe { &*data_ptr.add(physical) }.get_data()
    }
}

// SAFETY: `check_utf8` rejects invalid UTF-8 before `write_bytes` stores the bytes.
unsafe impl WritableNativeElement for Varchar {
    type Write = [u8];

    #[inline]
    unsafe fn write(vector: &mut crate::vector::VectorWriter<'_, Self>, index: usize, value: &[u8]) -> Result<()> {
        check_utf8(value)?;
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value)) }
    }
}

// SAFETY: `&str` is valid UTF-8, and `write_bytes` stores it in the vector's arena.
unsafe impl WritableNativeElement for UncheckedString {
    type Write = str;

    #[inline(always)]
    unsafe fn write(
        vector: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value.as_bytes())) }
    }
}

// SAFETY: `&str` is valid UTF-8, and `write_bytes` stores it in the vector's arena.
unsafe impl WritableNativeElement for String {
    type Write = str;

    #[inline(always)]
    unsafe fn write(
        vector: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value.as_bytes())) }
    }
}

// SAFETY: `write_bytes` stores the bytes in the vector's arena.
unsafe impl WritableNativeElement for BlobValue {
    type Write = [u8];

    #[inline]
    unsafe fn write(
        vector: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value)) }
    }
}

// SAFETY: `check_bit` rejects invalid BIT bytes before `write_bytes` stores them.
unsafe impl WritableNativeElement for BitValue {
    type Write = [u8];

    #[inline]
    unsafe fn write(vector: &mut crate::vector::VectorWriter<'_, Self>, index: usize, value: &[u8]) -> Result<()> {
        check_bit(value)?;
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value)) }
    }
}

impl core::borrow::Borrow<str> for UncheckedString {
    fn borrow(&self) -> &str {
        &self.0
    }
}

// SAFETY: borrowed strings use the same VARCHAR layout and decoding as String.
unsafe impl NativeElement for &str {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::Varchar;
    const VALIDATED_BY_ID: bool = true;
    type Native<'a> = DuckDBBytes<'a>;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for &str {
    type Ref<'a>
        = &'a str
    where
        Self: 'a;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        reader: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: 'a,
    {
        unsafe { String::get(reader, physical, logical) }
    }
}

impl HasDuckDBBytes for &str {}

// SAFETY: input strings are UTF-8 and are copied into the vector's arena.
unsafe impl WritableNativeElement for &str {
    type Write = str;

    #[inline(always)]
    unsafe fn write(
        writer: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        unsafe { writer.write_bytes(index, Some(value.as_bytes())) }
    }
}

impl core::borrow::Borrow<[u8]> for Varchar {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

impl core::borrow::Borrow<[u8]> for BlobValue {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

impl core::borrow::Borrow<[u8]> for BitValue {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        data_chunk::DataChunk,
        environment::{Environment, StorageLocation},
        types::BigNumValue,
    };

    #[test]
    #[should_panic(expected = "DuckDB VARCHAR is not valid UTF-8")]
    fn varchar_vector_reports_invalid_utf8() {
        let env = Environment::new().unwrap();
        let conn = env.open(StorageLocation::InMemory).unwrap().connect().unwrap();
        let mut chunk = DataChunk::create(&conn, &[String::logical_type(&conn).unwrap()], true).unwrap();
        let mut vector = chunk.get_vector_at_mut::<String>(0).unwrap();
        vector.set_size(1).unwrap();
        // SAFETY: This writable byte vector is flat and has one row.
        unsafe { vector.writer().unwrap().write_bytes(0, Some(&[0xff])) }.unwrap();
        let _ = vector.reader().unwrap().get(0);
    }

    #[test]
    fn unsafe_string_vector_reads_and_writes_valid_utf8() -> Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[UncheckedString::logical_type(&conn)?], true)?;
        let mut vector = chunk.get_vector_at_mut::<UncheckedString>(0)?;
        let values = [
            Some(""),
            Some("héllo"),
            Some("goo\0se"),
            Some("123456789012"),
            Some("1234567890123"),
            Some("a longer string with 🦆"),
            None,
        ];
        vector.set_size(values.len())?;
        for (index, value) in values.iter().enumerate() {
            vector.writer()?.set_option(index, *value)?;
            assert_eq!(vector.reader()?.get(index)?, *value);
        }
        assert_eq!(vector.reader()?.iter().collect::<Vec<_>>(), values);
        let checked = chunk.get_vector_at::<String>(0)?;
        assert_eq!(checked.reader()?.iter().collect::<Vec<_>>(), values);
        assert!(chunk.get_vector_at::<BlobValue>(0).is_err());
        Ok(())
    }

    #[test]
    fn varchar_vector_reads_bytes_without_utf8_check() -> Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[Varchar::logical_type(&conn)?], true)?;
        let mut vector = chunk.get_vector_at_mut::<Varchar>(0)?;
        let values: [Option<&[u8]>; 4] = [Some(b""), Some("héllo 🦆".as_bytes()), Some(b"1234567890123"), None];
        vector.set_size(values.len() + 1)?;
        for (index, value) in values.iter().enumerate() {
            vector.writer()?.set_option(index, *value)?;
            assert_eq!(vector.reader()?.get(index)?, *value);
        }
        assert!(vector.writer()?.set(values.len(), &[0xff]).is_err());
        // SAFETY: The row is in bounds; the invalid bytes stand in for corrupt VARCHAR storage.
        unsafe { vector.writer()?.write_bytes(values.len(), Some(&[b'a', 0xff])) }?;
        assert_eq!(vector.reader()?.get(values.len())?, Some([b'a', 0xff].as_slice()));
        assert!(chunk.get_vector_at::<BlobValue>(0).is_err());

        let blob = DataChunk::create(&conn, &[BlobValue::logical_type(&conn)?], true)?;
        assert!(blob.get_vector_at::<Varchar>(0).is_err());
        Ok(())
    }

    #[test]
    fn varchar_reads_query_results() -> Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let chunk = conn
            .query("SELECT 'goo' || chr(0) || 'se', NULL::VARCHAR", Parameters::None)?
            .next_chunk()?
            .unwrap();
        assert_eq!(
            chunk.get_vector_at::<Varchar>(0)?.reader()?.get(0)?,
            Some(b"goo\0se".as_slice())
        );
        assert_eq!(chunk.get_vector_at::<Varchar>(1)?.reader()?.get(0)?, None);
        Ok(())
    }

    #[test]
    fn varchar_value_round_trips_bytes() -> Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let value = Varchar("héllo".into()).value(&conn)?;
        assert_eq!(value.logical_type()?.id()?, LogicalTypeID::Varchar);
        assert_eq!(value.get::<Varchar>()?, Some(Varchar("héllo".into())));
        assert_eq!("duck".value(&conn)?.get::<Varchar>()?, Some(Varchar(b"duck".to_vec())));
        assert_eq!(Varchar::null_value(&conn)?.get::<Varchar>()?, None);
        assert!(Varchar(vec![0xff]).value(&conn).is_err());
        Ok(())
    }

    #[test]
    fn blob_and_bit_getters_require_matching_logical_types() -> Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let blob = BlobValue(vec![0, 255]).value(&conn)?;
        let bit = BitValue(vec![0, 255]).value(&conn)?;
        let bignum = BigNumValue {
            is_negative: false,
            magnitude: vec![1],
        }
        .value(&conn)?;

        assert_eq!(blob.get::<BlobValue>()?, Some(BlobValue(vec![0, 255])));
        assert_eq!(bit.get::<BitValue>()?, Some(BitValue(vec![0, 255])));
        assert!(blob.get::<BitValue>().is_err());
        assert!(bit.get::<BlobValue>().is_err());
        assert!(bignum.get::<BlobValue>().is_err());
        assert!(bignum.get::<BitValue>().is_err());
        Ok(())
    }
}
