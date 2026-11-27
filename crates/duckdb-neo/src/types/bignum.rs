//! The `BIGNUM` logical type.
//!
//! [`BigNum`] borrows a vector row's encoded representation; [`BigNumValue`]
//! is its owned, decoded counterpart. Both encode/decode through
//! [`crate::value::Value::encode_bignum`]/[`crate::value::Value::decode_bignum`].

use super::string::owned_bytes;
use super::{DuckDBType, FromValue, ToValue};
use crate::ffi;
use crate::{
    Error, Parameters, Result, check_api_call,
    connection::HasFactory,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    value::{Value, ValueInput},
    vector::{HasDuckDBBytes, NativeElement, ReadableNativeElement, WritableNativeElement},
};
use alloc::{format, string::ToString, vec::Vec};
use core::fmt::Display;

/// A borrowed encoded `BIGNUM` value from a vector.
///
/// Call [`BigNum::decode`] to access its sign and magnitude.
#[repr(transparent)]
pub struct BigNum(ffi::duckdb_v2_bignum_t);

impl core::fmt::Debug for BigNum {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self.decode() {
            Ok(value) => f.debug_tuple("BigNum").field(&value).finish(),
            Err(_) => f
                .debug_struct("BigNum")
                .field("size", &self.encoded().len())
                .finish_non_exhaustive(),
        }
    }
}

impl BigNum {
    fn encoded(&self) -> &[u8] {
        let length = unsafe { self.0.value.inlined.length };
        let bytes = if length <= ffi::DUCKDB_V2_BYTES_INLINE_LENGTH {
            unsafe { self.0.value.inlined.inlined.as_ptr().cast::<u8>() }
        } else {
            unsafe { self.0.value.pointer.ptr.cast::<u8>() }
        };
        unsafe { core::slice::from_raw_parts(bytes, length as usize) }
    }

    /// Return a decoded value containing the sign and big-endian magnitude.
    pub fn decode(&self) -> Result<BigNumValue> {
        let (is_negative, magnitude) = Value::decode_bignum(self.encoded())?;

        Ok(BigNumValue { is_negative, magnitude })
    }
}

macro_rules! declare_bignum_type {
    ($type:ty) => {
        impl DuckDBType for $type {
            fn logical_type<C: HasFactory + ?Sized>(link: &C) -> Result<LogicalType> {
                LogicalType::create_from_id(link, LogicalTypeID::BigNum, Parameters::None)
            }
        }
    };
}

impl ToValue for BigNum {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        let decoded = self.decode()?;
        let encoded = Value::encode_bignum(&decoded.magnitude, decoded.is_negative)?;
        Value::create(link, ValueInput::BigNum(&encoded))
    }
}

impl HasDuckDBBytes for BigNum {}
impl HasDuckDBBytes for BigNumValue {}

// SAFETY: `BigNum` matches DuckDB's string storage for `BIGNUM`.
unsafe impl NativeElement for BigNum {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::BigNum;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = BigNum;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for BigNum {
    type Ref<'a> = &'a BigNum;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        _logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: Sized + 'a,
    {
        let data_ptr = vector.as_ptr() as *const BigNum;
        (unsafe { &*data_ptr.add(physical) }) as _
    }
}

// SAFETY: a `BigNum` only borrows DuckDB-encoded bytes, which `write_bytes` copies into the vector's arena.
unsafe impl WritableNativeElement for BigNum {
    type Write = BigNum;

    #[inline]
    unsafe fn write(
        vector: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(value.encoded())) }
    }
}

/// The decoded sign and magnitude of a [`BigNum`].
/// Non-canonical values are rejected when converted to a [`Value`] or written to a vector.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BigNumValue {
    /// Whether the number is negative; must be false for zero.
    pub is_negative: bool,
    /// Nonempty big-endian magnitude without leading zero bytes; zero is `[0x00]`.
    pub magnitude: Vec<u8>,
}

declare_bignum_type!(BigNumValue);
declare_bignum_type!(BigNum);

impl ToValue for BigNumValue {
    fn value<C: HasFactory + ?Sized>(&self, link: &C) -> Result<Value> {
        let encoded = Value::encode_bignum(&self.magnitude, self.is_negative)?;
        Value::create(link, ValueInput::BigNum(&encoded))
    }
}

impl FromValue for BigNumValue {
    fn _get_inner(value: &Value) -> Result<Self> {
        let logical_type = value.logical_type()?;
        if logical_type.id()? != LogicalTypeID::BigNum {
            return Err(Error::invalid_input(format!(
                "Expected BIGNUM value, found {}",
                logical_type.to_text()?
            )));
        }

        let raw = check_api_call!(ffi::duckdb_v2_value_get_blob, value.raw(), RET, RET_2)?;
        let encoded = owned_bytes(raw)?;
        let (is_negative, magnitude) = Value::decode_bignum(&encoded)?;
        Ok(Self { is_negative, magnitude })
    }
}

// TODO: Review if needed..
// SAFETY: same storage as `BigNum`.
unsafe impl NativeElement for BigNumValue {
    const TYPE_ID: LogicalTypeID = LogicalTypeID::BigNum;
    const VALIDATED_BY_ID: bool = true;

    type Native<'a> = BigNum;
}

// SAFETY: `get` reads the validated physical slot.
unsafe impl ReadableNativeElement for BigNumValue {
    type Ref<'a> = &'a BigNum;

    #[inline]
    unsafe fn get<'a, U: NativeElement>(
        vector: &crate::vector::VectorReader<'a, U>,
        physical: usize,
        logical: usize,
    ) -> Self::Ref<'a>
    where
        Self: 'a,
    {
        // SAFETY: same storage as `BigNum`; the caller upholds the contract.
        unsafe { BigNum::get(vector, physical, logical) }
    }
}

// SAFETY: `encode_bignum` produces valid bytes, which `write_bytes` copies into the vector's arena.
unsafe impl WritableNativeElement for BigNumValue {
    type Write = BigNumValue;

    #[inline]
    unsafe fn write(
        vector: &mut crate::vector::VectorWriter<'_, Self>,
        index: usize,
        value: &Self::Write,
    ) -> Result<()> {
        let encoded = Value::encode_bignum(&value.magnitude, value.is_negative)?;
        // SAFETY: The caller guarantees a writable, flat, in-bounds row.
        unsafe { vector.write_bytes(index, Some(&encoded)) }
    }
}

impl Display for BigNumValue {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        use core::fmt::Write;

        const CHUNK_DIVISOR: u64 = 1_000_000_000;
        let mut magnitude: Vec<u32> = self
            .magnitude
            .rchunks(4)
            .rev()
            .map(|bytes| bytes.iter().fold(0, |limb, &byte| (limb << 8) | u32::from(byte)))
            .collect();
        let mut start = magnitude.iter().position(|&limb| limb != 0).unwrap_or(magnitude.len());
        let mut chunks = Vec::new();

        while start < magnitude.len() {
            let mut remainder = 0;
            for limb in &mut magnitude[start..] {
                let current = (remainder << 32) | u64::from(*limb);
                *limb = (current / CHUNK_DIVISOR) as u32;
                remainder = current % CHUNK_DIVISOR;
            }
            chunks.push(remainder);
            while start < magnitude.len() && magnitude[start] == 0 {
                start += 1;
            }
        }

        let Some(last) = chunks.pop() else {
            return f.pad_integral(true, "", "0");
        };
        let mut digits = last.to_string();
        for chunk in chunks.iter().rev() {
            write!(digits, "{chunk:09}")?;
        }
        f.pad_integral(!self.is_negative, "", &digits)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bignum_debug_shows_decoded_value() -> Result<()> {
        use crate::environment::{Environment, StorageLocation};

        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut result = conn.query("SELECT -16909060::BIGNUM", Parameters::None)?;
        let chunk = result.next_chunk()?.unwrap();
        let vector = chunk.get_vector_at::<BigNum>(0)?;
        let value = vector.reader()?.get(0)?.unwrap();
        assert_eq!(
            format!("{value:?}"),
            "BigNum(BigNumValue { is_negative: true, magnitude: [1, 2, 3, 4] })"
        );
        Ok(())
    }

    #[test]
    fn bignum_display_digits_and_padding() {
        for value in [0_u128, 1_000_000_000, 10_u128.pow(18), 10_u128.pow(36), u128::MAX] {
            let bignum = BigNumValue {
                is_negative: false,
                magnitude: value.to_be_bytes().to_vec(),
            };
            assert_eq!(bignum.to_string(), value.to_string());
            assert_eq!(format!("{bignum:+042}"), format!("{value:+042}"));
            assert_eq!(format!("{bignum:*>42}"), format!("{value:*>42}"));
        }
        let negative = BigNumValue {
            is_negative: true,
            magnitude: vec![1],
        };
        assert_eq!(format!("{negative:05}"), "-0001");
        assert_eq!(format!("{negative:+}"), "-1");
    }
}
