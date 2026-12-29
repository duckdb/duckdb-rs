use std::{marker::PhantomData, sync::Arc};

use arrow::{
    array::{
        Array, AsArray, BinaryArray, BinaryViewArray, BooleanArray, FixedSizeBinaryArray, FixedSizeListArray,
        GenericListArray, GenericStringArray, IntervalMonthDayNanoArray, LargeBinaryArray, LargeStringArray,
        OffsetSizeTrait, PrimitiveArray, StringViewArray, StructArray, as_boolean_array, as_generic_binary_array,
        as_large_list_array, as_list_array, as_map_array, as_primitive_array, as_string_array, as_struct_array,
    },
    buffer::NullBuffer,
    compute::{cast, kernels::nullif::nullif},
    datatypes::*,
    record_batch::RecordBatch,
};
use libduckdb_sys::v1::duckdb_vector;
use num::{ToPrimitive, cast::AsPrimitive};

use crate::{
    core::{ArrayVector, DataChunkHandle, FlatVector, Inserter, ListVector, LogicalTypeId, StructVector, Validity},
    types::Decimal,
};

use super::{
    UUID_BYTE_WIDTH,
    schema::{invalid_uuid_storage_error, validate_arrow_decimal_metadata},
};

struct DataChunkHandleSlice<'a> {
    chunk: &'a mut DataChunkHandle,
    column_index: usize,
}

impl<'a> DataChunkHandleSlice<'a> {
    fn new(chunk: &'a mut DataChunkHandle, column_index: usize) -> Self {
        Self { chunk, column_index }
    }
}

impl WritableVector for DataChunkHandleSlice<'_> {
    fn array_vector(&mut self) -> ArrayVector<'_> {
        self.chunk.array_vector(self.column_index)
    }

    fn flat_vector(&mut self) -> FlatVector<'_> {
        self.chunk.flat_vector(self.column_index)
    }

    fn struct_vector(&mut self) -> StructVector<'_> {
        self.chunk.struct_vector(self.column_index)
    }

    fn list_vector(&mut self) -> ListVector<'_> {
        self.chunk.list_vector(self.column_index)
    }
}

/// A WritableVector is a trait that allows writing data to a DuckDB vector.
/// To get the specific vector type, use the appropriate method.
pub trait WritableVector {
    /// Get the vector as a `FlatVector`.
    fn flat_vector(&mut self) -> FlatVector<'_>;
    /// Get the vector as a `ListVector`.
    fn list_vector(&mut self) -> ListVector<'_>;
    /// Get the vector as a `ArrayVector`.
    fn array_vector(&mut self) -> ArrayVector<'_>;
    /// Get the vector as a `StructVector`.
    fn struct_vector(&mut self) -> StructVector<'_>;
}

/// Borrowed child vector handle used while writing one nested Arrow child array.
struct ChildVector<'a> {
    ptr: duckdb_vector,
    /// This child vector's own writable row count.
    capacity: usize,
    _phantom: PhantomData<&'a mut ()>,
}

impl<'a> ChildVector<'a> {
    fn of_list(parent: &'a mut ListVector<'_>, capacity: usize) -> Result<Self, Box<dyn std::error::Error>> {
        let ptr = parent.try_child_ptr_with_capacity(capacity)?;
        // Commit the child row count before recursing so nested list children
        // observe the correct size while their entries are written.
        parent.try_set_len(capacity)?;
        Ok(Self {
            ptr,
            capacity,
            _phantom: PhantomData,
        })
    }

    fn of_array(parent: &'a mut ArrayVector<'_>, capacity: usize) -> Self {
        Self {
            ptr: parent.child_ptr(),
            capacity,
            _phantom: PhantomData,
        }
    }

    fn of_struct(parent: &'a mut StructVector<'_>, index: usize, capacity: usize) -> Self {
        Self {
            ptr: parent.child_ptr(index),
            capacity,
            _phantom: PhantomData,
        }
    }

    fn write(&mut self, array: &dyn Array) -> Result<(), Box<dyn std::error::Error>> {
        // The decimal writer checks the destination before accessing its data.
        // Let it return a conversion error instead of asserting in flat_vector().
        if matches!(
            array.data_type(),
            DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..)
        ) {
            return primitive_array_to_vector(array, &mut self.flat_view());
        }
        write_arrow_array_to_vector_ref(array, self)
    }

    fn flat_view(&mut self) -> FlatVector<'_> {
        // SAFETY: the parent borrow keeps the child live and uniquely borrowed.
        // `capacity` is the reserved row span for this child view.
        unsafe { FlatVector::with_capacity(self.ptr, self.capacity) }
    }
}

fn assert_child_type<F>(ptr: duckdb_vector, expected: &str, matches_expected: F)
where
    F: FnOnce(LogicalTypeId) -> bool,
{
    let logical_type =
        unsafe { crate::core::LogicalTypeHandle::new(libduckdb_sys::v1::duckdb_vector_get_column_type(ptr)) };
    let actual = logical_type.id();
    assert!(
        matches_expected(actual),
        "expected {expected} child vector, got {actual:?}"
    );
}

impl WritableVector for ChildVector<'_> {
    fn flat_vector(&mut self) -> FlatVector<'_> {
        assert_child_type(self.ptr, "scalar", |id| {
            !matches!(
                id,
                LogicalTypeId::List | LogicalTypeId::Array | LogicalTypeId::Struct | LogicalTypeId::Map
            )
        });
        self.flat_view()
    }

    fn list_vector(&mut self) -> ListVector<'_> {
        assert_child_type(self.ptr, "list or map", |id| {
            matches!(id, LogicalTypeId::List | LogicalTypeId::Map)
        });
        // SAFETY: ChildVector mutably borrows the parent while this wrapper
        // exists, keeping `ptr` live and uniquely reached through this view.
        // The recursive dispatcher calls this only for logical list/map
        // children, and `capacity` is that child list/map's row count.
        unsafe { ListVector::from_raw_with_capacity(self.ptr, self.capacity) }
    }

    fn array_vector(&mut self) -> ArrayVector<'_> {
        assert_child_type(self.ptr, "array", |id| matches!(id, LogicalTypeId::Array));
        // SAFETY: ChildVector mutably borrows the parent while this wrapper
        // exists, keeping `ptr` live and uniquely reached through this view.
        // The recursive dispatcher calls this only for logical fixed-size-list
        // children, and `capacity` is this child vector's own row count.
        unsafe { ArrayVector::from_raw_with_capacity(self.ptr, self.capacity) }
    }

    fn struct_vector(&mut self) -> StructVector<'_> {
        assert_child_type(self.ptr, "struct", |id| matches!(id, LogicalTypeId::Struct));
        // SAFETY: ChildVector mutably borrows the parent while this wrapper
        // exists, keeping `ptr` live and uniquely reached through this view.
        // The recursive dispatcher calls this only for logical struct children,
        // and `capacity` is this child vector's own row count.
        unsafe { StructVector::from_raw_with_capacity(self.ptr, self.capacity) }
    }
}

/// Writes an Arrow array to a `WritableVector`.
pub fn write_arrow_array_to_vector(
    col: &Arc<dyn Array>,
    chunk: &mut dyn WritableVector,
) -> Result<(), Box<dyn std::error::Error>> {
    write_arrow_array_to_vector_ref(col.as_ref(), chunk)
}

fn write_arrow_array_to_vector_ref(
    col: &dyn Array,
    chunk: &mut dyn WritableVector,
) -> Result<(), Box<dyn std::error::Error>> {
    match col.data_type() {
        dt if dt.is_primitive() || matches!(dt, DataType::Boolean) => {
            primitive_array_to_vector(col, &mut chunk.flat_vector())?;
        }
        DataType::Utf8 => {
            string_array_to_vector(as_string_array(col), &mut chunk.flat_vector());
        }
        DataType::LargeUtf8 => {
            string_array_to_vector(
                col.as_any()
                    .downcast_ref::<LargeStringArray>()
                    .ok_or_else(|| Box::<dyn std::error::Error>::from("Unable to downcast to LargeStringArray"))?,
                &mut chunk.flat_vector(),
            );
        }
        DataType::Utf8View => {
            string_view_array_to_vector(
                col.as_any()
                    .downcast_ref::<StringViewArray>()
                    .ok_or_else(|| Box::<dyn std::error::Error>::from("Unable to downcast to StringViewArray"))?,
                &mut chunk.flat_vector(),
            );
        }
        DataType::Binary => {
            binary_array_to_vector(as_generic_binary_array(col), &mut chunk.flat_vector());
        }
        DataType::FixedSizeBinary(_) => {
            fixed_size_binary_array_to_vector(col.as_fixed_size_binary(), &mut chunk.flat_vector())?;
        }
        DataType::LargeBinary => {
            large_binary_array_to_vector(
                col.as_any()
                    .downcast_ref::<LargeBinaryArray>()
                    .ok_or_else(|| Box::<dyn std::error::Error>::from("Unable to downcast to LargeBinaryArray"))?,
                &mut chunk.flat_vector(),
            );
        }
        DataType::BinaryView => {
            binary_view_array_to_vector(
                col.as_any()
                    .downcast_ref::<BinaryViewArray>()
                    .ok_or_else(|| Box::<dyn std::error::Error>::from("Unable to downcast to BinaryViewArray"))?,
                &mut chunk.flat_vector(),
            );
        }
        DataType::List(_) => {
            list_array_to_vector(as_list_array(col), &mut chunk.list_vector())?;
        }
        DataType::LargeList(_) => {
            list_array_to_vector(as_large_list_array(col), &mut chunk.list_vector())?;
        }
        DataType::FixedSizeList(_, _) => {
            fixed_size_list_array_to_vector(as_fixed_size_list_array(col), &mut chunk.array_vector())?;
        }
        DataType::Struct(_) => {
            let struct_array = as_struct_array(col);
            let mut struct_vector = chunk.struct_vector();
            struct_array_to_vector(struct_array, &mut struct_vector)?;
        }
        DataType::Map(_, _) => {
            // [`MapArray`] is physically a [`ListArray`] of key values pairs stored as an `entries` [`StructArray`] with 2 child fields.
            let map_array = as_map_array(col);
            let mut out = chunk.list_vector();
            list_like_array_to_vector(
                map_array.entries(),
                map_array.value_offsets(),
                map_array.nulls(),
                &mut out,
            )?;
        }
        dt => {
            return Err(format!(
                "column with data_type {dt} is not supported yet, please file an issue https://github.com/duckdb/duckdb-rs"
            )
            .into());
        }
    }

    Ok(())
}

// Known aliasing hole (#673 follow-up): `duckdb_vector` is a `Copy` raw-pointer
// typedef, so `&mut self` only locks this particular binding — a caller holding
// another copy of the same pointer can still call these accessors and obtain
// aliased wrappers. `WritableVector` is a safe trait, so the obligation is on
// the caller to ensure the underlying vector outlives the wrapper and that no
// other copy is used concurrently. Marking the trait `unsafe` (or dropping the
// raw-pointer impl) would move this into the type system.
impl WritableVector for duckdb_vector {
    fn array_vector(&mut self) -> ArrayVector<'_> {
        unsafe { ArrayVector::from_raw(*self) }
    }

    fn flat_vector(&mut self) -> FlatVector<'_> {
        unsafe { FlatVector::from_raw(*self) }
    }

    fn list_vector(&mut self) -> ListVector<'_> {
        unsafe { ListVector::from_raw(*self) }
    }

    fn struct_vector(&mut self) -> StructVector<'_> {
        unsafe { StructVector::from_raw(*self) }
    }
}

/// Converts a `RecordBatch` to a `DataChunk` in the DuckDB format.
///
/// Arrow decimals require a DuckDB `DECIMAL` with the same scale and at least
/// the source precision. Each vector is checked before writing it.
///
/// # Arguments
///
/// * `batch` - A reference to the `RecordBatch` to be converted to a `DataChunk`.
/// * `chunk` - A mutable reference to the `DataChunk` to store the converted data.
pub fn record_batch_to_duckdb_data_chunk(
    batch: &RecordBatch,
    chunk: &mut DataChunkHandle,
) -> Result<(), Box<dyn std::error::Error>> {
    // Fill the row
    assert_eq!(batch.num_columns(), chunk.num_columns());
    for i in 0..batch.num_columns() {
        let col = batch.column(i);
        write_arrow_array_to_vector(col, &mut DataChunkHandleSlice::new(chunk, i))?;
    }
    chunk.set_len(batch.num_rows());
    Ok(())
}

fn primitive_array_to_flat_vector<T: ArrowPrimitiveType>(array: &PrimitiveArray<T>, out_vector: &mut FlatVector<'_>) {
    // assert!(array.len() <= out_vector.capacity());
    unsafe { out_vector.copy::<T::Native>(array.values()) };
    set_flat_vector_validity(array, out_vector);
}

fn primitive_array_to_flat_vector_cast<T: ArrowPrimitiveType>(
    data_type: DataType,
    array: &dyn Array,
    out_vector: &mut FlatVector<'_>,
) {
    let array = cast(array, &data_type).unwrap_or_else(|_| panic!("array is casted into {data_type}"));
    unsafe { out_vector.copy::<T::Native>(array.as_primitive::<T>().values()) };
    set_flat_vector_validity(&array, out_vector);
}

fn primitive_array_to_vector(array: &dyn Array, out: &mut FlatVector<'_>) -> Result<(), Box<dyn std::error::Error>> {
    match array.data_type() {
        DataType::Boolean => {
            boolean_array_to_vector(as_boolean_array(array), out);
        }
        DataType::UInt8 => {
            primitive_array_to_flat_vector::<UInt8Type>(as_primitive_array(array), out);
        }
        DataType::UInt16 => {
            primitive_array_to_flat_vector::<UInt16Type>(as_primitive_array(array), out);
        }
        DataType::UInt32 => {
            primitive_array_to_flat_vector::<UInt32Type>(as_primitive_array(array), out);
        }
        DataType::UInt64 => {
            primitive_array_to_flat_vector::<UInt64Type>(as_primitive_array(array), out);
        }
        DataType::Int8 => {
            primitive_array_to_flat_vector::<Int8Type>(as_primitive_array(array), out);
        }
        DataType::Int16 => {
            primitive_array_to_flat_vector::<Int16Type>(as_primitive_array(array), out);
        }
        DataType::Int32 => {
            primitive_array_to_flat_vector::<Int32Type>(as_primitive_array(array), out);
        }
        DataType::Int64 => {
            primitive_array_to_flat_vector::<Int64Type>(as_primitive_array(array), out);
        }
        DataType::Float32 => {
            primitive_array_to_flat_vector::<Float32Type>(as_primitive_array(array), out);
        }
        DataType::Float64 => {
            primitive_array_to_flat_vector::<Float64Type>(as_primitive_array(array), out);
        }
        DataType::Decimal32(width, scale) => {
            decimal_array_to_vector::<Decimal32Type>(as_primitive_array(array), out, *width, *scale)?;
        }
        DataType::Decimal64(width, scale) => {
            decimal_array_to_vector::<Decimal64Type>(as_primitive_array(array), out, *width, *scale)?;
        }
        DataType::Decimal128(width, scale) => {
            decimal_array_to_vector::<Decimal128Type>(as_primitive_array(array), out, *width, *scale)?;
        }
        DataType::Interval(_) | DataType::Duration(_) => {
            let array: IntervalMonthDayNanoArray = cast(array, &DataType::Interval(IntervalUnit::MonthDayNano))
                .expect("array is casted into IntervalMonthDayNanoArray")
                .as_primitive::<IntervalMonthDayNanoType>()
                .unary(|a| IntervalMonthDayNanoType::make_value(a.months, a.days, a.nanoseconds / 1000));
            primitive_array_to_flat_vector(&array, out);
        }
        // DuckDB only supports TIMESTAMP_TZ at microsecond precision.
        DataType::Timestamp(_, Some(tz)) => primitive_array_to_flat_vector_cast::<TimestampMicrosecondType>(
            DataType::Timestamp(TimeUnit::Microsecond, Some(tz.clone())),
            array,
            out,
        ),
        DataType::Timestamp(unit, None) => match unit {
            TimeUnit::Second => primitive_array_to_flat_vector::<TimestampSecondType>(as_primitive_array(array), out),
            TimeUnit::Millisecond => {
                primitive_array_to_flat_vector::<TimestampMillisecondType>(as_primitive_array(array), out)
            }
            TimeUnit::Microsecond => {
                primitive_array_to_flat_vector::<TimestampMicrosecondType>(as_primitive_array(array), out)
            }
            TimeUnit::Nanosecond => {
                primitive_array_to_flat_vector::<TimestampNanosecondType>(as_primitive_array(array), out)
            }
        },
        DataType::Date32 => {
            primitive_array_to_flat_vector::<Date32Type>(as_primitive_array(array), out);
        }
        DataType::Date64 => primitive_array_to_flat_vector_cast::<Date32Type>(Date32Type::DATA_TYPE, array, out),
        DataType::Time32(_) => {
            primitive_array_to_flat_vector_cast::<Time64MicrosecondType>(Time64MicrosecondType::DATA_TYPE, array, out)
        }
        DataType::Time64(_) => {
            primitive_array_to_flat_vector_cast::<Time64MicrosecondType>(Time64MicrosecondType::DATA_TYPE, array, out)
        }
        datatype => {
            return Err(format!("Data type \"{datatype}\" not yet supported by Arrow-to-DuckDB conversion").into());
        }
    }
    Ok(())
}

/// Convert Arrow decimal arrays to a DuckDB vector.
fn decimal_array_to_vector<T>(
    array: &PrimitiveArray<T>,
    out: &mut FlatVector<'_>,
    width: u8,
    scale: i8,
) -> Result<(), Box<dyn std::error::Error>>
where
    T: DecimalType,
    T::Native: Into<i128>,
{
    assert!(array.len() <= out.capacity());

    let scale = validate_arrow_decimal_metadata::<T>(width, scale)?;
    let target = out.logical_type();
    let target_id = target.id();
    if target_id != LogicalTypeId::Decimal {
        return Err(format!(
            "Cannot write Arrow {} to DuckDB {target_id:?} (expected DECIMAL)",
            array.data_type()
        )
        .into());
    }
    let (target_width, target_scale) = (target.decimal_width(), target.decimal_scale());
    if scale != target_scale || width > target_width {
        return Err(format!(
            "Cannot write Arrow {} to DuckDB DECIMAL({target_width}, {target_scale}): scale differs or precision is too small",
            array.data_type()
        )
        .into());
    }

    // The destination determines the storage type, but values must still fit the source precision.
    match target_width {
        1..=4 => {
            let out_data = unsafe { out.as_mut_slice() };
            for (i, slot) in out_data.iter_mut().enumerate().take(array.len()) {
                let value = arrow_decimal_value(array, width, scale, i)?;
                *slot = value.to_i16().unwrap();
            }
        }
        5..=9 => {
            let out_data = unsafe { out.as_mut_slice() };
            for (i, slot) in out_data.iter_mut().enumerate().take(array.len()) {
                let value = arrow_decimal_value(array, width, scale, i)?;
                *slot = value.to_i32().unwrap();
            }
        }
        10..=18 => {
            let out_data = unsafe { out.as_mut_slice() };
            for (i, slot) in out_data.iter_mut().enumerate().take(array.len()) {
                let value = arrow_decimal_value(array, width, scale, i)?;
                *slot = value.to_i64().unwrap();
            }
        }
        19..=38 => {
            let out_data = unsafe { out.as_mut_slice() };
            for (i, slot) in out_data.iter_mut().enumerate().take(array.len()) {
                let value = arrow_decimal_value(array, width, scale, i)?;
                *slot = value.to_i128().unwrap();
            }
        }
        _ => return Err(format!("Invalid DuckDB decimal width: {target_width}").into()),
    }

    set_flat_vector_validity(array, out);
    Ok(())
}

fn arrow_decimal_value<T>(
    array: &PrimitiveArray<T>,
    width: u8,
    scale: u8,
    row: usize,
) -> Result<i128, Box<dyn std::error::Error>>
where
    T: DecimalType,
    T::Native: Into<i128>,
{
    if array.is_null(row) {
        // Placeholder only; decimal_array_to_vector applies the validity mask.
        return Ok(0);
    }

    let value: i128 = array.value(row).into();
    Decimal::new(width, scale, value).map_err(|err| format!("invalid Arrow decimal value at row {row}: {err}"))?;
    Ok(value)
}

/// Convert Arrow [BooleanArray] to a duckdb vector.
fn boolean_array_to_vector(array: &BooleanArray, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());

    for i in 0..array.len() {
        (unsafe { out.as_mut_slice() })[i] = array.value(i);
    }
    set_flat_vector_validity(array, out);
}

fn string_array_to_vector<O: OffsetSizeTrait>(array: &GenericStringArray<O>, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());
    set_flat_vector_validity(array, out);

    // TODO: zero copy assignment
    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
}

fn string_view_array_to_vector(array: &StringViewArray, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());
    set_flat_vector_validity(array, out);

    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
}

fn binary_array_to_vector(array: &BinaryArray, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());
    set_flat_vector_validity(array, out);

    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
}

fn binary_view_array_to_vector(array: &BinaryViewArray, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());
    set_flat_vector_validity(array, out);

    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
}

fn fixed_size_binary_array_to_vector(
    array: &FixedSizeBinaryArray,
    out: &mut FlatVector<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    assert!(array.len() <= out.capacity());

    if out.logical_type().id() == LogicalTypeId::Uuid {
        return uuid_array_to_vector(array, out);
    }

    set_flat_vector_validity(array, out);
    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
    Ok(())
}

fn uuid_array_to_vector(
    array: &FixedSizeBinaryArray,
    out: &mut FlatVector<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    if array.value_length() != UUID_BYTE_WIDTH {
        return Err(invalid_uuid_storage_error(&DataType::FixedSizeBinary(
            array.value_length(),
        )));
    }

    let out_data = unsafe { out.as_mut_slice_with_len::<i128>(array.len()) };
    for (i, slot) in out_data.iter_mut().enumerate() {
        let bytes: [u8; UUID_BYTE_WIDTH as usize] = array
            .value(i)
            .try_into()
            .expect("FixedSizeBinary value length was validated for UUID");
        // DuckDB stores UUIDs as HUGEINT with the MSB flipped so they
        // sort correctly as signed i128.
        *slot = i128::from_be_bytes(bytes) ^ i128::MIN;
    }
    set_flat_vector_validity(array, out);
    Ok(())
}

fn large_binary_array_to_vector(array: &LargeBinaryArray, out: &mut FlatVector<'_>) {
    assert!(array.len() <= out.capacity());
    set_flat_vector_validity(array, out);

    for i in 0..array.len() {
        let s = array.value(i);
        out.insert(i, s);
    }
}

fn list_array_to_vector<O: OffsetSizeTrait + AsPrimitive<usize>>(
    array: &GenericListArray<O>,
    out: &mut ListVector<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    let value_array = array.values();
    list_like_array_to_vector(value_array.as_ref(), array.value_offsets(), array.nulls(), out)
}

fn list_like_array_to_vector<O: Copy + AsPrimitive<usize>>(
    values: &dyn Array,
    offsets: &[O],
    nulls: Option<&NullBuffer>,
    out: &mut ListVector<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    debug_assert!(!offsets.is_empty());
    if let Some(nulls) = nulls {
        debug_assert_eq!(offsets.len(), nulls.len() + 1);
    }

    let mut child = ChildVector::of_list(out, values.len())?;
    child.write(values)?;

    for (i, window) in offsets.windows(2).enumerate() {
        let offset = window[0].as_();
        out.set_entry(i, offset, window[1].as_() - offset);
    }
    set_validity(out, offsets.len() - 1, nulls);

    Ok(())
}

fn fixed_size_list_array_to_vector(
    array: &FixedSizeListArray,
    out: &mut ArrayVector<'_>,
) -> Result<(), Box<dyn std::error::Error>> {
    let value_array = array.values();
    // arrow-rs normalizes FixedSizeListArray slices by slicing the child
    // values array, so this is already the exact row count * fixed width span.
    debug_assert_eq!(value_array.len(), array.len() * array.value_length() as usize);
    let mut child = ChildVector::of_array(out, value_array.len());
    child.write(value_array.as_ref())?;

    set_validity(out, array.len(), array.nulls());

    Ok(())
}

/// Force downcast of an [`Array`], such as an `ArrayRef`, to
/// [`FixedSizeListArray`], panic'ing on failure.
fn as_fixed_size_list_array(arr: &dyn Array) -> &FixedSizeListArray {
    arr.as_any().downcast_ref::<FixedSizeListArray>().unwrap()
}

fn struct_array_to_vector(array: &StructArray, out: &mut StructVector<'_>) -> Result<(), Box<dyn std::error::Error>> {
    // DuckDB can expose struct fields directly, so NULL struct rows must also be NULL in every child.
    let parent_is_null = array
        .nulls()
        .filter(|nulls| nulls.null_count() > 0)
        .map(|nulls| BooleanArray::new(!nulls.inner(), None));
    for i in 0..array.num_columns() {
        let column = array.column(i);
        let mut child = ChildVector::of_struct(out, i, array.len());
        if let Some(parent_is_null) = &parent_is_null {
            let masked = nullif(column.as_ref(), parent_is_null)?;
            child.write(masked.as_ref())?;
        } else {
            child.write(column.as_ref())?;
        }
    }
    set_validity(out, array.len(), array.nulls());
    Ok(())
}

// Apply this before string and binary inserts so DuckDB can flag invalid UTF-8 as NULL.
fn set_flat_vector_validity(array: &dyn Array, out: &mut FlatVector<'_>) {
    set_validity(out, array.len(), array.nulls());
}

// DuckDB and Arrow both store validity as LSB-first u64 words, so whole words are copied.
fn set_validity(out: &mut impl Validity, len: usize, nulls: Option<&NullBuffer>) {
    if let Some(nulls) = nulls {
        assert_eq!(nulls.len(), len, "null buffer length does not match row count");
    }
    let nulls = nulls.filter(|nulls| nulls.null_count() > 0);
    if len == 0 || (nulls.is_none() && out.validity().is_none()) {
        return;
    }

    // SAFETY: callers write values for rows `0..len` before DuckDB reads the vector.
    let words = unsafe { out.validity_mut() };
    let (full, tail) = (len / 64, len % 64);
    let tail_bits = match nulls {
        Some(nulls) => {
            let chunks = nulls.inner().bit_chunks();
            words[..full]
                .iter_mut()
                .zip(chunks.iter())
                .for_each(|(word, bits)| *word = bits);
            chunks.remainder_bits()
        }
        None => {
            words[..full].fill(u64::MAX);
            u64::MAX
        }
    };
    if tail > 0 {
        let mask = (1u64 << tail) - 1;
        words[full] = (words[full] & !mask) | (tail_bits & mask);
    }
}
