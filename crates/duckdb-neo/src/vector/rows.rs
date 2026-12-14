//! Row readers and writers that prepare nested vectors once, so they compose: a [`ListWriter`](super::ListWriter)
//! of a derived struct writes its elements through the struct's own writer.

use std::ptr::NonNull;

use super::{
    NativeElement, ReadableNativeElement, Vector, VectorReader, VectorWriter, WritableNativeElement, out_of_bounds,
};
use crate::{Result, ffi};

/// Reads the rows of one vector, with the readers of any children prepared up front.
pub trait RowReader {
    /// One non-NULL row.
    type Item<'r>
    where
        Self: 'r;

    /// Return the number of rows.
    fn len(&self) -> usize;

    /// Return whether there are no rows.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return whether a row is SQL NULL. Out-of-range rows are errors.
    fn is_null(&self, row: usize) -> Result<bool>;

    /// Return a row, or `None` for SQL NULL. Out-of-range rows are errors.
    #[inline]
    fn get(&self, row: usize) -> Result<Option<Self::Item<'_>>> {
        if row >= self.len() {
            return Err(out_of_bounds(row, self.len()));
        }
        // SAFETY: the row is in bounds.
        Ok(unsafe { self.get_unchecked(row) })
    }

    /// # Safety
    /// `row` must be less than [`Self::len`].
    #[doc(hidden)]
    unsafe fn get_unchecked(&self, row: usize) -> Option<Self::Item<'_>>;

    /// Call `f` on every row in order, with `None` for SQL NULL; leaf readers override it with a faster loop.
    #[doc(hidden)]
    #[inline(always)]
    fn try_for_each_row<'r>(&'r self, mut f: impl FnMut(usize, Option<Self::Item<'r>>) -> Result<()>) -> Result<()>
    where
        Self: Sized,
    {
        for row in 0..self.len() {
            // SAFETY: the row is in bounds.
            f(row, unsafe { self.get_unchecked(row) })?;
        }
        Ok(())
    }

    /// The validity mask of a flat leaf reader, null without one, or `None` for any other reader; rows of
    /// a flat leaf reader read through [`Self::get_valid_unchecked`] when the mask marks them valid.
    #[doc(hidden)]
    #[inline(always)]
    fn flat_validity(&self) -> Option<*const u64> {
        None
    }

    /// Read a row that [`Self::flat_validity`] marks valid.
    ///
    /// # Safety
    /// `flat_validity` must have returned `Some`, `row` must be less than [`Self::len`], and the mask,
    /// if any, must mark the row valid.
    #[doc(hidden)]
    #[inline(always)]
    unsafe fn get_valid_unchecked(&self, row: usize) -> Self::Item<'_> {
        // SAFETY: only flat leaf readers return `Some` from `flat_validity`, and override this.
        unsafe { self.get_unchecked(row).unwrap_unchecked() }
    }

    /// A copy of this reader, for loops that keep it in registers while writing elsewhere; leaf readers
    /// copy themselves.
    #[doc(hidden)]
    #[inline(always)]
    fn duplicate(&self) -> Option<Self>
    where
        Self: Sized,
    {
        None
    }

    /// Iterate over the rows; `None` items are SQL NULL.
    fn iter(&self) -> RowIter<'_, Self>
    where
        Self: Sized,
    {
        RowIter {
            reader: self,
            rows: 0..self.len(),
        }
    }
}

/// Iterates over the rows of a [`RowReader`].
#[derive(Debug)]
pub struct RowIter<'r, R> {
    reader: &'r R,
    rows: std::ops::Range<usize>,
}

impl<'r, R: RowReader> Iterator for RowIter<'r, R> {
    type Item = Option<R::Item<'r>>;

    #[inline(always)]
    fn next(&mut self) -> Option<Self::Item> {
        let row = self.rows.next()?;
        // SAFETY: the range only yields rows of the reader.
        Some(unsafe { self.reader.get_unchecked(row) })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.rows.size_hint()
    }
}

impl<R: RowReader> ExactSizeIterator for RowIter<'_, R> {}

impl<R: RowReader> std::iter::FusedIterator for RowIter<'_, R> {}

/// Writes the rows of one vector, with the writers of any children prepared up front.
pub trait RowWriter {
    /// The borrowed input for one non-NULL row.
    type Value: ?Sized;

    /// Return the number of rows.
    fn len(&self) -> usize;

    /// Return whether there are no rows.
    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Write a non-NULL row.
    fn set(&mut self, row: usize, value: &Self::Value) -> Result<()>;

    /// Make a row SQL NULL, along with the descendants DuckDB requires to be NULL.
    fn set_null(&mut self, row: usize) -> Result<()>;

    /// [`Self::set`] without checking `row`; leaf writers skip the check.
    ///
    /// # Safety
    /// `row` must be less than [`Self::len`].
    #[doc(hidden)]
    #[inline(always)]
    unsafe fn set_unchecked(&mut self, row: usize, value: &Self::Value) -> Result<()> {
        self.set(row, value)
    }

    /// [`Self::set_null`] without checking `row`; leaf writers skip the check.
    ///
    /// # Safety
    /// `row` must be less than [`Self::len`].
    #[doc(hidden)]
    #[inline(always)]
    unsafe fn set_null_unchecked(&mut self, row: usize) -> Result<()> {
        self.set_null(row)
    }

    /// Write a row; `None` writes SQL NULL.
    #[inline]
    fn set_option(&mut self, row: usize, value: Option<&Self::Value>) -> Result<()> {
        match value {
            Some(value) => self.set(row, value),
            None => self.set_null(row),
        }
    }

    /// Resize the rows like [`Vector::set_size`], keeping the writer and its children usable.
    ///
    /// # Safety
    /// The rows must not be fixed by a parent, as `STRUCT` fields, `ARRAY` elements and `UNION`
    /// members are, and shrinking must keep every row a parent's `LIST` or `MAP` entry references.
    #[doc(hidden)]
    unsafe fn resize_rows(&mut self, len: usize) -> Result<()>;

    /// Reacquire buffers after an ancestor resized or rewrote this writer's vector.
    #[doc(hidden)]
    fn refresh(&mut self) -> Result<()>;
}

/// Element types with a [`RowReader`], e.g. a [`ListReader`](super::ListReader) for `LIST`.
pub trait WithReader: NativeElement {
    /// The reader for vectors of this type.
    type Reader<'a>: RowReader
    where
        Self: 'a;

    /// Prepare a reader for `vector`.
    fn row_reader<'a>(vector: &'a Vector<'a, Self>) -> Result<Self::Reader<'a>>;

    /// Prepare a reader for `vector` from its current view; leaf readers spare asking DuckDB for it again.
    ///
    /// # Safety
    /// `view` must be the current view of `vector`, whose storage is not [`StorageKind::Other`](super::StorageKind::Other).
    #[doc(hidden)]
    #[inline(always)]
    unsafe fn row_reader_from_view<'a>(
        vector: &'a Vector<'a, Self>,
        view: ffi::duckdb_v2_vector_view,
    ) -> Result<Self::Reader<'a>> {
        let _ = view;
        Self::row_reader(vector)
    }
}

/// Element types with a [`RowWriter`], e.g. a [`ListWriter`](super::ListWriter) for `LIST`.
///
/// # Safety
/// The writer must keep every row it writes valid for the logical type that `validate` accepted.
pub unsafe trait WithWriter: NativeElement {
    /// The writer for vectors of this type.
    type Writer<'w>: RowWriter
    where
        Self: 'w;

    /// Prepare a writer for `vector`.
    ///
    /// # Safety
    /// `vector` must be writable output validated as `Self`, exclusively borrowed for `'w`, and its
    /// wrapper must outlive the writer.
    #[doc(hidden)]
    unsafe fn row_writer<'w>(vector: NonNull<Vector<'w, Self>>) -> Result<Self::Writer<'w>>;

    /// Prepare a writer whose `LIST` and `MAP` rows, at any depth, append after the elements already in
    /// their children, growing them as needed, so earlier rows keep theirs.
    ///
    /// # Safety
    /// As for [`Self::row_writer`].
    #[doc(hidden)]
    unsafe fn row_writer_appending<'w>(vector: NonNull<Vector<'w, Self>>) -> Result<Self::Writer<'w>> {
        // SAFETY: the caller upholds the borrow contract.
        unsafe { Self::row_writer(vector) }
    }

    /// Prepare a writer from the vector's current view; leaf writers spare asking DuckDB for it again.
    ///
    /// # Safety
    /// As for [`Self::row_writer`]; the vector must also be flat, and `view` its current view.
    #[doc(hidden)]
    unsafe fn row_writer_from_view<'w>(
        vector: NonNull<Vector<'w, Self>>,
        view: ffi::duckdb_v2_vector_view,
    ) -> Result<Self::Writer<'w>> {
        let _ = view;
        // SAFETY: the caller upholds the borrow contract.
        unsafe { Self::row_writer(vector) }
    }
}

impl<T: WithReader> Vector<'_, T> {
    /// Prepare the [`WithReader::Reader`] of this vector, e.g. a [`ListReader`](super::ListReader).
    pub fn row_reader(&self) -> Result<T::Reader<'_>> {
        T::row_reader(self)
    }
}

impl<T: WithWriter> Vector<'_, T> {
    /// Prepare the [`WithWriter::Writer`] of this vector, e.g. a [`ListWriter`](super::ListWriter).
    pub fn row_writer(&mut self) -> Result<T::Writer<'_>> {
        // SAFETY: the exclusive borrow covers the writer, and validation checked the type.
        unsafe { T::row_writer(NonNull::from(self).cast()) }
    }
}

impl<'a, T: ReadableNativeElement + 'a> RowReader for VectorReader<'a, T> {
    type Item<'r>
        = T::Ref<'a>
    where
        Self: 'r;

    #[inline]
    fn len(&self) -> usize {
        VectorReader::len(self)
    }

    #[inline]
    fn is_null(&self, row: usize) -> Result<bool> {
        VectorReader::is_null(self, row)
    }

    #[inline(always)]
    unsafe fn get_unchecked(&self, row: usize) -> Option<Self::Item<'_>> {
        // SAFETY: the caller guarantees bounds.
        unsafe { VectorReader::get_unchecked(self, row) }
    }

    #[inline(always)]
    fn try_for_each_row<'r>(&'r self, f: impl FnMut(usize, Option<Self::Item<'r>>) -> Result<()>) -> Result<()> {
        self.for_each_row(f)
    }

    #[inline(always)]
    fn duplicate(&self) -> Option<Self> {
        Some(self.clone())
    }

    #[inline(always)]
    fn flat_validity(&self) -> Option<*const u64> {
        self.flat_validity_mask()
    }

    #[inline(always)]
    unsafe fn get_valid_unchecked(&self, row: usize) -> Self::Item<'_> {
        // SAFETY: the caller guarantees a valid row of flat storage.
        unsafe { self.get_valid_flat_unchecked(row) }
    }
}

impl<T: WritableNativeElement> RowWriter for VectorWriter<'_, T> {
    type Value = T::Write;

    #[inline]
    fn len(&self) -> usize {
        VectorWriter::len(self)
    }

    #[inline(always)]
    fn set(&mut self, row: usize, value: &T::Write) -> Result<()> {
        VectorWriter::set(self, row, value)
    }

    #[inline(always)]
    fn set_null(&mut self, row: usize) -> Result<()> {
        VectorWriter::set_null(self, row)
    }

    #[inline(always)]
    fn set_option(&mut self, row: usize, value: Option<&T::Write>) -> Result<()> {
        VectorWriter::set_option(self, row, value)
    }

    #[inline(always)]
    unsafe fn set_unchecked(&mut self, row: usize, value: &T::Write) -> Result<()> {
        // SAFETY: the caller guarantees bounds.
        unsafe { VectorWriter::set_unchecked(self, row, value) }
    }

    #[inline(always)]
    unsafe fn set_null_unchecked(&mut self, row: usize) -> Result<()> {
        // SAFETY: the caller guarantees bounds.
        unsafe { VectorWriter::set_null_unchecked(self, row) }
    }

    unsafe fn resize_rows(&mut self, len: usize) -> Result<()> {
        self.resize(len)
    }

    fn refresh(&mut self) -> Result<()> {
        self.refresh_all()
    }
}

macro_rules! leaf_rows {
    ($([$($generics:tt)*] $type:ty $(where [$($bounds:tt)+])?),* $(,)?) => {$(
        impl<$($generics)*> WithReader for $type $(where $($bounds)+)? {
            type Reader<'a>
                = VectorReader<'a, Self>
            where
                Self: 'a;

            fn row_reader<'a>(vector: &'a Vector<'a, Self>) -> Result<Self::Reader<'a>> {
                vector.reader()
            }

            #[inline(always)]
            unsafe fn row_reader_from_view<'a>(
                vector: &'a Vector<'a, Self>,
                view: $crate::ffi::duckdb_v2_vector_view,
            ) -> Result<Self::Reader<'a>> {
                if vector.storage_kind() == super::StorageKind::Other {
                    return Err(super::other_not_readable());
                }
                // SAFETY: the caller guarantees the view is current.
                Ok(unsafe { VectorReader::from_view(vector, view) })
            }
        }

        // SAFETY: the vector writer only writes values of its validated type.
        unsafe impl<$($generics)*> WithWriter for $type $(where $($bounds)+)? {
            type Writer<'w>
                = VectorWriter<'w, Self>
            where
                Self: 'w;

            unsafe fn row_writer<'w>(vector: NonNull<Vector<'w, Self>>) -> Result<Self::Writer<'w>> {
                // SAFETY: the caller upholds the borrow contract.
                unsafe { VectorWriter::from_raw(vector) }
            }

            #[inline(always)]
            unsafe fn row_writer_from_view<'w>(
                mut vector: NonNull<Vector<'w, Self>>,
                view: $crate::ffi::duckdb_v2_vector_view,
            ) -> Result<Self::Writer<'w>> {
                // SAFETY: the caller upholds the borrow contract, and guarantees flat output and a current view.
                unsafe { Ok(VectorWriter::from_view(vector.as_mut(), view)) }
            }
        }
    )*};
}

use crate::types::*;

leaf_rows!(
    [] bool, [] i8, [] i16, [] i32, [] i64, [] u8, [] u16, [] u32, [] u64, [] f32, [] f64,
    [] HugeInt, [] UHugeInt,
    [] String, [] UncheckedString, [] Varchar, [] BlobValue, [] BitValue, ['s] &'s str,
    [] BigNum, [] BigNumValue,
    [] ShortDecimal, [] WordDecimal, [] LongDecimal, [] HugeDecimal,
    [const WIDTH: u8, const SCALE: u8] Decimal<WIDTH, SCALE> where [Width<WIDTH>: DecimalWidth],
    [] DateValue, [] TimeValue, [] TimeNsValue, [] TimeTzValue, [] TimestampValue, [] TimestampSecValue,
    [] TimestampMsValue, [] TimestampNsValue, [] TimestampTzValue, [] TimestampTzNsValue, [] IntervalValue,
    [] UuidValueRaw, [] Variant, [T: EnumStorage] EnumIndex<T>, [] Struct,
);

#[cfg(feature = "uuid")]
leaf_rows!([] uuid::Uuid);

#[cfg(feature = "rust_decimal")]
leaf_rows!([] rust_decimal::Decimal);
