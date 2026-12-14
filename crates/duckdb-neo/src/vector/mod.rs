//! A generic, type-inferred DuckDB vector API.
//!
//! # Motivation
//!
//! DuckDB does not have a single physical vector layout. A vector's storage
//! *kind* (`duckdb_v2_vector_type`) can be:
//!
//! * `FLAT`       — one physical slot per logical row (the "normal" layout).
//! * `CONSTANT`   — a single physical value that applies to every row.
//! * `DICTIONARY` — a child vector plus a selection vector mapping each logical row to a child index.
//! * `OTHER`      — FSST / SEQUENCE / SHREDDED; must be `flatten`-ed first.
//!
//! Reading correctly therefore means honouring the *selection vector* returned
//! by `duckdb_v2_vector_get_view`: logical row `i` reads physical slot `sel[i]`
//! (or `0` for `CONSTANT`), not `data[i]`.
//!
//! # Approach
//!
//! [`Vector`] carries only its chunk lifetime and logical element type. Storage
//! representation and writability remain runtime properties reported by DuckDB.
//!
//! A column returned by [`crate::data_chunk::DataChunk::get_vector_at`] is
//! narrowed to its logical type before reading:
//!
//! ```
//! # use duckdb_neo::{environment::{Environment, StorageLocation}, Parameters};
//! # fn main() -> duckdb_neo::Result<()> {
//! # let env = Environment::new()?;
//! # let conn = env.open(StorageLocation::InMemory)?.connect()?;
//! # let mut result = conn.query("SELECT 1::INTEGER", Parameters::None)?;
//! # let chunk = result.next_chunk()?.expect("one result chunk");
//! let vector = chunk.get_vector_at::<i32>(0)?;
//! let reader = vector.reader()?;
//! for value in reader.iter() {
//!     assert_eq!(value, Some(&1));
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Element types plug in through [`NativeElement`]: a [`VectorReader`] and [`VectorWriter`]
//! read and write a vector's own slots, e.g. scalar references or a `LIST` row's
//! [`ListIndex`](crate::types::ListIndex). Nested rows are read and written through
//! [`WithReader`] and [`WithWriter`], whose readers and writers, such as [`ListReader`] and
//! [`ListWriter`], prepare their children once and compose for nested types.

use std::{cell::OnceCell, marker::PhantomData};

use crate::builder_helpers::ffi_enum_redeclaration;
use crate::error::DuckDBError;
use crate::raw::RawExt;
#[cfg(feature = "rust_decimal")]
use crate::types::DecimalSignature;
use crate::{
    Result, check_api_call,
    connection::HasFactory,
    data_chunk::{ChildrenMut, VectorCollection},
    error::Error,
    ffi,
    logical_type::{LogicalType, LogicalTypeID},
    value::Value,
};

mod element;
use duckdb_loadable_macros::AsRaw;
pub use element::*;

ffi_enum_redeclaration! {
    pub enum StorageKind: u8 <- ffi::DUCKDB_V2_VECTOR_TYPE {
    /// One physical slot per row.
    Flat = DUCKDB_V2_VECTOR_TYPE_FLAT,
    /// One physical slot shared by every row.
    Constant = DUCKDB_V2_VECTOR_TYPE_CONSTANT,
    /// A selection vector maps rows into a child vector.
    Dictionary = DUCKDB_V2_VECTOR_TYPE_DICTIONARY,
    /// FSST / SEQUENCE / SHREDDED — must be flattened before reading.
    Other = DUCKDB_V2_VECTOR_TYPE_OTHER,
    }
}

pub use crate::{arena::Arena, bytes::DuckDBBytes};

mod array_writer;
mod child;
mod combined;
mod init;
mod list_writer;
mod map_writer;
mod nested_reader;
mod reader;
mod rows;
mod target;
mod union_writer;
mod writer;

pub use array_writer::ArrayWriter;
pub use child::ChildVector;
pub use list_writer::ListWriter;
pub use map_writer::MapWriter;
pub use nested_reader::{ArrayReader, Elements, Entries, ListReader, MapReader};
pub use union_writer::{
    UnionMember, UnionMemberReader, UnionMemberWriter, UnionMembers, UnionReader, UnionReaders, UnionWriter,
    UnionWriters,
};

#[doc(hidden)]
pub use combined::VectorReaderTuple;
pub use combined::{CombinedVectorIterator, EnumeratedCombinedVectorIterator};
pub use reader::{EnumeratedVectorReaderIter, Selection, VectorReader, VectorReaderIter};
pub use rows::{RowIter, RowReader, RowWriter, WithReader, WithWriter};
pub use target::RowTarget;
pub use writer::VectorWriter;

/// The length of DuckDB's shared constant-vector selection, `STANDARD_VECTOR_SIZE`.
pub const CONSTANT_SELECTION_LEN: usize = 2048;

/// How a [`Vector`] wrapper may touch the underlying DuckDB vector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Access {
    /// Other wrappers of the same vector may exist, so its state must not change.
    Shared,
    /// The only wrapper; may reshape the vector (e.g. flatten) but not write rows.
    Exclusive,
    /// The only wrapper of writable output.
    Writable,
}

impl Access {
    /// Downgrade writable access for storage other than flat, whose buffers cannot hold every row.
    pub(crate) fn for_kind(self, kind: StorageKind) -> Self {
        match (self, kind) {
            (Self::Writable, StorageKind::Flat) | (Self::Shared | Self::Exclusive, _) => self,
            (Self::Writable, _) => Self::Exclusive,
        }
    }
}

/// Logical type details fetched once, for the only types that have them.
#[derive(Debug, Clone, Copy)]
enum TypeDetails {
    #[cfg(feature = "rust_decimal")]
    Decimal(DecimalSignature),
    /// The size of an `ENUM` dictionary, which DuckDB indexes with at most 32 bits.
    Enum(u32),
}

/// A typed view of a DuckDB vector borrowed from its owning data chunk.
///
/// Storage representation and writability are runtime properties. Casting only
/// changes the logical element type and preserves the chunk lifetime.
/// Read rows through [`Self::reader`] and write them through [`Self::writer`].
///
/// ```compile_fail,E0599
/// use duckdb_neo::vector::Vector;
///
/// fn read(vector: &Vector<'_, i32>) {
///     let _ = vector.get(0);
/// }
/// ```
///
/// ```compile_fail,E0599
/// use duckdb_neo::vector::Vector;
///
/// fn write(vector: &mut Vector<'_, i32>) {
///     let _ = vector.write(0, Some(42));
/// }
/// ```
#[repr(C)]
#[derive(Debug, AsRaw)]
pub struct Vector<'a, T: NativeElement> {
    // Ordered without padding and with boxed children: callbacks move a wrapper per argument.
    pub(crate) handle: ffi::duckdb_v2_vector_handle,
    pub(crate) access: Access,
    kind: StorageKind,
    /// The logical type id a callback knows for this vector, which spares validation the logical type.
    type_id: Option<LogicalTypeID>,
    details: OnceCell<TypeDetails>,
    /// Fetched on first use: untyped vectors often never need it.
    logical_type: OnceCell<LogicalType>,
    len: usize,
    heap: Option<Arena>,
    /// Child vectors, loaded with the wrapper for types with [`NativeElement::HAS_CHILDREN`] and
    /// otherwise on first access; empty for vectors without children.
    children: OnceCell<Box<VectorCollection>>,
    _chunk: PhantomData<&'a ()>,
    _type: PhantomData<T>,
}

impl<'a, T: NativeElement> Vector<'a, T> {
    /// The handle must remain valid for the lifetime of the owning chunk.
    #[inline(always)]
    pub(crate) fn from_handle(handle: &ffi::duckdb_v2_vector_handle, access: Access) -> Result<Self> {
        // SAFETY: nothing is assumed about the vector.
        unsafe { Self::from_known_handle(handle, access, None, None) }
    }

    /// As [`Self::from_handle`], trusting the row count and logical type id a callback already knows.
    ///
    /// # Safety
    /// The vector must hold `len` rows and have logical type id `type_id`, when given.
    #[inline(always)]
    pub(crate) unsafe fn from_known_handle(
        handle: &ffi::duckdb_v2_vector_handle,
        access: Access,
        len: Option<usize>,
        type_id: Option<LogicalTypeID>,
    ) -> Result<Self> {
        let len = match len {
            Some(len) => len,
            None => vector_len(*handle)?,
        };
        let kind = storage_kind(*handle)?;
        let access = access.for_kind(kind);

        let children = match T::HAS_CHILDREN {
            true => OnceCell::from(Box::new(child_collection(*handle, access)?)),
            false => OnceCell::new(),
        };
        let vector = Self {
            handle: *handle,
            logical_type: OnceCell::new(),
            kind,
            type_id,
            len,
            access,
            heap: None,
            children,
            details: OnceCell::new(),
            _chunk: PhantomData,
            _type: PhantomData,
        };
        vector.validate_as::<T>()?;
        Ok(vector)
    }
}

impl<'a, T: NativeElement> Vector<'a, T> {
    /// Wrap a vector already validated as `T`, without asking DuckDB anything; children load on first access.
    ///
    /// # Safety
    /// The vector must have storage `kind`, hold `len` rows and have a logical type `T` accepts.
    #[inline(always)]
    pub(crate) unsafe fn from_validated_handle(
        handle: ffi::duckdb_v2_vector_handle,
        access: Access,
        kind: StorageKind,
        len: usize,
    ) -> Self {
        Self {
            handle,
            logical_type: OnceCell::new(),
            kind,
            type_id: None,
            len,
            access: access.for_kind(kind),
            heap: None,
            children: OnceCell::new(),
            details: OnceCell::new(),
            _chunk: PhantomData,
            _type: PhantomData,
        }
    }
}

impl<'a> Vector<'a, Unknown> {
    /// Validate and attach a logical element type.
    #[inline]
    pub fn cast<T: NativeElement>(self) -> Result<Vector<'a, T>> {
        self.validate_as::<T>()?;
        Ok(self.cast_unchecked())
    }

    /// Validate and attach a logical element type to a borrowed vector.
    pub fn cast_ref<T: NativeElement>(&self) -> Result<&Vector<'a, T>> {
        self.validate_as::<T>()?;
        // SAFETY: T was validated above.
        Ok(unsafe { self.cast_ref_unchecked() })
    }

    /// # Safety
    /// This vector must have been validated as `T`.
    pub(crate) unsafe fn cast_ref_unchecked<T: NativeElement>(&self) -> &Vector<'a, T> {
        // SAFETY: Both repr(C) wrappers differ only in markers.
        unsafe { &*(self as *const Vector<'a, Unknown> as *const Vector<'a, T>) }
    }
}

impl<'a, T: NativeElement> Vector<'a, T> {
    /// Return the number of logical rows.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Return whether the vector contains no rows.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Return the vector's runtime storage representation.
    pub fn storage_kind(&self) -> StorageKind {
        self.kind
    }

    /// Return the vector's logical type, fetched from DuckDB on first use.
    pub fn logical_type(&self) -> &LogicalType {
        self.logical_type.get_or_init(|| {
            check_api_call!(ffi::duckdb_v2_vector_get_logical_type, self.handle, RET)
                .map(LogicalType::from_handle)
                .expect("DuckDB reports the logical type of every live vector")
        })
    }

    /// Return whether this vector is writable output that was borrowed mutably.
    pub fn is_writable(&self) -> bool {
        self.access == Access::Writable
    }

    /// Drop the cached arena after a state change, e.g. set_size, and refresh the children in place.
    ///
    /// DuckDB keeps child vectors when it resizes or writes their parent, so child wrappers, and writers
    /// pointing to them, stay valid; only their sizes and buffers change.
    fn refresh_buffers(&mut self) -> Result<()> {
        self.heap = None;
        if let Some(children) = self.children.get_mut() {
            children.refresh_cached()?;
        }
        Ok(())
    }

    /// Re-read this child's size and drop its buffers after its parent changed.
    pub(crate) fn refresh_from_handle(&mut self) -> Result<()> {
        self.len = vector_len(self.handle)?;
        self.refresh_buffers()
    }

    /// Replace the row count of a vector whose handle does not carry it, e.g. a flattened argument.
    ///
    /// # Safety
    /// The vector's storage must hold `len` initialized rows.
    pub(crate) unsafe fn with_len_unchecked(mut self, len: usize) -> Self {
        self.len = len;
        self
    }

    #[inline]
    pub(crate) fn cast_unchecked<U: NativeElement>(self) -> Vector<'a, U> {
        Vector {
            handle: self.handle,
            logical_type: self.logical_type,
            kind: self.kind,
            type_id: self.type_id,
            len: self.len,
            access: self.access,
            heap: self.heap,
            children: self.children,
            details: self.details,
            _chunk: self._chunk,
            _type: PhantomData,
        }
    }

    /// Replace this vector with every row of `source` cast to this vector's type, like SQL `CAST`.
    ///
    /// Fails if any row does not convert. The cast uses the cast functions and settings of `link`.
    ///
    /// # Safety
    /// The cast can leave this vector sharing storage with `source`, e.g. for same-type or
    /// reinterpreting casts. Neither may be written or resized, through any wrapper, while the other is read.
    pub unsafe fn cast_rows<T2: NativeElement, C: HasFactory>(self, source: &Vector<'_, T2>, link: &C) -> Result<()> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        let result = check_api_call!(
            ffi::duckdb_v2_vector_cast,
            link.factory()?.raw(),
            source.handle,
            self.handle,
            ffi::DUCKDB_V2_CAST_MODE::DUCKDB_V2_CAST_MODE_NORMAL,
            RET,
            std::ptr::null_mut()
        );
        result.map(|_converted| ())
    }

    /// Replace this vector with every row of `source` cast to this vector's type, like SQL `TRY_CAST`.
    ///
    /// Rows that do not convert become `NULL`, and the cast still succeeds. When any row did
    /// not convert, returns the conversion error of one such row.
    ///
    /// # Safety
    /// As for [`Self::cast_rows`].
    pub unsafe fn try_cast_rows<T2: NativeElement, C: HasFactory>(
        self,
        source: &Vector<'_, T2>,
        link: &C,
    ) -> Result<Option<Error>> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        let mut cast_err = std::ptr::null_mut();

        let result = check_api_call!(
            ffi::duckdb_v2_vector_cast,
            link.factory()?.raw(),
            source.handle,
            self.handle,
            ffi::DUCKDB_V2_CAST_MODE::DUCKDB_V2_CAST_MODE_TRY,
            RET,
            &raw mut cast_err
        )?;

        if cast_err.is_null() && result {
            Ok(None)
        } else {
            let error = unsafe { Error::from_code_and_handle(DuckDBError::TypeConversion.into(), &mut cast_err) };
            Ok(Some(error))
        }
    }

    #[cfg(feature = "rust_decimal")]
    pub(crate) fn decimal_signature(&self) -> Result<DecimalSignature> {
        if let Some(TypeDetails::Decimal(signature)) = self.details.get() {
            return Ok(*signature);
        }
        let signature = DecimalSignature::from_logical_type(self.logical_type())?;
        let _ = self.details.set(TypeDetails::Decimal(signature));
        Ok(signature)
    }

    /// Return the number of entries in an `ENUM` vector's dictionary, fetched once.
    pub(crate) fn enum_size(&self) -> Result<usize> {
        if let Some(TypeDetails::Enum(size)) = self.details.get() {
            return Ok(*size as usize);
        }
        let size = self.logical_type().param_count()?;
        if let Ok(cached) = u32::try_from(size) {
            let _ = self.details.set(TypeDetails::Enum(cached));
        }
        Ok(size)
    }

    /// Return the size of the first child of a `LIST` or `MAP`.
    pub(crate) fn list_child_len(&self) -> Result<usize> {
        Ok(self
            .children()
            .expect("validated LIST and MAP vectors have a child")
            .get_untyped_vector_at(0)?
            .len())
    }

    /// Resize the first child of a `LIST` or `MAP`, refusing to cut the elements of a valid row.
    pub(crate) fn resize_list_child(&mut self, len: usize) -> Result<()> {
        self.check_list_child_shrink(len)?;
        self.children_collection_mut()
            .expect("validated LIST and MAP vectors have a child")
            .get_untyped_vector_at_mut(0)?
            .set_size(len)
    }

    /// As [`Self::resize_list_child`], leaving new child rows uninitialized.
    ///
    /// # Safety
    /// As for [`Vector::set_size_uninit`], for the new rows of the child and their descendants.
    pub(crate) unsafe fn resize_list_child_uninit(&mut self, len: usize) -> Result<()> {
        self.check_list_child_shrink(len)?;
        // SAFETY: the caller initializes the new child rows.
        unsafe {
            self.children_collection_mut()
                .expect("validated LIST and MAP vectors have a child")
                .get_untyped_vector_at_mut(0)?
                .set_size_uninit(len)
        }
    }

    /// Write `entries` into rows `offset..` of a `LIST` or `MAP`, checked once against the child's size.
    pub(crate) fn write_list_entries(
        writer: &mut VectorWriter<'_, T>,
        offset: usize,
        entries: &[crate::types::ListIndex],
        what: &str,
    ) -> Result<()> {
        let end = offset
            .checked_add(entries.len())
            .filter(|end| *end <= writer.len())
            .ok_or_else(|| out_of_bounds(offset.saturating_add(entries.len()).saturating_sub(1), writer.len()))?;
        let child_len = writer.vector().list_child_len()? as u64;
        if let Some(entry) = entries
            .iter()
            .find(|entry| entry.end().is_none_or(|end| end > child_len))
        {
            crate::types::list::check_entry(entry, child_len as usize, what)?;
        }
        // SAFETY: the rows are in bounds, LIST and MAP rows store list entries, and every entry
        // covers initialized child rows.
        unsafe {
            std::ptr::copy_nonoverlapping(
                entries.as_ptr(),
                writer.as_mut_ptr().cast::<crate::types::ListIndex>().add(offset),
                entries.len(),
            );
            writer.mark_valid_range(offset, end);
        }
        Ok(())
    }

    fn check_list_child_shrink(&mut self, len: usize) -> Result<()> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        if len < self.list_child_len()? {
            let reader = VectorReader::<Unknown>::new(
                // SAFETY: both wrappers differ only in markers.
                unsafe { &*(self as *const Self).cast::<Vector<'_, Unknown>>() },
            )?;
            for row in 0..reader.len() {
                // SAFETY: the row is in bounds, and LIST and MAP rows store list entries.
                let entry = unsafe { reader.list_entry_unchecked(row) };
                if let Some(entry) = entry.filter(|entry| entry.end().is_none_or(|end| end > len as u64)) {
                    return Err(Error::invalid_input(format!(
                        "row {row} uses child rows {}..+{}, past the new {len}",
                        entry.offset(),
                        entry.length()
                    )));
                }
            }
        }
        Ok(())
    }

    pub(crate) fn validate_as<U: NativeElement>(&self) -> Result<()> {
        if matches!(U::TYPE_ID, LogicalTypeID::Unknown) {
            return Ok(());
        }
        if U::VALIDATED_BY_ID
            && let Some(type_id) = self.type_id
        {
            debug_assert_eq!(self.logical_type().id().ok(), Some(type_id));
            if type_id == U::TYPE_ID {
                return Ok(());
            }
        }
        let children = if U::HAS_CHILDREN { self.children() } else { None };
        match U::validate(self.logical_type(), children) {
            Ok(true) => Ok(()),
            result => Err(type_mismatch(U::TYPE_ID, self.logical_type(), result.err())),
        }
    }

    /// # Safety
    /// Reference without copying; source storage must outlive destination reads and remain unchanged.
    /// Neither vector may be written or resized, through any wrapper, while the other is read.
    pub unsafe fn reference<T2: NativeElement>(self, source: &Vector<'_, T2>) -> Result<Vector<'a, T2>> {
        if self.access == Access::Shared {
            return Err(not_exclusive());
        }
        check_api_call!(ffi::duckdb_v2_vector_reference, self.handle, source.handle)?;

        // The reference replaces the storage kind, size and child vectors, so rebuild from the handle.
        // A write or resize would change storage the source wrapper still reads, so never stay writable.
        Vector::from_handle(&self.handle, Access::Exclusive)
    }

    /// Return the vector's child vectors, or `None` if it has no children.
    pub fn children(&self) -> Option<&VectorCollection> {
        let children = self.children.get_or_init(|| {
            Box::new(
                child_collection(self.handle, self.access).expect("DuckDB lists the children of every live vector"),
            )
        });
        (children.col_count() > 0).then_some(&**children)
    }

    /// Return the vector's child vectors for writing or flattening, or `None` if it has no children.
    ///
    /// Children get at most the access of this vector and are borrowed as [`ChildVector`]s,
    /// which keep the shape the parent gives them. The children cannot be swapped with
    /// another vector's, since readers trust their validated types:
    ///
    /// ```compile_fail,E0596
    /// # use duckdb_neo::{DuckDBType, data_chunk::DataChunk, environment::{Environment, StorageLocation}, types::List};
    /// # fn main() -> duckdb_neo::Result<()> {
    /// # let env = Environment::new()?;
    /// # let conn = env.open(StorageLocation::InMemory)?.connect()?;
    /// let types = [List::<String>::logical_type(&conn)?, List::<i64>::logical_type(&conn)?];
    /// let mut chunk = DataChunk::create(&conn, &types, true)?;
    /// let [mut a, mut b] = chunk.get_vector_array_mut([0, 1])?;
    /// std::mem::swap(&mut *a.children_mut().unwrap(), &mut *b.children_mut().unwrap());
    /// # Ok(())
    /// # }
    /// ```
    pub fn children_mut(&mut self) -> Option<ChildrenMut<'_>> {
        self.children_collection_mut().map(ChildrenMut)
    }

    pub(crate) fn children_collection_mut(&mut self) -> Option<&mut VectorCollection> {
        self.children()?;
        self.children.get_mut().map(|children| &mut **children)
    }

    /// Explicitly materialize the vector as flat storage.
    ///
    /// The vector must be borrowed mutably, e.g. through
    /// [`crate::data_chunk::DataChunk::get_vector_at_mut`], since flattening
    /// replaces storage that other wrappers could still reference.
    pub fn flatten(&mut self) -> Result<()> {
        if self.kind == StorageKind::Flat {
            return Ok(());
        }
        if self.access == Access::Shared {
            return Err(not_exclusive());
        }
        check_api_call!(ffi::duckdb_v2_vector_flatten, self.handle)?;

        // Flattening replaces the buffer and child vectors, so rebuild from the handle.
        *self = Self::from_handle(&self.handle, self.access)?;
        Ok(())
    }

    fn set_not_writable(&mut self) {
        self.access = Access::Exclusive;
        if let Some(children) = self.children.get_mut()
            && children.access == Access::Writable
        {
            children.access = Access::Exclusive;
        }
    }

    /// Set the number of logical rows on writable output.
    ///
    /// New rows, including those of nested children, read as zeroed values such as `0`, `''`
    /// and `[]`, or as `NULL` for types where zeroed storage is not a valid value.
    /// [`Self::set_size_uninit`] skips this for rows that are written anyway.
    pub fn set_size(&mut self, len: usize) -> Result<()> {
        let old = self.len;
        // SAFETY: the rows the resize exposes are initialized before the result is returned.
        match unsafe { self.set_size_uninit(len) } {
            Ok(()) => self.init_rows(old, len),
            Err(error) => {
                self.init_rows(old, self.len)?;
                Err(error)
            }
        }
    }

    /// Set the number of logical rows on writable output, leaving new rows uninitialized.
    ///
    /// # Safety
    /// Every row the resize exposes, and the matching rows of nested children, must be written
    /// or marked `NULL` before anything reads this vector.
    pub unsafe fn set_size_uninit(&mut self, len: usize) -> Result<()> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        // A failed reservation can still replace buffers, and keeps DuckDB's size.
        match check_api_call!(ffi::duckdb_v2_vector_set_size, self.handle, len as u64) {
            Ok(()) => {
                self.refresh_buffers()?;
                self.len = len;
                Ok(())
            }
            Err(error) => {
                self.refresh_buffers()?;
                self.len = vector_len(self.handle)?;
                Err(error)
            }
        }
    }

    /// Turn writable output into a constant vector, returning the rebuilt vector.
    ///
    /// `value` must have the vector's logical type. Every logical row contains
    /// `value`, or is `NULL` when `value` is `NULL`.
    ///
    /// The returned vector is not writable: a constant holds a single
    /// slot, so per-row writes would go past its buffer.
    pub fn make_constant(self, value: Value, count: usize) -> Result<Self> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        check_api_call!(
            ffi::duckdb_v2_vector_make_constant,
            self.handle,
            value.handle,
            count as u64
        )?;

        check_api_call!(ffi::duckdb_v2_vector_constant_set_valid, self.handle, !value.is_null()?)?;

        // The constant brings its own buffer and child vectors, so rebuild from the handle.
        let mut vector = Self::from_handle(&self.handle, Access::Exclusive)?;
        vector.len = count;
        Ok(vector)
    }

    /// Turn writable output into an arithmetic sequence, returning the rebuilt vector.
    ///
    /// Produces `count` values following `start + index * increment`. The
    /// sequence uses [`StorageKind::Other`] and must be flattened before typed
    /// reads. The returned vector is not writable and has no children.
    pub fn make_sequence(mut self, start: i64, increment: i64, count: usize) -> Result<Self> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        check_api_call!(
            ffi::duckdb_v2_vector_make_sequence,
            self.handle,
            start,
            increment,
            count as u64
        )?;
        // The sequence replaces the buffer that owned any child vectors.
        self.children = OnceCell::from(Box::new(VectorCollection::children(Vec::new(), Access::Exclusive)));
        self.kind = StorageKind::Other;
        self.len = count;
        self.set_not_writable();
        self.refresh_buffers()?;
        Ok(self)
    }
}

impl<T: NativeElement> Vector<'_, T> {
    /// Prepare exclusive write access; the validity mask is allocated on the first NULL write.
    ///
    /// Fails unless this is writable output with flat storage. Resize the vector
    /// before acquiring its writer.
    pub fn writer(&mut self) -> Result<VectorWriter<'_, T>> {
        VectorWriter::new(self)
    }

    /// Write a borrowed [`Value`] through DuckDB's generic value API.
    ///
    /// This is the slow path; prefer [`VectorWriter::set`] for typed vector access.
    pub fn write_value_slow(&mut self, index: usize, value: &Value) -> Result<()> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        let result = check_api_call!(ffi::duckdb_v2_vector_set_value, self.handle, index as u64, value.handle,);
        // DuckDB may allocate a validity mask or write nested values into the children.
        self.refresh_buffers()?;
        result
    }

    /// Set one row to `NULL` through DuckDB's generic value API.
    ///
    /// This is the slow path; prefer [`VectorWriter::set`] with `None`.
    pub fn set_null_slow(&mut self, index: usize) -> Result<()> {
        if !self.is_writable() {
            return Err(not_writable());
        }
        let result = check_api_call!(ffi::duckdb_v2_vector_set_null, self.handle, index as u64);
        self.refresh_buffers()?;
        result
    }
}

impl<T: NativeElement> Vector<'_, T> {
    /// Prepare a storage-specific reader, along with readers for every descendant.
    ///
    /// Returns an error for [`StorageKind::Other`]; flatten the vector explicitly first.
    #[inline]
    pub fn reader(&self) -> Result<VectorReader<'_, T>> {
        VectorReader::new(self)
    }

    /// Materialize one row as an owned [`Value`].
    ///
    /// This is the slow path; prefer [`VectorReader::get`] or [`VectorReader::iter`].
    pub fn get_value_slow(&self, index: usize) -> Result<Value> {
        check_api_call!(ffi::duckdb_v2_vector_get_value, self.handle, index as u64, RET).map(|handle| Value { handle })
    }
}

pub(crate) fn storage_kind(handle: ffi::duckdb_v2_vector_handle) -> Result<StorageKind> {
    check_api_call!(ffi::duckdb_v2_vector_get_vector_type, handle, RET).map(StorageKind::try_from)?
}

pub(crate) fn vector_len(handle: ffi::duckdb_v2_vector_handle) -> Result<usize> {
    check_api_call!(ffi::duckdb_v2_vector_get_size, handle, RET).map(|len| len as usize)
}

pub(crate) fn vector_type_id(handle: ffi::duckdb_v2_vector_handle) -> Result<LogicalTypeID> {
    check_api_call!(ffi::duckdb_v2_vector_get_logical_type, handle, RET)
        .map(LogicalType::from_handle)?
        .id()
}

fn child_collection(handle: ffi::duckdb_v2_vector_handle, access: Access) -> Result<VectorCollection> {
    let count = check_api_call!(ffi::duckdb_v2_vector_get_child_count, handle, RET)?;
    let mut handles = Vec::with_capacity(count as usize);
    for index in 0..count {
        handles.push(check_api_call!(ffi::duckdb_v2_vector_get_child, handle, index, RET)?);
    }
    Ok(VectorCollection::children(handles, access))
}

#[cold]
#[inline(never)]
fn type_mismatch(expected: LogicalTypeID, actual: &LogicalType, cause: Option<Error>) -> Error {
    let actual = match actual.to_text() {
        Ok(text) => text,
        Err(error) => return error,
    };
    Error::invalid_input(match cause {
        None => format!("Vector logical type mismatch: expected {expected:?}, got {actual:?}"),
        Some(cause) => format!(
            "Vector logical type validation failed: expected {expected:?}, got {actual:?}: {}",
            cause.message
        ),
    })
}

fn not_writable() -> Error {
    Error::invalid_input(
        "vector is not writable: it was not supplied as writable output, was borrowed with get_vector_at, or was made constant or a sequence",
    )
}

fn not_flat() -> Error {
    Error::invalid_input("vector is not flat")
}

fn not_exclusive() -> Error {
    Error::invalid_input("vector is borrowed shared: use get_vector_at_mut to change its storage")
}

pub(crate) fn other_not_readable() -> Error {
    Error::invalid_input("OTHER vectors must be flattened before reading")
}

#[cold]
#[inline(never)]
fn out_of_bounds(index: usize, len: usize) -> Error {
    Error::invalid_parameter(format!("Vector index {} is out of bounds for length {}", index, len))
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
