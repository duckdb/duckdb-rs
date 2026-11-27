//! Columnar batches exchanged with DuckDB.

use alloc::{boxed::Box, format, vec::Vec};
use core::cell::OnceCell;
use core::ffi::c_void;
use core::ops::Deref;
use core::ptr::NonNull;

use duckdb_loadable_macros::AsRaw;

use crate::connection::{Factory, HasFactory};
use crate::error::check_api_call_no_err;
use crate::ffi;
use crate::links::{InstanceKeepAlive, KeepAlive};
use crate::logical_type::{LogicalType, LogicalTypeID};
use crate::vector::{Access, ChildVector, NativeElement};
use crate::{
    Result, check_api_call,
    raw::RawExt,
    vector::{Unknown, Vector},
};

fn check_distinct(indices: &[usize]) -> Result<()> {
    for (i, index) in indices.iter().enumerate() {
        if indices[..i].contains(index) {
            return Err(crate::error::Error::invalid_parameter(format!(
                "vector index {index} was requested more than once"
            )));
        }
    }
    Ok(())
}

fn collect_array<V, const N: usize>(results: [Result<V>; N]) -> Result<[V; N]> {
    if results.iter().any(Result::is_err) {
        return Err(results
            .into_iter()
            .find_map(Result::err)
            .expect("one result is an error"));
    }
    Ok(results.map(|result| result.unwrap_or_else(|_| unreachable!("every result is Ok"))))
}

/// Input vectors and their row count for scalar and aggregate callbacks, and
/// the child vectors of nested vectors.
///
/// Vectors follow argument (or child) order and borrow DuckDB's data for the
/// duration of the callback. Shared views are cached, so repeated
/// [`Self::get_vector_at`] calls are cheap; mutable access drops the cached view.
#[derive(Debug)]
pub struct VectorCollection {
    handles: Handles,
    pub(crate) access: Access,
    rows: RowCount,
    /// One slot per vector, allocated by the first shared access, which the mutable accessors
    /// never need. `'static` because the collection has no lifetime; views are only handed out
    /// as `&Vector<'_, _>`.
    cache: OnceCell<Box<[OnceCell<Vector<'static, Unknown>>]>>,
}

/// Returns the handle of a callback's argument `index` from the callback's info handle.
pub(crate) type GetArgument = fn(*mut c_void, usize) -> Result<ffi::duckdb_v2_vector_handle>;

/// Where a [`VectorCollection`] finds the handles of its vectors.
#[derive(Debug)]
enum Handles {
    /// Fetched up front, such as a chunk's vectors or a nested vector's children.
    Fetched {
        handles: Vec<ffi::duckdb_v2_vector_handle>,
        /// The logical type ids of the vectors, when known.
        type_ids: Option<NonNull<[LogicalTypeID]>>,
    },
    /// A callback's arguments, fetched from DuckDB on access instead of copied into an array.
    Arguments {
        info: *mut c_void,
        count: usize,
        get: GetArgument,
        /// The logical type ids of the arguments, when known.
        type_ids: Option<NonNull<[LogicalTypeID]>>,
    },
}

impl Handles {
    fn len(&self) -> usize {
        match self {
            Self::Fetched { handles, .. } => handles.len(),
            Self::Arguments { count, .. } => *count,
        }
    }

    fn get(&self, index: usize) -> Result<ffi::duckdb_v2_vector_handle> {
        match self {
            Self::Fetched { handles, .. } => Ok(handles[index]),
            Self::Arguments { info, get, .. } => get(*info, index),
        }
    }

    fn type_id(&self, index: usize) -> Option<LogicalTypeID> {
        let (Self::Fetched { type_ids, .. } | Self::Arguments { type_ids, .. }) = self;
        // SAFETY: `VectorCollection::arguments` and `DataChunk::borrowed_with_type_ids` require the ids to
        // outlive the collection.
        type_ids.and_then(|type_ids| unsafe { type_ids.as_ref() }.get(index).copied())
    }
}

/// Where a [`VectorCollection`] reads its row count from.
#[derive(Debug)]
pub(crate) enum RowCount {
    /// A callback batch size, which every input holds; inputs are not writable, so it cannot change.
    Fixed(usize),
    /// The current size of a data chunk.
    Chunk(ffi::duckdb_v2_data_chunk_handle),
    /// The current size of the first vector, or 0 without vectors.
    FirstVector,
}

impl VectorCollection {
    pub(crate) fn new(handles: Vec<ffi::duckdb_v2_vector_handle>, access: Access, rows: RowCount) -> Self {
        Self::with_handles(
            Handles::Fetched {
                handles,
                type_ids: None,
            },
            access,
            rows,
        )
    }

    pub(crate) fn children(handles: Vec<ffi::duckdb_v2_vector_handle>, access: Access) -> Self {
        Self::new(handles, access, RowCount::FirstVector)
    }

    /// Collect a callback's `count` arguments, fetching each handle with `get(info, index)` on access.
    ///
    /// # Safety
    /// `info` must stay valid, and keep its arguments alive, for the lifetime of the collection, and so
    /// must `type_ids`, which must hold the `count` arguments' logical type ids.
    pub(crate) unsafe fn arguments(
        info: *mut c_void,
        count: usize,
        get: GetArgument,
        type_ids: Option<&[LogicalTypeID]>,
        access: Access,
        rows: RowCount,
    ) -> Self {
        debug_assert!(type_ids.is_none_or(|type_ids| type_ids.len() == count));
        let type_ids = type_ids.map(NonNull::from);
        Self::with_handles(
            Handles::Arguments {
                info,
                count,
                get,
                type_ids,
            },
            access,
            rows,
        )
    }

    fn with_handles(handles: Handles, access: Access, rows: RowCount) -> Self {
        Self {
            handles,
            access,
            rows,
            cache: OnceCell::new(),
        }
    }

    fn wrap_handle<T: NativeElement>(&self, index: usize, access: Access) -> Result<Vector<'static, T>> {
        let handle = self.handles.get(index)?;
        let rows = match self.rows {
            RowCount::Fixed(rows) => Some(rows),
            RowCount::Chunk(_) | RowCount::FirstVector => None,
        };
        // SAFETY: a callback's arguments hold its batch size, which saves asking each vector, and the
        // vectors have the type ids the collection was given.
        unsafe { Vector::from_known_handle(&handle, access, rows, self.handles.type_id(index)) }
    }

    fn cache(&self) -> &[OnceCell<Vector<'static, Unknown>>] {
        self.cache
            .get_or_init(|| (0..self.col_count()).map(|_| OnceCell::new()).collect())
    }

    fn cache_mut(&mut self) -> &mut [OnceCell<Vector<'static, Unknown>>] {
        self.cache();
        self.cache.get_mut().expect("the cache was just allocated")
    }

    /// The cached views, or `None` before the first shared access.
    fn cache_if_used(&mut self) -> Option<&mut [OnceCell<Vector<'static, Unknown>>]> {
        self.cache.get_mut().map(|cache| &mut cache[..])
    }

    fn cached(&self, index: usize) -> Result<&Vector<'_, Unknown>> {
        let slot = &self.cache()[index];
        if let Some(vector) = slot.get() {
            return Ok(vector);
        }
        let _ = slot.set(self.wrap_handle(index, Access::Shared)?);
        Ok(slot.get().expect("view was just cached"))
    }

    pub(crate) fn cached_iter_mut(&mut self) -> Result<impl Iterator<Item = &mut Vector<'_, Unknown>>> {
        for index in 0..self.col_count() {
            if self.cache()[index]
                .get()
                .is_none_or(|vector| vector.access != self.access.for_kind(vector.storage_kind()))
            {
                self.cache_mut()[index] = OnceCell::from(self.wrap_handle(index, self.access)?);
            }
        }
        Ok(self.cache_mut().iter_mut().map(|slot| {
            let vector = slot.get_mut().expect("vector views are cached before writes");
            // SAFETY: only the phantom chunk lifetime is shortened to this collection's borrow.
            unsafe { &mut *(vector as *mut Vector<'static, Unknown>).cast::<Vector<'_, Unknown>>() }
        }))
    }

    /// Drop the cached view of `index`, which a mutable wrapper may reshape.
    fn evict(&mut self, index: usize) {
        if let Some(cache) = self.cache_if_used() {
            cache[index].take();
        }
    }

    /// Refresh every cached child after its parent was resized or written, keeping the wrappers.
    pub(crate) fn refresh_cached(&mut self) -> Result<()> {
        for vector in self.cache_if_used().into_iter().flatten().filter_map(OnceCell::get_mut) {
            vector.refresh_from_handle()?;
        }
        Ok(())
    }

    /// Drop every cached view after an operation that may have changed the vectors.
    pub(crate) fn evict_all(&mut self) {
        if let Some(cache) = self.cache_if_used() {
            cache.iter_mut().for_each(|slot| drop(slot.take()));
        }
    }

    fn check_index(&self, index: usize) {
        assert!(
            index < self.col_count(),
            "vector index {index} is out of range for {} vectors",
            self.col_count()
        );
    }

    /// Return a read-only view of the vector at `index` without a logical type.
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_untyped_vector_at(&self, index: usize) -> Result<&Vector<'_, Unknown>> {
        self.check_index(index);
        self.cached(index)
    }

    /// Return the vector at `index` without a logical type, borrowed mutably.
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_untyped_vector_at_mut(&mut self, index: usize) -> Result<Vector<'_, Unknown>> {
        self.check_index(index);
        self.evict(index);
        self.wrap_handle(index, self.access)
    }

    /// Return a read-only view of the vector at `index`, narrowed to `T`.
    ///
    /// A logical type incompatible with `T` returns an error. Use
    /// [`Self::get_vector_at_mut`] to flatten the vector.
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_vector_at<T: NativeElement>(&self, index: usize) -> Result<&Vector<'_, T>> {
        self.get_untyped_vector_at(index)?.cast_ref::<T>()
    }

    /// Return the vector at `index`, narrowed to `T`, borrowed mutably.
    ///
    /// The exclusive borrow allows reshaping the vector, e.g. with
    /// [`Vector::flatten`]. Writing requires writable vectors.
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_vector_at_mut<T: NativeElement>(&mut self, index: usize) -> Result<Vector<'_, T>> {
        self.check_index(index);
        self.evict(index);
        self.wrap_handle(index, self.access)
    }

    /// Return the vectors at distinct `indices`, borrowed mutably at the same time.
    ///
    /// Duplicate indices return an error. Narrow each vector with [`Vector::cast`].
    ///
    /// # Panics
    ///
    /// Panics if an index is out of range.
    pub fn get_vector_array_mut<const N: usize>(&mut self, indices: [usize; N]) -> Result<[Vector<'_, Unknown>; N]> {
        for index in indices {
            self.check_index(index);
        }
        check_distinct(&indices)?;
        for index in indices {
            self.evict(index);
        }
        collect_array(indices.map(|index| self.wrap_handle(index, self.access)))
    }

    /// Return the number of vectors, which is the column count.
    pub fn col_count(&self) -> usize {
        self.handles.len()
    }

    /// Return the number of rows, read from DuckDB on every call.
    ///
    /// This is the batch size for callback inputs, the chunk size for a
    /// [`DataChunk`], and the first child's size for child vectors.
    pub fn row_count(&self) -> Result<usize> {
        let rows: ffi::idx_t = match self.rows {
            RowCount::Fixed(rows) => return Ok(rows),
            RowCount::Chunk(chunk) => check_api_call!(ffi::duckdb_v2_data_chunk_get_size, chunk, RET)?,
            RowCount::FirstVector => match self.col_count() {
                0 => 0,
                _ => check_api_call!(ffi::duckdb_v2_vector_get_size, self.handles.get(0)?, RET)?,
            },
        };
        Ok(rows as usize)
    }

    /// Wrap the callback's input vectors in a [`DataChunk`] without copying.
    ///
    /// The chunk's vectors reference the input's storage, so the chunk borrows
    /// this collection, cannot outlive the callback, and is read-only.
    /// Use [`DataChunk::copy`] to keep or change the data.
    pub fn to_data_chunk<'a, C: HasFactory + 'a>(&'a mut self, link: &'a C) -> crate::Result<DataChunk<'a>> {
        let mut logical_types = Vec::with_capacity(self.col_count());
        for index in 0..self.col_count() {
            logical_types.push(self.cached(index)?.logical_type().clone());
        }
        self.evict_all();

        let chunk = DataChunk::allocate(link.factory()?, &logical_types, false)?;

        for i in 0..self.col_count() {
            let chunk_handle = chunk.get_vector_handle_at(i);

            check_api_call!(ffi::duckdb_v2_vector_reference, chunk_handle, self.handles.get(i)?)?;
        }
        Ok(chunk)
    }
}

/// The child vectors of a [`Vector`], borrowed mutably from it.
///
/// Readers trust the children validated when the parent was cast, so this
/// never hands out `&mut VectorCollection`, which could be swapped with another
/// vector's children. Read-only access goes through [`Deref`].
#[derive(Debug)]
pub struct ChildrenMut<'a>(pub(crate) &'a mut VectorCollection);

impl Deref for ChildrenMut<'_> {
    type Target = VectorCollection;

    fn deref(&self) -> &VectorCollection {
        self.0
    }
}

impl ChildrenMut<'_> {
    /// See [`VectorCollection::get_untyped_vector_at_mut`].
    pub fn get_untyped_vector_at_mut(&mut self, index: usize) -> Result<ChildVector<'_, Unknown>> {
        self.0.get_untyped_vector_at_mut(index).map(ChildVector)
    }

    /// See [`VectorCollection::get_vector_at_mut`].
    pub fn get_vector_at_mut<T: NativeElement>(&mut self, index: usize) -> Result<ChildVector<'_, T>> {
        self.0.get_vector_at_mut(index).map(ChildVector)
    }

    /// See [`VectorCollection::get_vector_array_mut`].
    pub fn get_vector_array_mut<const N: usize>(
        &mut self,
        indices: [usize; N],
    ) -> Result<[ChildVector<'_, Unknown>; N]> {
        Ok(self.0.get_vector_array_mut(indices)?.map(ChildVector))
    }

    /// See [`VectorCollection::to_data_chunk`].
    pub fn to_data_chunk<'a, C: HasFactory + 'a>(&'a mut self, link: &'a C) -> Result<DataChunk<'a>> {
        self.0.to_data_chunk(link)
    }
}

/// A columnar batch whose vectors share one row count.
///
/// Chunks returned by queries or made with [`DataChunk::create`] or [`DataChunk::copy`] are
/// owned. Callbacks that fill a chunk DuckDB owns receive it as `&mut DataChunk`. Vectors
/// borrow the chunk and cannot outlive it.
///
/// # Example
/// ```
/// use duckdb_neo::{
///     Parameters,
///     environment::Environment,
///     environment::StorageLocation,
/// };
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let env = Environment::new()?;
/// let instance = env.open(StorageLocation::InMemory)?;
/// let conn = instance.connect()?;
/// let mut statements = conn.parse("SELECT * FROM (VALUES (10), (20))")?;
/// let statement = statements.next().expect("expected a statement")?;
/// let mut result = conn.query(statement, Parameters::None)?;
/// let chunk = result.next_chunk()?.expect("expected rows");
///
/// let values = chunk.get_vector_at::<i32>(0)?.reader()?;
/// assert_eq!(chunk.row_count()?, 2);
/// assert_eq!(values.get(0)?, Some(&10));
/// # Ok(())
/// # }
/// ```
///
/// The lifetime is `'static` unless the chunk borrows storage it does not own: a callback's
/// output, a [`ColumnDataCollectionScan`](crate::column_data_collection::ColumnDataCollectionScan)
/// chunk, or [`VectorCollection::to_data_chunk`].
///
/// Swapping a borrowed chunk with another only swaps the Rust values; DuckDB keeps using the
/// chunk it lent, and each chunk is still destroyed only by its owner.
#[derive(AsRaw)]
pub struct DataChunk<'a> {
    pub(crate) handle: ffi::duckdb_v2_data_chunk_handle,
    vectors: VectorCollection,
    /// `None` for a borrowed chunk. Destroying through a field, not a `Drop` impl on the chunk,
    /// lets a borrowed chunk's borrow end at its last use.
    owner: Option<ChunkOwner>,
    _marker: core::marker::PhantomData<&'a ()>,
}

struct ChunkOwner {
    handle: ffi::duckdb_v2_data_chunk_handle,
    /// Keeps the instance behind a connection allocator alive; dropped after the chunk is destroyed.
    instance: Option<KeepAlive>,
}

impl Drop for ChunkOwner {
    fn drop(&mut self) {
        let _ = check_api_call_no_err!(ffi::duckdb_v2_data_chunk_destroy, &mut self.handle);
    }
}

impl core::fmt::Debug for DataChunk<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DataChunk")
            .field("handle", &self.handle)
            .field("owned", &self.owner.is_some())
            .finish_non_exhaustive()
    }
}

impl DataChunk<'static> {
    /// Create an empty chunk; with `writable`, call [`Vector::set_size`] before writing rows.
    /// Without it, vectors only accept storage references through unsafe [`Vector::reference`].
    ///
    /// A chunk created through a [`Connection`](crate::connection::Connection) or
    /// [`Instance`](crate::instance::Instance) keeps its instance alive. One created through a
    /// [`Context`](crate::connection::Context), a connection in its transaction or an
    /// [`Extension`](crate::extension::Extension) may be kept in callback state, such as bind data, but must not
    /// outlive the instance, for example in a `static`.
    #[allow(private_bounds)]
    pub fn create<C: HasFactory + InstanceKeepAlive>(
        link: &C,
        types: impl AsRef<[LogicalType]>,
        writable: bool,
    ) -> Result<Self> {
        Ok(Self::allocate(link.factory()?, types.as_ref(), writable)?.keep_alive(link))
    }

    /// Create a chunk without a keep-alive; the caller must not let it outlive the factory's instance.
    pub(crate) fn allocate(factory: &Factory, types: &[LogicalType], writable: bool) -> Result<Self> {
        let type_handles = types.iter().map(|lt| lt.raw()).collect::<Vec<_>>();
        let handle = check_api_call!(
            ffi::duckdb_v2_data_chunk_create,
            factory.raw(),
            type_handles.as_ptr(),
            type_handles.len() as u64,
            RET
        )?;
        Self::new(handle, writable)
    }
}

impl<'a> DataChunk<'a> {
    /// Take ownership of `handle`, destroying it if wrapping fails.
    pub(crate) fn new(handle: ffi::duckdb_v2_data_chunk_handle, is_writable: bool) -> Result<Self> {
        let owner = ChunkOwner { handle, instance: None };
        Self::wrap(handle, is_writable, Some(owner))
    }

    /// Borrow `handle`, which its owner keeps alive and destroys.
    pub(crate) fn borrowed(handle: ffi::duckdb_v2_data_chunk_handle, is_writable: bool) -> Result<Self> {
        Self::wrap(handle, is_writable, None)
    }

    /// As [`Self::borrowed`], trusting the logical type ids of the chunk's vectors unless their count differs.
    ///
    /// # Safety
    /// The chunk's vectors must have the logical type ids `type_ids` if it has `type_ids.len()` of them.
    pub(crate) unsafe fn borrowed_with_type_ids(
        handle: ffi::duckdb_v2_data_chunk_handle,
        is_writable: bool,
        type_ids: &'a [LogicalTypeID],
    ) -> Result<Self> {
        let mut chunk = Self::wrap(handle, is_writable, None)?;
        debug_assert_eq!(type_ids.len(), chunk.col_count());
        if let Handles::Fetched {
            handles,
            type_ids: slot,
        } = &mut chunk.vectors.handles
            && handles.len() == type_ids.len()
        {
            // The chunk's lifetime keeps the ids borrowed.
            *slot = Some(NonNull::from(type_ids));
        }
        Ok(chunk)
    }

    fn wrap(handle: ffi::duckdb_v2_data_chunk_handle, is_writable: bool, owner: Option<ChunkOwner>) -> Result<Self> {
        let count: ffi::idx_t = check_api_call!(ffi::duckdb_v2_data_chunk_get_vector_count, handle, RET)?;
        let mut handles = Vec::with_capacity(count as usize);
        for index in 0..count {
            handles.push(check_api_call!(
                ffi::duckdb_v2_data_chunk_get_vector,
                handle,
                index,
                RET
            )?);
        }
        let access = if is_writable {
            Access::Writable
        } else {
            Access::Exclusive
        };

        Ok(Self {
            handle,
            vectors: VectorCollection::new(handles, access, RowCount::Chunk(handle)),
            owner,
            _marker: core::marker::PhantomData,
        })
    }

    fn keep_alive(mut self, link: &impl InstanceKeepAlive) -> Self {
        if let Some(owner) = &mut self.owner {
            owner.instance = link.keep_alive();
        }
        self
    }

    /// Return the maximum number of rows the chunk can hold.
    pub fn capacity(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_data_chunk_get_capacity, self.raw(), RET).map(|x| x as usize)
    }

    /// Return the number of rows shared by the chunk's vectors.
    pub fn row_count(&self) -> Result<usize> {
        self.vectors.row_count()
    }

    /// Return the number of vectors, which is the column count.
    pub fn col_count(&self) -> usize {
        self.vectors.col_count()
    }

    /// Return a read-only view of the vector at `index`, narrowed to `T`.
    ///
    /// A logical type incompatible with `T` returns an error. The view is
    /// cached until the vector is borrowed mutably. Use
    /// [`Self::get_vector_at_mut`] to write or flatten the vector:
    ///
    /// ```compile_fail,E0596
    /// # use duckdb_neo::{DuckDBType, data_chunk::DataChunk, environment::{Environment, StorageLocation}};
    /// # fn main() -> duckdb_neo::Result<()> {
    /// # let env = Environment::new()?;
    /// # let conn = env.open(StorageLocation::InMemory)?.connect()?;
    /// let chunk = DataChunk::create(&conn, &[i32::logical_type(&conn)?], true)?;
    /// chunk.get_vector_at::<i32>(0)?.set_size(1)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_vector_at<T: NativeElement>(&self, index: usize) -> Result<&Vector<'_, T>> {
        self.vectors.get_vector_at(index)
    }

    /// Return the vector at `index`, narrowed to `T`, borrowed mutably.
    ///
    /// The exclusive borrow allows reshaping the vector, e.g. with
    /// [`Vector::flatten`], and writing to it when the chunk is writable. A
    /// logical type incompatible with `T` returns an error.
    ///
    /// The borrow rules out other views of the chunk while the vector is alive:
    ///
    /// ```compile_fail,E0502
    /// # use duckdb_neo::{DuckDBType, data_chunk::DataChunk, environment::{Environment, StorageLocation}};
    /// # fn main() -> duckdb_neo::Result<()> {
    /// # let env = Environment::new()?;
    /// # let conn = env.open(StorageLocation::InMemory)?.connect()?;
    /// let mut chunk = DataChunk::create(&conn, &[i32::logical_type(&conn)?], true)?;
    /// let shared = chunk.get_vector_at::<i32>(0)?;
    /// let mut exclusive = chunk.get_vector_at_mut::<i32>(0)?;
    /// exclusive.writer()?.set(0, &1)?;
    /// let _ = shared.reader()?.get(0)?;
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Panics
    ///
    /// Panics if `index` is out of range.
    pub fn get_vector_at_mut<T: NativeElement>(&mut self, index: usize) -> Result<Vector<'_, T>> {
        self.vectors.get_vector_at_mut(index)
    }

    /// Return the vectors at distinct `indices`, borrowed mutably at the same time.
    ///
    /// Duplicate indices return an error. Narrow each vector with [`Vector::cast`].
    ///
    /// # Panics
    ///
    /// Panics if an index is out of range.
    pub fn get_vector_array_mut<const N: usize>(&mut self, indices: [usize; N]) -> Result<[Vector<'_, Unknown>; N]> {
        self.vectors.get_vector_array_mut(indices)
    }

    pub(crate) fn get_vector_handle_at(&self, index: usize) -> ffi::duckdb_v2_vector_handle {
        self.vectors.check_index(index);
        self.vectors
            .handles
            .get(index)
            .expect("a chunk fetches its handles up front")
    }

    /// Drop cached views after DuckDB changed the chunk's vectors.
    pub(crate) fn evict_cached(&mut self) {
        self.vectors.evict_all();
    }

    /// Deep-copy this chunk into a new, writable chunk owned by the caller.
    ///
    /// The copy keeps its instance alive under the same rules as [`DataChunk::create`].
    #[allow(private_bounds)]
    pub fn copy<C: HasFactory + InstanceKeepAlive>(&self, link: &C) -> Result<DataChunk<'static>> {
        let handle = check_api_call!(ffi::duckdb_v2_data_chunk_copy, link.factory()?.raw(), self.handle, RET)?;
        Ok(DataChunk::new(handle, true)?.keep_alive(link))
    }

    /// Empty the chunk: the row count becomes 0 and every vector gets its own empty flat buffer again.
    /// Writability is kept. On a borrowed chunk, such as a callback's output, this discards its rows.
    pub fn clear(&mut self) -> Result<()> {
        self.evict_cached();
        check_api_call!(ffi::duckdb_v2_data_chunk_clear, self.handle)
    }
}

// SAFETY: chunks have no thread affinity and their allocators free thread-safely. A borrowed
// chunk is exclusive to its holder for its lifetime, as its lender does not touch it meanwhile,
// and only reads the type ids it may borrow.
unsafe impl Send for DataChunk<'_> {}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {

    use crate::AsRaw;
    use crate::scalar::MicroScalar;
    use crate::signature::{FunctionParameter, SignatureBuilder};
    use crate::types::DuckDBType;
    use crate::{
        data_chunk::DataChunk,
        environment::{Environment, StorageLocation},
        vector::Vector,
    };

    #[test]
    fn collect_array_returns_the_first_error() {
        let error = |message: &str| crate::Error::invalid_input(message);
        assert_eq!(super::collect_array([Ok(1), Ok(2)]).unwrap(), [1, 2]);
        let result = super::collect_array([Ok(1), Err(error("first")), Err(error("second"))]);
        assert_eq!(result.unwrap_err().message, "first");
    }

    #[test]
    fn test_data_chunk_create_with_connection() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let data_chunk = DataChunk::create(&conn, &[i32::logical_type(&conn)?], true)?;

        assert_eq!(data_chunk.row_count()?, 0);
        assert_eq!(data_chunk.col_count(), 1);
        assert_eq!(data_chunk.capacity()?, 2048);
        // SAFETY: this only compares the borrowed handle and does not mutate the chunk.
        assert_eq!(unsafe { data_chunk.get_raw() }, data_chunk.handle);

        Ok(())
    }

    #[test]
    fn test_created_chunk_outlives_its_connection() -> crate::Result<()> {
        let mut chunk = {
            let env = Environment::new()?;
            let conn = env.open(StorageLocation::InMemory)?.connect()?;
            DataChunk::create(&conn, &[i32::logical_type(&conn)?], true)?
        };
        let mut vector = chunk.get_vector_at_mut::<i32>(0)?;
        vector.set_size(1)?;
        vector.writer()?.set(0, &7)?;
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&7));
        Ok(())
    }

    #[test]
    fn test_data_chunk_create_writability() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let types = [i32::logical_type(&conn)?];
        let mut writable = DataChunk::create(&conn, &types, true)?;
        let mut vector = writable.get_vector_at_mut::<i32>(0)?;
        assert!(vector.writer()?.set(0, &42).is_err());
        vector.set_size(1)?;
        vector.writer()?.set(0, &42)?;
        assert_eq!(vector.reader()?.get(0)?, Some(&42));

        let mut read_only = DataChunk::create(&conn, &types, false)?;
        let mut vector = read_only.get_vector_at_mut::<i32>(0)?;
        assert!(!vector.is_writable());
        assert!(vector.set_size(1).is_err());
        assert!(vector.writer().is_err());
        Ok(())
    }

    #[test]
    fn test_copy_data_chunk() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        MicroScalar::with_signature(
            "chunk_copy",
            SignatureBuilder::new()
                .param(FunctionParameter::new::<i32>("in"))
                .return_type(i32::logical_type(&conn)?),
            |context, input, mut result: Vector<'_, i32>| {
                let mut dc = DataChunk::create(context, &[i32::logical_type(context)?], true)?;
                let vec = dc.get_vector_at_mut::<i32>(0)?;
                let input = input.get_vector_at::<i32>(0)?;

                // SAFETY: the callback input outlives dc and is not mutated while dc references it.
                unsafe {
                    vec.reference(input)?;
                };
                let copy = dc.copy(context)?;
                let vec = copy.get_vector_at::<i32>(0)?;
                for (index, value) in vec.reader()?.iter().enumerate() {
                    result.writer()?.set_option(index, value)?;
                }
                Ok(())
            },
        )
        .register(&conn)?;

        let mut query = conn.query("SELECT chunk_copy(unnest([1,2,3,4]))", crate::Parameters::None)?;

        let mut values = Vec::new();
        while let Some(chunk) = query.next_chunk()? {
            values.extend(
                chunk
                    .get_vector_at::<i32>(0)?
                    .reader()?
                    .iter()
                    .map(|value| value.copied()),
            );
        }
        assert_eq!(values, vec![Some(1), Some(2), Some(3), Some(4)]);

        Ok(())
    }

    #[test]
    fn test_unreadable_nested_child() -> crate::Result<()> {
        use crate::types::List;

        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[List::<i64>::logical_type(&conn)?], true)?;
        let mut list = chunk.get_vector_at_mut::<List<i64>>(0)?;
        list.set_size(1)?;
        list.set_child_size(2)?;
        list.list_writer()?.set_elements(0, [Some(&0), Some(&0)])?;
        {
            let mut children = list.children_mut().unwrap();
            let child = children.get_vector_at_mut::<i64>(0)?;
            // DuckDB can hand out OTHER children, e.g. FSST fields; the safe API cannot make one.
            crate::check_api_call!(crate::ffi::duckdb_v2_vector_make_sequence, child.handle, 10, 1, 2)?;
        }

        // The rows themselves stay readable; reading the elements needs the child flattened.
        assert_eq!(list.reader()?.get(0)?.map(|entry| entry.length()), Some(2));
        let error = list.list_reader().expect_err("sequence child must not read as NULL");
        assert!(error.to_string().contains("OTHER vectors must be flattened"));
        list.children_mut().unwrap().get_vector_at_mut::<i64>(0)?.flatten()?;
        let lists = list.list_reader()?;
        let values = crate::vector::RowReader::get(&lists, 0)?
            .expect("non-NULL list")
            .iter()
            .map(|value| value.copied())
            .collect::<Vec<_>>();
        assert_eq!(values, vec![Some(10), Some(11)]);
        Ok(())
    }

    #[test]
    fn test_vector_access() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[i64::logical_type(&conn)?, i64::logical_type(&conn)?], true)?;
        assert!(chunk.get_vector_array_mut([0, 0]).is_err());
        let [_, sequence] = chunk.get_vector_array_mut([0, 1])?;
        sequence.cast::<i64>()?.make_sequence(0, 1, 4)?;

        // Shared views are cached until the vector is borrowed mutably.
        let shared = chunk.get_vector_at::<i64>(1)?;
        assert!(!shared.is_writable());
        assert!(std::ptr::eq(shared, chunk.get_vector_at::<i64>(1)?));
        chunk.get_vector_at_mut::<i64>(1)?.flatten()?;
        assert_eq!(chunk.get_vector_at::<i64>(1)?.reader()?.get(3)?, Some(&3));
        Ok(())
    }

    #[test]
    fn test_vector_index_out_of_range_panics() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[i64::logical_type(&conn)?], true)?;
        let panics = |f: &mut dyn FnMut()| std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).is_err();
        assert!(panics(&mut || drop(chunk.get_vector_at::<i64>(1))));
        assert!(panics(&mut || drop(chunk.get_vector_at_mut::<i64>(1))));
        assert!(panics(&mut || drop(chunk.get_vector_array_mut([0, 1]))));
        Ok(())
    }

    #[test]
    fn test_argument_collection() -> crate::Result<()> {
        use super::{RowCount, VectorCollection};
        use crate::vector::Access;

        fn get(info: *mut std::ffi::c_void, index: usize) -> crate::Result<crate::ffi::duckdb_v2_vector_handle> {
            // SAFETY: the test passes a live array of the collection's argument count.
            let handles = unsafe { &*info.cast::<[crate::ffi::duckdb_v2_vector_handle; 2]>() };
            Ok(handles[index])
        }
        fn fail(_: *mut std::ffi::c_void, _: usize) -> crate::Result<crate::ffi::duckdb_v2_vector_handle> {
            Err(crate::Error::invalid_input("no argument"))
        }

        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let mut chunk = DataChunk::create(&conn, &[i64::logical_type(&conn)?, i64::logical_type(&conn)?], true)?;
        for (index, value) in [(0, 10), (1, 20)] {
            let mut vector = chunk.get_vector_at_mut::<i64>(index)?;
            vector.set_size(1)?;
            vector.writer()?.set(0, &value)?;
        }
        let mut handles = [chunk.get_vector_handle_at(0), chunk.get_vector_handle_at(1)];
        let info = (&mut handles as *mut [crate::ffi::duckdb_v2_vector_handle; 2]).cast();

        // SAFETY: `handles` and `chunk` outlive the collection.
        let mut arguments =
            unsafe { VectorCollection::arguments(info, 2, get, None, Access::Exclusive, RowCount::Fixed(1)) };
        assert_eq!((arguments.col_count(), arguments.row_count()?), (2, 1));
        // Mutable access before any shared access, then shared, then mutable again.
        assert_eq!(arguments.get_vector_at_mut::<i64>(1)?.reader()?.get(0)?, Some(&20));
        assert_eq!(arguments.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&10));
        assert!(std::ptr::eq(
            arguments.get_vector_at::<i64>(0)?,
            arguments.get_vector_at::<i64>(0)?
        ));
        let [first, second] = arguments.get_vector_array_mut([0, 1])?;
        assert_eq!(first.cast::<i64>()?.reader()?.get(0)?, Some(&10));
        assert_eq!(second.cast::<i64>()?.reader()?.get(0)?, Some(&20));

        // SAFETY: the getter never reads `info`.
        let mut failing =
            unsafe { VectorCollection::arguments(info, 2, fail, None, Access::Exclusive, RowCount::Fixed(1)) };
        assert!(failing.get_vector_at::<i64>(0).is_err());
        assert!(failing.get_vector_at_mut::<i64>(1).is_err());
        Ok(())
    }

    #[test]
    fn test_data_chunk_clear() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;

        let mut chunk = DataChunk::create(&conn, &[String::logical_type(&conn)?], true)?;
        let mut vec = chunk.get_vector_at_mut::<String>(0)?;

        vec.set_size(10)?;

        drop(vec);

        chunk.clear()?;

        let vec = chunk.get_vector_at_mut::<String>(0)?;

        assert!(vec.is_empty());

        Ok(())
    }
}
