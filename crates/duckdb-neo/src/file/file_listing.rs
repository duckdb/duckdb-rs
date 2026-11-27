use core::marker::PhantomData;

use duckdb_loadable_macros::{AsRaw, DropHandle};

use super::{BorrowedPath, FileMetadataView, FilePath};
use crate::{
    Result,
    enums::FileType,
    error::{Error, check_api_call},
    ffi,
    ffi_str::DuckDBStr,
    raw::RawExt,
};

/// The entries of a directory listing or a glob expansion, in the order they are added.
///
/// Entries are read by index, from 0 up to [`entry_count`](Self::entry_count); an index beyond that is an error.
///
/// # Example
/// ```
/// use std::path::Path;
///
/// use duckdb_neo::{
///     environment::{Environment, StorageLocation},
///     file::FileSystem,
/// };
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let instance = Environment::new()?.open(StorageLocation::InMemory)?;
/// let fs = FileSystem::new(&instance)?;
/// let dir = tempfile::tempdir().expect("failed to create example directory");
/// std::fs::write(dir.path().join("example.txt"), b"DuckDB").expect("failed to write file");
///
/// let listing = fs.list_directory(dir.path())?;
/// assert_eq!(listing.entry_count()?, 1);
///
/// let name: &Path = listing.entry_path(0)?;
/// assert_eq!(name, Path::new("example.txt"));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_listing_destroy)]
pub struct FileListing {
    pub(crate) handle: ffi::duckdb_v2_file_listing_handle,
}

impl FileListing {
    /// Create an empty listing.
    pub fn new() -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_file_listing_create, RET).map(|handle| Self { handle })
    }

    /// Give up ownership, for a callback that hands the listing to DuckDB.
    pub(crate) fn into_handle(self) -> ffi::duckdb_v2_file_listing_handle {
        core::mem::ManuallyDrop::new(self).handle
    }

    /// Add an entry: a name relative to the directory for a listing, a full path for a glob.
    /// DuckDB copies `metadata` and hands it back when it opens the entry.
    pub fn add_entry<P: FilePath + ?Sized>(
        &mut self,
        path: &P,
        file_type: FileType,
        metadata: Option<FileMetadataView<'_>>,
    ) -> Result<()> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_listing_add_entry,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            file_type.into(),
            metadata.map_or(core::ptr::null_mut(), |view| view.raw())
        )
    }

    /// A read-only view, to read the entries.
    pub fn as_view(&self) -> Result<FileListingView<'_>> {
        check_api_call!(ffi::duckdb_v2_file_listing_as_view, self.raw(), RET).map(|handle| FileListingView {
            handle,
            _marker: PhantomData,
        })
    }

    /// The number of entries.
    pub fn entry_count(&self) -> Result<usize> {
        self.as_view()?.entry_count()
    }

    /// The entry's name or full path, as a [`str`] or a [`Path`](std::path::Path).
    /// See [`FileListingView::entry_path`].
    pub fn entry_path<P: BorrowedPath + ?Sized>(&self, index: usize) -> Result<&P> {
        self.as_view()?.entry_path(index)
    }

    /// Whether the entry is a file, a directory or something else.
    pub fn entry_type(&self, index: usize) -> Result<FileType> {
        self.as_view()?.entry_type(index)
    }

    /// What the file system already knew about the entry when it was listed.
    pub fn entry_metadata(&self, index: usize) -> Result<FileMetadataView<'_>> {
        self.as_view()?.entry_metadata(index)
    }
}

/// A read-only view of the entries of a [`FileListing`], borrowed from it for `'a`.
///
/// Entries are read by index, from 0 up to [`entry_count`](Self::entry_count); an index beyond that is an error.
#[derive(Debug, AsRaw)]
pub struct FileListingView<'a> {
    pub(crate) handle: ffi::duckdb_v2_file_listing_view_handle,
    pub(crate) _marker: PhantomData<&'a ()>,
}

impl<'a> FileListingView<'a> {
    /// The number of entries.
    pub fn entry_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_file_listing_view_get_entry_count, self.raw(), RET).map(|x| x as usize)
    }

    /// What the file system already knew about the entry when it was listed.
    pub fn entry_metadata(&self, index: usize) -> Result<FileMetadataView<'a>> {
        check_api_call!(
            ffi::duckdb_v2_file_listing_view_get_entry_metadata,
            self.raw(),
            index as ffi::idx_t,
            RET
        )
        .map(|handle| FileMetadataView {
            handle,
            _owner: PhantomData,
        })
    }

    /// The entry's name relative to the listed directory, or its full path for a glob.
    /// Reading it as a [`str`] fails if it is not valid UTF-8; read it as a [`Path`](std::path::Path) to accept every name.
    pub fn entry_path<P: BorrowedPath + ?Sized>(&self, index: usize) -> Result<&'a P> {
        let path = check_api_call!(
            ffi::duckdb_v2_file_listing_view_get_entry_path,
            self.raw(),
            index as ffi::idx_t,
            RET,
            RET_2
        )?;
        let bytes = DuckDBStr::from_raw(path)
            .as_bytes()
            .ok_or_else(|| Error::api_error("entry path is NULL"))?;

        P::borrow_path_bytes(bytes)
    }

    /// Whether the entry is a file, a directory or something else.
    pub fn entry_type(&self, index: usize) -> Result<FileType> {
        check_api_call!(
            ffi::duckdb_v2_file_listing_view_get_entry_type,
            self.raw(),
            index as ffi::idx_t,
            RET
        )
        .map(FileType::try_from)?
    }
}
