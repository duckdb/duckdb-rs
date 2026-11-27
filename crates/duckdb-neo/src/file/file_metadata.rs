use core::marker::PhantomData;

use duckdb_loadable_macros::{AsRaw, DropHandle};

use crate::{
    Result, check_api_call, enums::FileType, error::Error, ffi, ffi_str::DuckDBStr, raw::RawExt, value::Value,
};

/// What is known about a file or directory: its type, size, modification time and version tag.
///
/// [`FileSystem::stat`](super::FileSystem::stat) reports the metadata of a path and
/// [`File::stat`](super::File::stat) that of an open file. A
/// [virtual file system](crate::vfs) creates its own with [`FileMetadata::new`] to tell DuckDB about its files.
///
/// Not every file system knows every field, so a getter returns `None` for what is unknown. Only the
/// type always has an answer: it is [`FileType::Regular`] unless set.
///
/// Metadata can also carry named values, set with [`set_value`](Self::set_value). DuckDB passes them on
/// without interpreting them, so a file system can use them for details of its own.
///
/// # Example
/// ```
/// use duckdb_neo::{enums::FileType, file::FileMetadata};
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let mut metadata = FileMetadata::new()?;
/// metadata.set_size(1024)?;
/// metadata.set_version_tag("v1")?;
///
/// assert_eq!(metadata.file_type()?, FileType::Regular);
/// assert_eq!(metadata.size()?, Some(1024));
/// assert_eq!(metadata.version_tag()?, Some("v1"));
/// assert_eq!(metadata.last_modified()?, None);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_metadata_destroy)]
pub struct FileMetadata {
    pub(super) handle: ffi::duckdb_v2_file_metadata_handle,
}

impl FileMetadata {
    pub fn new() -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_file_metadata_create, RET).map(|handle| Self { handle })
    }

    /// Give up ownership, for a callback that hands the metadata to DuckDB.
    pub(crate) fn into_handle(self) -> ffi::duckdb_v2_file_metadata_handle {
        core::mem::ManuallyDrop::new(self).handle
    }

    /// A read-only view, e.g. to pass to [`FileListing::add_entry`](super::FileListing::add_entry).
    pub fn as_view(&self) -> Result<FileMetadataView<'_>> {
        check_api_call!(ffi::duckdb_v2_file_metadata_as_view, self.raw(), RET).map(FileMetadataView::new)
    }

    /// Attach a named value, replacing any under that name; its meaning is up to the file system.
    pub fn set_value(&mut self, name: &str, value: &Value) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_file_metadata_set_value,
            self.raw(),
            name.as_ptr().cast(),
            name.len() as u64,
            value.raw()
        )
    }

    /// Replace everything this holds with a copy of `source`, named values included.
    pub fn copy(&mut self, source: &FileMetadataView<'_>) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_metadata_copy, self.raw(), source.raw())
    }

    /// What the path refers to; a regular file unless set.
    pub fn set_type(&mut self, file_type: FileType) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_metadata_set_type, self.raw(), file_type.into())
    }

    /// The size in bytes.
    pub fn set_size(&mut self, size: usize) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_metadata_set_size, self.raw(), size as u64)
    }

    /// The modification time in microseconds since the Unix epoch (UTC).
    pub fn set_last_modified(&mut self, timestamp: i64) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_metadata_set_last_modified, self.raw(), timestamp)
    }

    /// A tag that changes whenever the contents do, such as an ETag; it lets DuckDB validate its cache.
    pub fn set_version_tag(&mut self, tag: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_file_metadata_set_version_tag,
            self.raw(),
            tag.as_ptr().cast(),
            tag.len() as u64
        )
    }

    pub fn file_type(&self) -> Result<FileType> {
        self.as_view()?.file_type()
    }

    pub fn size(&self) -> Result<Option<usize>> {
        self.as_view()?.size()
    }

    pub fn last_modified(&self) -> Result<Option<i64>> {
        self.as_view()?.last_modified()
    }

    pub fn version_tag(&self) -> Result<Option<&str>> {
        self.as_view()?.version_tag()
    }

    pub fn value(&self, key: &str) -> Result<Option<Value>> {
        self.as_view()?.value(key)
    }
}

/// A read-only view of a file's metadata, borrowed from its owner for `'a`.
#[derive(Debug, Clone, Copy, AsRaw)]
pub struct FileMetadataView<'a> {
    pub(crate) handle: ffi::duckdb_v2_file_metadata_view_handle,
    pub(crate) _owner: PhantomData<&'a ()>,
}

impl<'a> FileMetadataView<'a> {
    /// `handle` must stay valid and its metadata unchanged for `'a`.
    pub(crate) fn new(handle: ffi::duckdb_v2_file_metadata_view_handle) -> Self {
        Self {
            handle,
            _owner: PhantomData,
        }
    }

    pub fn file_type(&self) -> Result<FileType> {
        check_api_call!(ffi::duckdb_v2_file_metadata_view_get_type, self.raw(), RET).map(|ft| ft.try_into())?
    }

    pub fn size(&self) -> Result<Option<usize>> {
        check_api_call!(ffi::duckdb_v2_file_metadata_view_get_size, self.raw(), RET, RET_2)
            .map(|(size, is_known)| if is_known { Some(size as usize) } else { None })
    }

    pub fn last_modified(&self) -> Result<Option<i64>> {
        check_api_call!(
            ffi::duckdb_v2_file_metadata_view_get_last_modified,
            self.raw(),
            RET,
            RET_2
        )
        .map(|(time, is_known)| if is_known { Some(time) } else { None })
    }

    pub fn version_tag(&self) -> Result<Option<&'a str>> {
        let mut is_known = false;
        let data = check_api_call!(
            ffi::duckdb_v2_file_metadata_view_get_version_tag,
            self.raw(),
            RET,
            RET_2,
            &mut is_known
        )
        .map(|(version_tag, len)| DuckDBStr::from_raw((version_tag, len)).as_str())?;

        if is_known {
            Ok(Some(data.ok_or(Error::api_error("version tag is NULL"))?))
        } else {
            Ok(None)
        }
    }

    pub fn value(&self, key: &str) -> Result<Option<Value>> {
        check_api_call!(
            ffi::duckdb_v2_file_metadata_view_get_value,
            self.raw(),
            key.as_ptr().cast(),
            key.len() as u64,
            RET
        )
        .map(|handle| if handle.is_null() { None } else { Some(Value { handle }) })
    }
}
