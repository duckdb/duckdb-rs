//! File access through DuckDB's file system.

use std::{
    marker::PhantomData,
    path::{Path, PathBuf},
};

use duckdb_loadable_macros::{AsRaw, DropHandle, FromRaw};

use crate::{
    Result,
    builder_helpers::handle_unwind,
    check_api_call,
    enums::FileType,
    error::{DuckDBError, Error},
    ffi,
    ffi_str::DuckDBStr,
    links::{FileSystemLink, InstanceKeepAlive, KeepAlive},
    raw::RawExt,
    value::Value,
};

mod sealed {
    use crate::Result;

    pub trait PathBytes {
        fn path_bytes(&self) -> Result<&[u8]>;
    }

    pub trait FromPathBytes: Sized {
        fn from_path_bytes(bytes: Vec<u8>) -> Result<Self>;
    }
}

use sealed::{FromPathBytes, PathBytes};

/// A path accepted by [`FileSystem`]: a string or a [`Path`].
///
/// Methods that return paths return the kind they were given. Use strings for URLs such as `s3://bucket/data.csv`,
/// which [`Path`] operations can mangle. Use [`Path`] for local files, whose names need not be valid UTF-8.
pub trait FilePath: PathBytes {
    /// The path type returned for this input: [`String`] for strings, [`PathBuf`] for paths.
    type Owned: FromPathBytes;
}

impl FilePath for str {
    type Owned = String;
}

impl FilePath for String {
    type Owned = String;
}

impl FilePath for Path {
    type Owned = PathBuf;
}

impl FilePath for PathBuf {
    type Owned = PathBuf;
}

impl<P: FilePath + ?Sized> FilePath for &P {
    type Owned = P::Owned;
}

impl PathBytes for str {
    fn path_bytes(&self) -> Result<&[u8]> {
        Ok(self.as_bytes())
    }
}

impl PathBytes for String {
    fn path_bytes(&self) -> Result<&[u8]> {
        Ok(self.as_bytes())
    }
}

impl PathBytes for Path {
    #[cfg(unix)]
    fn path_bytes(&self) -> Result<&[u8]> {
        use std::os::unix::ffi::OsStrExt;

        Ok(self.as_os_str().as_bytes())
    }

    #[cfg(not(unix))]
    fn path_bytes(&self) -> Result<&[u8]> {
        self.to_str()
            .map(str::as_bytes)
            .ok_or_else(|| Error::invalid_input(format!("path is not valid Unicode: {}", self.display())))
    }
}

impl PathBytes for PathBuf {
    fn path_bytes(&self) -> Result<&[u8]> {
        self.as_path().path_bytes()
    }
}

impl<P: PathBytes + ?Sized> PathBytes for &P {
    fn path_bytes(&self) -> Result<&[u8]> {
        (**self).path_bytes()
    }
}

impl FromPathBytes for String {
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        String::from_utf8(bytes).map_err(|error| {
            Error::invalid_input(format!(
                "path is not valid UTF-8: {}; pass a `Path` instead of a string to get its exact name",
                String::from_utf8_lossy(error.as_bytes())
            ))
        })
    }
}

impl FromPathBytes for PathBuf {
    #[cfg(unix)]
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        use std::{ffi::OsString, os::unix::ffi::OsStringExt};

        Ok(OsString::from_vec(bytes).into())
    }

    #[cfg(not(unix))]
    fn from_path_bytes(bytes: Vec<u8>) -> Result<Self> {
        String::from_utf8(bytes).map(PathBuf::from).map_err(|error| {
            Error::invalid_input(format!(
                "path is not valid UTF-8: {}",
                String::from_utf8_lossy(error.as_bytes())
            ))
        })
    }
}

/// What is known about a file; every field is optional.
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_metadata_destroy)]
pub struct FileMetadata {
    handle: ffi::duckdb_v2_file_metadata_handle,
}

impl FileMetadata {
    pub fn new() -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_file_metadata_create, RET).map(|handle| Self { handle })
    }

    /// Give up ownership, for a callback that hands the metadata to DuckDB.
    pub(crate) fn into_handle(self) -> ffi::duckdb_v2_file_metadata_handle {
        std::mem::ManuallyDrop::new(self).handle
    }

    /// A read-only view, e.g. to pass to [`FileListing::add_entry`].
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
    #[raw]
    handle: ffi::duckdb_v2_file_metadata_view_handle,
    _owner: PhantomData<&'a ()>,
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

/// The entries of a directory listing or a glob expansion, in the order they are added.
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_listing_destroy)]
pub struct FileListing {
    handle: ffi::duckdb_v2_file_listing_handle,
}

impl FileListing {
    /// Create an empty listing.
    pub fn new() -> Result<Self> {
        check_api_call!(ffi::duckdb_v2_file_listing_create, RET).map(|handle| Self { handle })
    }

    /// Give up ownership, for a callback that hands the listing to DuckDB.
    pub(crate) fn into_handle(self) -> ffi::duckdb_v2_file_listing_handle {
        std::mem::ManuallyDrop::new(self).handle
    }

    /// Add an entry: a name relative to the directory for a listing, a full path for a glob.
    /// DuckDB copies `metadata` and hands it back when it opens the entry.
    pub fn add_entry(&mut self, path: &str, file_type: FileType, metadata: Option<FileMetadataView<'_>>) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_file_listing_add_entry,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            file_type.into(),
            metadata.map_or(std::ptr::null_mut(), |view| view.raw())
        )
    }
}

unsafe extern "C" fn copy_glob_callback(
    text: *const std::os::raw::c_char,
    text_length: ffi::idx_t,
    user_data: *mut std::os::raw::c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            if text.is_null() || user_data.is_null() {
                return Err(Error::api_error("NULL value in copy_glob_callback"));
            }

            // SAFETY: glob passes its live, exclusively borrowed output Vec as user_data.
            let items = unsafe { &mut *(user_data as *mut Vec<Vec<u8>>) };

            items.push(
                DuckDBStr::from_raw((text, text_length))
                    .as_bytes()
                    .unwrap_or_default()
                    .to_vec(),
            );

            Ok(())
        },
        err,
    );
}

unsafe extern "C" fn copy_path_callback(
    text: *const std::os::raw::c_char,
    text_length: ffi::idx_t,
    user_data: *mut std::os::raw::c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            if text.is_null() || user_data.is_null() {
                return Err(Error::api_error("NULL value in copy_path_callback"));
            }

            let path = unsafe { &mut *(user_data as *mut Vec<u8>) };
            path.extend_from_slice(DuckDBStr::from_raw((text, text_length)).as_bytes().unwrap_or_default());

            Ok(())
        },
        err,
    );
}

/// A borrowed handle to DuckDB's file system.
#[derive(Debug, AsRaw, FromRaw)]
pub struct FileSystem<'link> {
    handle: ffi::duckdb_v2_file_system_handle,
    instance: Option<KeepAlive>,
    _marker: PhantomData<&'link ()>,
}

impl<'link> FileSystem<'link> {
    /// Borrow the file system of a [`Connection`](crate::connection::Connection), [`Instance`](crate::instance::Instance), or [`Context`](crate::connection::Context).
    /// Connection/instance files keep their owner alive; context files may outlive the callback but not its connection.
    #[allow(private_bounds)]
    pub fn new<C: FileSystemLink + InstanceKeepAlive>(link: &'link C) -> Result<Self> {
        let handle = link.get_file_system()?;

        Ok(FileSystem {
            handle,
            instance: link.keep_alive(),
            _marker: PhantomData,
        })
    }

    /// Whether a file exists at `path`; directories return false.
    pub fn exists<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_exists,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Whether `path` names a remote file, determined without opening it or loading extensions.
    pub fn is_remote<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_is_remote,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Move a file within one file system; replacement and atomicity depend on that file system.
    pub fn move_item<F: FilePath + ?Sized, T: FilePath + ?Sized>(&self, from: &F, to: &T) -> Result<()> {
        let (from, to) = (from.path_bytes()?, to.path_bytes()?);

        check_api_call!(
            ffi::duckdb_v2_file_system_path_move,
            self.raw(),
            from.as_ptr().cast(),
            from.len() as u64,
            to.as_ptr().cast(),
            to.len() as u64,
        )
    }

    /// Remove a file, returning false if it does not exist.
    pub fn remove<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_remove,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Expand a path, replacing a leading `~` with the configured home directory.
    pub fn expand<P: FilePath + ?Sized>(&self, path: &P) -> Result<P::Owned> {
        let path = path.path_bytes()?;
        let mut expanded = Vec::<u8>::new();

        check_api_call!(
            ffi::duckdb_v2_file_system_path_expand,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            Some(copy_path_callback),
            (&raw mut expanded).cast::<std::os::raw::c_void>()
        )?;

        P::Owned::from_path_bytes(expanded)
    }

    /// List matching file paths in unspecified order; a literal path matches only if it exists.
    /// A string pattern fails if any match is not valid UTF-8; pass a [`Path`] to accept every name.
    pub fn glob<P: FilePath + ?Sized>(&self, pattern: &P) -> Result<Vec<P::Owned>> {
        let pattern = pattern.path_bytes()?;
        let mut items = Vec::<Vec<u8>>::new();

        check_api_call!(
            ffi::duckdb_v2_file_system_path_glob,
            self.raw(),
            pattern.as_ptr().cast(),
            pattern.len() as u64,
            Some(copy_glob_callback),
            (&raw mut items).cast::<std::os::raw::c_void>()
        )?;

        items.into_iter().map(P::Owned::from_path_bytes).collect()
    }
}

/// Configures how a path is opened through a DuckDB [`FileSystem`].
///
/// Access and creation flags are disabled by default and can be composed with
/// the builder methods before calling [`FileBuilder::open`].
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_metadata_destroy)]
pub struct FileBuilder<'link> {
    fs: &'link FileSystem<'link>,
    handle: ffi::duckdb_v2_file_metadata_handle,
    path: Vec<u8>,
    flags: Vec<ffi::DUCKDB_V2_FILE_FLAG>,
}

impl<'link> FileBuilder<'link> {
    /// Create a builder for `path` with no flags enabled.
    pub fn new<P: FilePath + ?Sized>(fs: &'link FileSystem<'link>, path: &P) -> Result<FileBuilder<'link>> {
        let path = path.path_bytes()?.to_vec();

        check_api_call!(ffi::duckdb_v2_file_metadata_create, RET).map(|handle| FileBuilder {
            fs,
            handle,
            path,
            flags: Vec::new(),
        })
    }

    /// Enable write access.
    pub fn write(mut self) -> Self {
        self.flags.push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_WRITE);
        self
    }

    /// Enable read access.
    pub fn read(mut self) -> Self {
        self.flags.push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_READ);
        self
    }

    /// Create the file when it does not exist.
    pub fn create(mut self) -> Self {
        self.flags.push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_CREATE);
        self
    }

    /// Create the file if missing, or truncate it to empty if it exists.
    pub fn create_new(mut self) -> Self {
        self.flags
            .push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_CREATE_NEW);
        self
    }

    /// Create the file only if it does not exist, failing if it already does.
    pub fn exclusive_create(self) -> Self {
        let mut builder = self.create();
        builder
            .flags
            .push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_EXCLUSIVE_CREATE);
        builder
    }

    /// Enable append mode.
    pub fn append(mut self) -> Self {
        self.flags.push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_APPEND);
        self
    }

    /// Hint that the file system should expect access at explicit offsets.
    /// This does not make [`File`] shareable between threads.
    pub fn parallel_access(mut self) -> Self {
        self.flags
            .push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_PARALLEL_ACCESS);
        self
    }

    /// Read through DuckDB's external file cache; do not combine with write or append.
    pub fn external_file_cache(mut self) -> Self {
        self.flags
            .push(ffi::DUCKDB_V2_FILE_FLAG::DUCKDB_V2_FILE_FLAG_EXTERNAL_FILE_CACHE);
        self
    }

    /// Attach a named hint for the file system that handles the path.
    ///
    /// Unrecognized names are ignored.
    pub fn set_value(self, name: &str, value: &Value) -> Result<Self> {
        check_api_call!(
            ffi::duckdb_v2_file_metadata_set_value,
            self.handle,
            name.as_ptr().cast(),
            name.len() as ffi::idx_t,
            value.raw()
        )?;
        Ok(self)
    }

    /// Open the path with the configured flags.
    pub fn open(self) -> Result<File> {
        let metadata = check_api_call!(ffi::duckdb_v2_file_metadata_as_view, self.handle, RET)?;
        File::open(self.fs, &self.path, &self.flags, metadata)
    }
}

/// An open file owned by the caller.
///
/// Reads and writes advance one shared byte position. A file opened through a
/// [`Context`](crate::connection::Context) may outlive the callback but not its connection.
///
/// # Example
/// ```
/// use duckdb_neo::environment::{Environment, StorageLocation};
/// use duckdb_neo::file::{FileSystem, FileBuilder};
///
/// # fn main() -> duckdb_neo::Result<()> {
/// let env = Environment::new()?;
/// let instance = env.open(StorageLocation::InMemory)?;
/// let conn = instance.connect()?;
/// let fs = FileSystem::new(&conn)?;
/// let dir = tempfile::tempdir().expect("failed to create example directory");
/// let path = dir.path().join("example.txt");
/// let file = FileBuilder::new(&fs, &path)?
///         .write()
///         .read()
///         .create()
///         .open()?;
/// file.write(b"DuckDB")?;
/// file.seek(0)?;
/// assert_eq!(file.read(6)?, b"DuckDB");
/// file.close()?;
/// # Ok(())
/// # }
/// ```
#[derive(Debug, AsRaw, DropHandle)]
#[drop_handle(ffi::duckdb_v2_file_destroy)]
pub struct File {
    handle: ffi::duckdb_v2_file_handle,
    // Keep the instance alive until the file handle is destroyed.
    _instance: Option<KeepAlive>,
}

// SAFETY: a `FileHandle` has no thread affinity. Not `Sync`: concurrent reads are only safe for
// files opened with `FILE_FLAG_PARALLEL_ACCESS`.
unsafe impl Send for File {}

impl File {
    /// Close the underlying file without destroying its handle.
    ///
    /// The handle is still destroyed on drop but cannot be read, written,
    /// or synchronized after this call.
    pub fn close(&self) -> crate::Result<()> {
        check_api_call!(ffi::duckdb_v2_file_close, self.handle)
    }

    pub(crate) fn open(
        fs: &FileSystem<'_>,
        path: &[u8],
        flags: &[ffi::DUCKDB_V2_FILE_FLAG],
        metadata: ffi::duckdb_v2_file_metadata_view_handle,
    ) -> crate::Result<Self> {
        check_api_call!(
            ffi::duckdb_v2_file_system_open,
            fs.handle,
            path.as_ptr().cast(),
            path.len() as u64,
            flags.as_ptr(),
            flags.len() as u64,
            metadata,
            RET
        )
        .map(|handle| File {
            handle,
            _instance: fs.instance.clone(),
        })
    }

    /// Read up to `len` bytes from the current position.
    pub fn read(&self, len: usize) -> Result<Vec<u8>> {
        let mut buffer = vec![0u8; len];
        let bytes_read = self.read_into(&mut buffer)?;
        buffer.truncate(bytes_read);
        Ok(buffer)
    }

    /// Read into `buffer` from the current position, returning the number of bytes read.
    pub fn read_into(&self, buffer: &mut [u8]) -> Result<usize> {
        let mut bytes_read: u64 = 0;

        check_api_call!(
            ffi::duckdb_v2_file_read,
            self.handle,
            buffer.as_mut_ptr() as *mut std::ffi::c_void,
            buffer.len() as u64,
            &raw mut bytes_read,
        )?;

        Ok(bytes_read as usize)
    }

    /// Set the current position to an absolute byte offset.
    pub fn seek(&self, position: usize) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_seek, self.handle, position as u64)
    }

    /// Return the file size in bytes.
    pub fn size(&self) -> Result<u64> {
        check_api_call!(ffi::duckdb_v2_file_size, self.handle, RET)
    }

    /// Flush buffered writes to persistent storage.
    pub fn sync(&self) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_sync, self.handle)
    }

    /// Return the current byte position.
    pub fn tell(&self) -> Result<u64> {
        check_api_call!(ffi::duckdb_v2_file_tell, self.handle, RET)
    }

    /// Write bytes at the current position and return the number written.
    pub fn write(&self, buffer: &[u8]) -> Result<usize> {
        let mut bytes_written: u64 = 0;

        check_api_call!(
            ffi::duckdb_v2_file_write,
            self.handle,
            buffer.as_ptr() as *const std::ffi::c_void,
            buffer.len() as u64,
            &raw mut bytes_written,
        )?;

        Ok(bytes_written as usize)
    }

    /// Read exactly `len` bytes from `position`; returns an error when not enough bytes could be read.
    pub fn read_at(&self, position: usize, len: usize) -> Result<Vec<u8>> {
        let mut buffer = vec![0u8; len];

        self.read_exact_at(position, &mut buffer)?;
        Ok(buffer)
    }

    /// Fill `buffer` from `position` without moving the cursor; a short read is an error.
    pub fn read_exact_at(&self, position: usize, buffer: &mut [u8]) -> Result<()> {
        let bytes_read = check_api_call!(
            ffi::duckdb_v2_file_read_at,
            self.handle,
            buffer.as_mut_ptr() as *mut std::ffi::c_void,
            buffer.len() as u64,
            position as u64,
            RET
        )?;

        if bytes_read as usize == buffer.len() {
            Ok(())
        } else {
            Err(Error {
                code: DuckDBError::IoEof,
                message: format!("read {bytes_read} of {} bytes at offset {position}", buffer.len()),
            })
        }
    }

    /// Write bytes at `position` without moving the cursor and return the number written.
    /// Extends the file when writing past its end.
    pub fn write_at(&self, position: usize, buffer: &[u8]) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_file_write_at,
            self.handle,
            buffer.as_ptr() as *const std::ffi::c_void,
            buffer.len() as u64,
            position as u64,
            RET
        )
        .map(|bytes_written| bytes_written as usize)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests {
    use std::path::{Path, PathBuf};

    use crate::{
        Parameters,
        environment::{Environment, StorageLocation},
        file::{FileBuilder, FileSystem},
    };

    #[test]
    fn test_file_builder_flags() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("flags.txt");
        let path = path.to_str().unwrap();
        let builder = || FileBuilder::new(&fs, path);

        assert!(builder()?.open().is_err());
        assert!(!std::path::Path::new(path).exists());

        let file = builder()?.write().read().exclusive_create().open()?;
        assert_eq!(file.write(b"ok")?, 2);
        file.seek(0)?;
        assert_eq!(file.read(2)?, b"ok");
        Ok(())
    }

    #[test]
    fn test_file_external_cache() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cached.txt");
        std::fs::write(&path, b"cached bytes").unwrap();

        let file = FileBuilder::new(&fs, path.to_str().unwrap())?
            .read()
            .external_file_cache()
            .open()?;
        assert_eq!(file.read(12)?, b"cached bytes");
        Ok(())
    }

    #[test]
    fn test_file_read_into() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("read-into.txt");
        std::fs::write(&path, b"abcdef").unwrap();
        let file = FileBuilder::new(&fs, path.to_str().unwrap())?.read().open()?;

        let mut buffer = [0; 4];
        assert_eq!(file.read_into(&mut buffer)?, 4);
        assert_eq!(&buffer, b"abcd");
        assert_eq!(file.read_into(&mut buffer)?, 2);
        assert_eq!(&buffer, b"efcd");
        assert_eq!(file.read_into(&mut buffer)?, 0);
        assert_eq!(file.read_into(&mut [])?, 0);
        assert_eq!(file.tell()?, 6);

        let position: usize = 1;
        file.read_exact_at(position, &mut buffer)?;
        assert_eq!(&buffer, b"bcde");
        assert_eq!(file.tell()?, 6);
        assert!(file.read_exact_at(4, &mut buffer).is_err());
        Ok(())
    }

    #[test]
    fn test_file_read() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let fs = FileSystem::new(&conn)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("read.txt");

        let file = FileBuilder::new(&fs, path.to_str().unwrap())?
            .write()
            .create_new()
            .read()
            .open()?;

        file.write("HELLO RUST CLIENT!".as_bytes())?;
        file.write_at(11, "DUCKDB".as_bytes())?;

        file.sync()?;

        file.seek(6)?;

        let res = file.read(4)?;

        let res = String::from_utf8(res).unwrap();

        assert_eq!(res, "RUST");

        assert_eq!(file.tell()?, 10);

        assert_eq!(file.size()?, 18);

        assert_eq!(String::from_utf8(file.read_at(11, 6)?).unwrap(), "DUCKDB");

        file.close()?;

        Ok(())
    }

    #[test]
    fn test_connection_file_keeps_connection_alive() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("keep-alive.txt");

        let file = {
            let fs = FileSystem::new(&conn)?;
            FileBuilder::new(&fs, path.to_str().unwrap())?
                .read()
                .write()
                .create()
                .open()?
        };

        drop(conn);
        drop(instance);
        drop(env);

        file.write(b"DuckDB")?;
        file.seek(0)?;
        assert_eq!(file.read(6)?, b"DuckDB");

        Ok(())
    }

    #[test]
    fn test_instance_file_keeps_instance_alive() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("instance-keep-alive.txt");
        let file = {
            let fs = FileSystem::new(&instance)?;
            FileBuilder::new(&fs, path.to_str().unwrap())?
                .read()
                .write()
                .create()
                .open()?
        };

        drop(instance);
        assert_eq!(env.instance_count()?, 1);
        file.write(b"alive")?;
        assert_eq!(file.read_at(0, 5)?, b"alive");
        drop(file);
        assert_eq!(env.instance_count()?, 0);
        Ok(())
    }

    #[test]
    fn test_connection_chunk_copy_keeps_database_alive() -> crate::Result<()> {
        use crate::{DuckDBType, data_chunk::DataChunk};

        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let copy = {
            let mut chunk = DataChunk::create(&conn, [i32::logical_type(&conn)?], true)?;
            let mut vector = chunk.get_vector_at_mut::<i32>(0)?;
            vector.set_size(1)?;
            vector.writer()?.set(0, &42)?;
            chunk.copy(&conn)?
        };

        drop(conn);
        drop(instance);
        drop(env);
        assert_eq!(copy.row_count()?, 1);
        assert_eq!(copy.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
        Ok(())
    }

    #[test]
    fn test_file_system_paths() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;

        let dir = tempfile::tempdir().unwrap();
        let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();

        for name in ["a.txt", "b.txt", "c.csv"] {
            FileBuilder::new(&fs, &path(name))?.write().create().open()?;
        }
        assert!(fs.exists(&path("a.txt"))?);
        assert!(!fs.exists(&path("missing.txt"))?);
        // A directory is not a file.
        assert!(!fs.exists(dir.path().to_str().unwrap())?);

        let mut matched = fs.glob(&path("*.txt"))?;
        matched.sort();
        assert_eq!(matched, [path("a.txt"), path("b.txt")]);
        assert!(fs.glob(&path("*.json"))?.is_empty());

        fs.move_item(&path("a.txt"), &path("moved.txt"))?;
        assert!(!fs.exists(&path("a.txt"))?);
        assert!(fs.exists(&path("moved.txt"))?);

        assert!(fs.remove(&path("moved.txt"))?);
        // Removing a missing file is not an error.
        assert!(!fs.remove(&path("moved.txt"))?);

        assert!(!fs.is_remote(&path("b.txt"))?);
        assert!(fs.is_remote("s3://bucket/data.parquet")?);

        Ok(())
    }

    #[test]
    fn test_file_open_modes_and_hints() -> crate::Result<()> {
        use crate::ToValue;

        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        let fs = FileSystem::new(&conn)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("modes.txt");
        let path = path.to_str().unwrap();
        assert!(FileBuilder::new(&fs, path)?.read().open().is_err());

        let file = FileBuilder::new(&fs, path)?.write().exclusive_create().open()?;
        file.write(b"abc")?;
        drop(file);
        assert!(FileBuilder::new(&fs, path)?.write().exclusive_create().open().is_err());

        let file = FileBuilder::new(&fs, path)?
            .write()
            .append()
            .set_value("unknown_hint", &42_i32.value(&conn)?)?
            .open()?;
        file.write(b"def")?;
        drop(file);
        assert_eq!(std::fs::read(path).unwrap(), b"abcdef");

        let file = FileBuilder::new(&fs, path)?.read().write().parallel_access().open()?;
        file.write_at(2, b"XY")?;
        assert_eq!(file.read_at(1, 4)?, b"bXYe");
        assert_eq!(file.tell()?, 0);
        assert!(file.read_at(6, 1).is_err());
        file.seek(6)?;
        assert!(file.read(1)?.is_empty());
        Ok(())
    }

    #[test]
    fn test_file_operations_after_close() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("closed.txt");
        let file = FileBuilder::new(&fs, path.to_str().unwrap())?
            .read()
            .write()
            .create()
            .open()?;
        file.close()?;

        assert!(file.read(1).is_err());
        assert!(file.read_at(0, 1).is_err());
        assert!(file.write(b"x").is_err());
        assert!(file.write_at(0, b"x").is_err());
        // Windows only records the seek position, so it succeeds after close.
        #[cfg(not(windows))]
        assert!(file.seek(0).is_err());
        #[cfg(windows)]
        assert!(file.seek(0).is_ok());
        assert!(file.sync().is_err());
        Ok(())
    }

    #[test]
    fn test_glob_callback_error() -> crate::Result<()> {
        use crate::{
            error::{Error, check_api_call_no_err},
            ffi,
        };

        let mut error = std::ptr::null_mut();
        // SAFETY: the byte argument and output slot are valid; invalid UTF-8 creates an owned error handle.
        let code = unsafe { ffi::duckdb_v2_validate_utf8(b"\xff".as_ptr().cast(), 1, &mut error) };
        assert_ne!(code, ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE);
        assert!(!error.is_null());
        // SAFETY: the callback rejects null inputs before dereferencing them; error is live.
        unsafe { super::copy_glob_callback(std::ptr::null(), 0, std::ptr::null_mut(), &mut error) };
        let mut code = ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE;
        check_api_call_no_err!(ffi::duckdb_v2_error_info_get_code, error, &mut code)?;
        assert_eq!(code, ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_API);
        // SAFETY: this test transfers ownership of the live error handle.
        let result = unsafe { Error::from_code_and_handle(code, &mut error) };
        assert!(result.message.contains("NULL value in copy_glob_callback"));
        Ok(())
    }

    #[test]
    fn test_file_system_expand() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        conn.execute("SET home_directory = '/duck/home'", Parameters::None)?;
        let fs = FileSystem::new(&conn)?;

        assert_eq!(fs.expand("~/data.csv")?, "/duck/home/data.csv");
        assert_eq!(fs.expand("/plain/data.csv")?, "/plain/data.csv");
        Ok(())
    }

    #[test]
    fn test_file_system_path_types() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        conn.execute("SET home_directory = '/duck/home'", Parameters::None)?;
        let fs = FileSystem::new(&conn)?;

        let dir = tempfile::tempdir().unwrap();
        let (first, second) = (dir.path().join("first.txt"), dir.path().join("second.txt"));
        FileBuilder::new(&fs, &first)?.write().create().open()?;
        assert!(fs.exists(first.as_path())?);

        // Each path picks its own type.
        fs.move_item(&first, second.to_str().unwrap())?;
        let matched: Vec<PathBuf> = fs.glob(&dir.path().join("*.txt"))?;
        assert_eq!(matched, [second]);
        assert!(fs.remove(&matched[0])?);

        let expanded: PathBuf = fs.expand(Path::new("~/data.csv"))?;
        assert_eq!(expanded, Path::new("/duck/home/data.csv"));

        // A reference to a reference works too.
        let url = "s3://bucket/data.parquet";
        assert!(fs.is_remote(&url)?);
        let expanded: String = fs.expand(url)?;
        assert_eq!(expanded, url);
        Ok(())
    }

    // macOS file systems reject names that are not valid UTF-8.
    #[cfg(target_os = "linux")]
    #[test]
    fn test_glob_non_utf8_name() -> crate::Result<()> {
        use std::os::unix::ffi::OsStrExt;

        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let fs = FileSystem::new(&instance)?;

        let dir = tempfile::tempdir().expect("failed to create test dir");
        let path = dir.path().join(std::ffi::OsStr::from_bytes(b"\xff.txt"));
        std::fs::write(&path, b"duck").expect("failed to write file");
        let pattern = dir.path().join("*.txt");

        let matched = fs.glob(&pattern)?;
        assert_eq!(matched, [path]);
        assert!(fs.exists(&matched[0])?);
        assert_eq!(FileBuilder::new(&fs, &matched[0])?.read().open()?.read(4)?, b"duck");

        let error = fs.glob(pattern.to_str().unwrap()).unwrap_err();
        assert_eq!(error.code, crate::error::DuckDBError::InputInvalid);
        assert!(error.message.contains("not valid UTF-8"), "{}", error.message);
        Ok(())
    }
}
