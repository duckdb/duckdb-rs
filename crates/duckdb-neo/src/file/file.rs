use duckdb_loadable_macros::{AsRaw, DropHandle};

use super::{FilePath, FileStats, FileSystem};
use crate::{
    Result, check_api_call,
    error::{DuckDBError, Error},
    ffi,
    links::KeepAlive,
    raw::RawExt,
    value::Value,
};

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
    /// Close the file, reporting errors that dropping it would ignore.
    ///
    /// A closed file cannot be used again:
    ///
    /// ```compile_fail,E0382
    /// # fn example(file: duckdb_neo::file::File) -> duckdb_neo::Result<()> {
    /// file.close()?;
    /// file.read(1)?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn close(self) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_close, self.raw())
    }

    /// Abandon a partly written file. Closing or dropping it instead would publish what was written.
    ///
    /// A local file created with [`exclusive_create`](FileBuilder::exclusive_create) is removed, and an object
    /// store drops the upload. Other files are closed as usual and may be left partly written.
    pub fn abort(self) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_abort, self.raw())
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
        check_api_call!(ffi::duckdb_v2_file_seek, self.raw(), position as u64)
    }

    /// Return the file size in bytes.
    pub fn size(&self) -> Result<u64> {
        check_api_call!(ffi::duckdb_v2_file_size, self.raw(), RET)
    }

    /// Flush buffered writes to persistent storage.
    pub fn sync(&self) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_sync, self.raw())
    }

    /// Return the current byte position.
    pub fn tell(&self) -> Result<u64> {
        check_api_call!(ffi::duckdb_v2_file_tell, self.raw(), RET)
    }

    /// Return the file's current size and, when known, its modification time and version tag.
    pub fn stat(&self) -> Result<FileStats> {
        check_api_call!(ffi::duckdb_v2_file_stat, self.raw(), RET).map(|handle| FileStats { handle })
    }

    /// Shrink the file to `size` bytes, which must not exceed its current size.
    /// Requires write access, and fails if the file system cannot truncate.
    pub fn truncate(&self, size: usize) -> Result<()> {
        check_api_call!(ffi::duckdb_v2_file_truncate, self.raw(), size as u64,)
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
