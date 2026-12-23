//! User-defined file systems that DuckDB reads and writes through.
//!
//! Implement [`VirtualFileSystemCallbacks`] to open and read files, and register it with
//! [`VirtualFileSystemBuilder`]. Everything that touches files (`read_csv`, `COPY`, `ATTACH`, ...)
//! then uses it for the paths it claims, by prefix or through [`VirtualFileSystemClaimCallback`].
//!
//! Each further capability is a trait of its own, enabled by a `with_*` method on the builder:
//! DuckDB behaves differently when one is missing, for example treating a file system without
//! [`VirtualFileSystemWriteCallback`] as read-only.
//!
//! Most readers need the size of a file. Report it when opening the file, or through
//! [`VirtualFileSystemFileStatCallback`], which files that are written need.
//!
//! All I/O is positional: every read and write names its offset, and a file system keeps no cursor.
//!
//! ```
//! use duckdb_neo::{
//!     Error, Parameters, Result,
//!     environment::{Environment, StorageLocation},
//!     error::DuckDBError,
//!     file::FileMetadata,
//!     vfs::*,
//! };
//!
//! const CSV: &[u8] = b"answer\n42\n";
//!
//! struct Hello;
//!
//! impl VirtualFileSystemCallbacks for Hello {
//!     type File = ();
//!
//!     fn file_open(&self, input: VFSFileOpenInput<'_>) -> Result<OpenedFile<Self::File>> {
//!         if input.path() != "hello://world.csv" {
//!             return Err(Error {
//!                 code: DuckDBError::IoFileNotFound,
//!                 message: format!("no such file: {}", input.path()),
//!             });
//!         }
//!
//!         let mut metadata = FileMetadata::new()?;
//!         metadata.set_size(CSV.len())?;
//!         Ok(OpenedFile::new(()).metadata(metadata))
//!     }
//!
//!     fn file_read_at(
//!         &self,
//!         input: VFSFileReadAtInput<'_>,
//!         _file: &Self::File,
//!         output: &mut VFSReadBuffer<'_>,
//!     ) -> Result<()> {
//!         output.write(CSV.get(input.location()..).unwrap_or_default());
//!         Ok(())
//!     }
//! }
//!
//! # fn main() -> Result<()> {
//! let conn = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
//! VirtualFileSystemBuilder::new("hello", Hello).add_prefix("hello://").register(&conn)?;
//!
//! let mut result = conn.query("SELECT answer FROM read_csv('hello://world.csv')", Parameters::None)?;
//! let chunk = result.next_chunk()?.unwrap();
//! assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&42));
//! # Ok(())
//! # }
//! ```

mod abort;
mod builder;
mod claim;
mod create_directory;
mod file_stat;
mod glob;
mod info;
mod list;
mod move_file;
mod open;
mod read;
mod remove_directory;
mod remove_file;
mod stat;
mod truncate;
mod write;

use std::os::raw::c_void;

pub use abort::{VFSFileAbortInput, VirtualFileSystemAbortCallback};
pub use builder::VirtualFileSystemBuilder;
pub use claim::{VFSClaimInput, VirtualFileSystemClaimCallback};
pub use create_directory::{VFSCreateDirectoryInput, VirtualFileSystemCreateDirectoryCallback};
pub use file_stat::{VFSFileStatInput, VirtualFileSystemFileStatCallback};
pub use glob::{VFSGlobInput, VirtualFileSystemGlobCallback};
pub use list::{VFSListInput, VirtualFileSystemListCallback};
pub use move_file::{VFSMoveInput, VirtualFileSystemMoveCallback};
pub use open::{OpenedFile, VFSFileOpenInput};
pub use read::{VFSFileReadAtInput, VFSReadBuffer};
pub use remove_directory::{VFSRemoveDirectoryInput, VirtualFileSystemRemoveDirectoryCallback};
pub use remove_file::{VFSRemoveFileInput, VirtualFileSystemRemoveFileCallback};
pub use stat::{VFSStatInput, VirtualFileSystemStatCallback};
pub use truncate::{VFSFileTruncateInput, VirtualFileSystemTruncateCallback};
pub use write::{VFSFileWriteAtInput, VirtualFileSystemWriteCallback};

use crate::{Result, builder_helpers::CallbackData, ffi};
use info::{VFSInfo, vfs_input};

/// Opens files and reads from them.
///
/// Callbacks may run on several threads at once, also for one file when it is opened with
/// [`FileFlag::ParallelAccess`](crate::enums::FileFlag::ParallelAccess).
pub trait VirtualFileSystemCallbacks: Send + Sync + 'static {
    /// The state of one open file, dropped after it is closed.
    type File: Send + Sync + 'static;

    /// Open a file. Report a missing one as [`IoFileNotFound`](crate::error::DuckDBError::IoFileNotFound), and
    /// one an exclusive create finds as [`IoFileExists`](crate::error::DuckDBError::IoFileExists).
    fn file_open(&self, input: VFSFileOpenInput<'_>) -> Result<OpenedFile<Self::File>>;

    /// Write the bytes at [`VFSFileReadAtInput::location`] to `output`. Writing less than it holds is
    /// fine, as DuckDB asks again; writing nothing means the end of the file.
    fn file_read_at(
        &self,
        input: VFSFileReadAtInput<'_>,
        file: &Self::File,
        output: &mut VFSReadBuffer<'_>,
    ) -> Result<()>;

    /// Make written data durable. The default does nothing, for writes that are durable at once.
    fn file_sync(&self, _input: VFSFileSyncInput<'_>, _file: &Self::File) -> Result<()> {
        Ok(())
    }

    /// Publish a written file; called once, before `file` is dropped. The default does nothing.
    /// Errors are dropped when DuckDB destroys a file without closing it, as `DETACH` does.
    fn file_close(&self, _input: VFSFileCloseInput<'_>, _file: &mut Self::File) -> Result<()> {
        Ok(())
    }
}

vfs_input! {
    /// What [`VirtualFileSystemCallbacks::file_sync`] works with, valid for the callback.
    pub struct VFSFileSyncInput<'a>(ffi::duckdb_v2_vfs_file_sync_info_handle) {}
}

vfs_input! {
    /// What [`VirtualFileSystemCallbacks::file_close`] works with, valid for the callback.
    pub struct VFSFileCloseInput<'a>(ffi::duckdb_v2_vfs_file_close_info_handle) {}
}

/// # Safety
/// `file` must be the state a `file_open` of `T` returned, alive for `'a`.
unsafe fn file_ref<'a, T: VirtualFileSystemCallbacks>(file: *mut c_void) -> Result<&'a T::File> {
    unsafe { <&T::File>::from_ptr(file, "file data") }
}

/// # Safety
/// As for [`file_ref`], and no other reference to the state may be live.
unsafe fn file_mut<'a, T: VirtualFileSystemCallbacks>(file: *mut c_void) -> Result<&'a mut T::File> {
    unsafe { <&mut T::File>::from_ptr(file, "file data") }
}

fn file_sync_callback<T: VirtualFileSystemCallbacks>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_sync_info_handle,
    file: *mut c_void,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned.
    let file = unsafe { file_ref::<T>(file) }?;

    T::file_sync(info.user_data()?, VFSFileSyncInput { handle: op_info, info }, file)
}

fn file_close_callback<T: VirtualFileSystemCallbacks>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_close_info_handle,
    file: *mut c_void,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned, and runs no other callback on the file.
    let file = unsafe { file_mut::<T>(file) }?;

    T::file_close(info.user_data()?, VFSFileCloseInput { handle: op_info, info }, file)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
