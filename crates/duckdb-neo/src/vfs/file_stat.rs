use std::os::raw::c_void;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks, file_ref,
    info::{VFSInfo, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi, file::FileMetadata};

/// Describes open files. Enable it with [`VirtualFileSystemBuilder::with_file_stat`].
///
/// Without it DuckDB goes by what the open reported, or else by what a listing did, and no longer
/// knows the size of a file once it is written.
pub trait VirtualFileSystemFileStatCallback: VirtualFileSystemCallbacks {
    /// The file's current size and, when known, its modification time and version tag.
    /// DuckDB calls this whenever it needs the size, so it should be cheap.
    fn file_stat(&self, input: VFSFileStatInput<'_>, file: &Self::File) -> Result<FileMetadata>;
}

vfs_input! {
    /// What [`VirtualFileSystemFileStatCallback::file_stat`] works with, valid for the callback.
    pub struct VFSFileStatInput<'a>(ffi::duckdb_v2_vfs_file_stat_info_handle) {}
}

fn file_stat_callback<T: VirtualFileSystemFileStatCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_stat_info_handle,
    file: *mut c_void,
    metadata: *mut ffi::duckdb_v2_file_metadata_handle,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned.
    let file = unsafe { file_ref::<T>(file) }?;

    let found = T::file_stat(info.user_data()?, VFSFileStatInput { handle: op_info, info }, file)?;

    // SAFETY: DuckDB passes a valid out parameter and takes ownership of what it holds.
    unsafe { metadata.write(found.into_handle()) };
    Ok(())
}

impl<T: VirtualFileSystemFileStatCallback> VirtualFileSystemBuilder<T> {
    /// Describe open files through [`VirtualFileSystemFileStatCallback`].
    pub fn with_file_stat(mut self) -> Self {
        self.callbacks.file_stat = callback_trampoline! {
            T = VirtualFileSystemFileStatCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_stat_info_handle,
                file: *mut c_void,
                metadata: *mut ffi::duckdb_v2_file_metadata_handle,
            ),
            exec = file_stat_callback,
        };
        self
    }
}
