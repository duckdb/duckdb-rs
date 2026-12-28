use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi, file::FileMetadata};

/// Looks up paths without opening them. Enable it with [`VirtualFileSystemBuilder::with_stat`].
///
/// Without it DuckDB opens a file or lists a directory to learn whether it exists.
pub trait VirtualFileSystemStatCallback: VirtualFileSystemCallbacks {
    /// What is known about the path, or `None` when it does not exist. Set the type of a directory;
    /// a path without a type is a regular file.
    fn stat(&self, input: VFSStatInput<'_>) -> Result<Option<FileMetadata>>;
}

vfs_input! {
    /// What [`VirtualFileSystemStatCallback::stat`] works with, valid for the callback.
    pub struct VFSStatInput<'a>(ffi::duckdb_v2_vfs_stat_info_handle) {
        /// The path to look up.
        path: &'a str,
    }
}

impl<T: VirtualFileSystemStatCallback> VirtualFileSystemBuilder<T> {
    /// Look up paths through [`VirtualFileSystemStatCallback`].
    pub fn with_stat(mut self) -> Self {
        self.callbacks.stat = callback_trampoline! {
            T = VirtualFileSystemStatCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_stat_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
                metadata: *mut ffi::duckdb_v2_file_metadata_handle,
                exists: *mut bool,
            ),
            exec = stat_callback,
        };
        self
    }
}

fn stat_callback<T: VirtualFileSystemStatCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_stat_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
    metadata: *mut ffi::duckdb_v2_file_metadata_handle,
    exists: *mut bool,
) -> Result<()> {
    let info = VFSInfo::new(info);
    let found = T::stat(
        info.user_data()?,
        VFSStatInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
        },
    )?;

    if let Some(found) = found {
        // SAFETY: DuckDB passes valid out parameters and takes ownership of the metadata.
        unsafe {
            metadata.write(found.into_handle());
            exists.write(true);
        }
    }

    Ok(())
}
