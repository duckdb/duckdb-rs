use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Removes files, which overwriting them needs. Enable it with
/// [`VirtualFileSystemBuilder::with_remove_file`].
pub trait VirtualFileSystemRemoveFileCallback: VirtualFileSystemCallbacks {
    /// Remove the file. Report a missing one as [`IoFileNotFound`](crate::error::DuckDBError::IoFileNotFound).
    fn remove_file(&self, input: VFSRemoveFileInput<'_>) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemRemoveFileCallback::remove_file`] works with, valid for the callback.
    pub struct VFSRemoveFileInput<'a>(ffi::duckdb_v2_vfs_remove_file_info_handle) {
        /// The file to remove.
        path: &'a str,
    }
}

impl<T: VirtualFileSystemRemoveFileCallback> VirtualFileSystemBuilder<T> {
    /// Remove files through [`VirtualFileSystemRemoveFileCallback`].
    pub fn with_remove_file(mut self) -> Self {
        self.callbacks.remove_file = callback_trampoline! {
            T = VirtualFileSystemRemoveFileCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_remove_file_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
            ),
            exec = remove_file_callback,
        };
        self
    }
}

fn remove_file_callback<T: VirtualFileSystemRemoveFileCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_remove_file_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);

    T::remove_file(
        info.user_data()?,
        VFSRemoveFileInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
        },
    )
}
