use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Removes directories. Enable it with [`VirtualFileSystemBuilder::with_remove_directory`].
pub trait VirtualFileSystemRemoveDirectoryCallback: VirtualFileSystemCallbacks {
    /// Remove the directory and everything inside it. Report a missing one as
    /// [`IoFileNotFound`](crate::error::DuckDBError::IoFileNotFound), if it can be told from an empty one.
    fn remove_directory(&self, input: VFSRemoveDirectoryInput<'_>) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemRemoveDirectoryCallback::remove_directory`] works with, valid for the callback.
    pub struct VFSRemoveDirectoryInput<'a>(ffi::duckdb_v2_vfs_remove_directory_info_handle) {
        /// The directory to remove.
        path: &'a str,
    }
}

impl<T: VirtualFileSystemRemoveDirectoryCallback> VirtualFileSystemBuilder<T> {
    /// Remove directories through [`VirtualFileSystemRemoveDirectoryCallback`].
    pub fn with_remove_directory(mut self) -> Self {
        self.callbacks.remove_directory = callback_trampoline! {
            T = VirtualFileSystemRemoveDirectoryCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_remove_directory_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
            ),
            exec = remove_directory_callback,
        };
        self
    }
}

fn remove_directory_callback<T: VirtualFileSystemRemoveDirectoryCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_remove_directory_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);

    T::remove_directory(
        info.user_data()?,
        VFSRemoveDirectoryInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
        },
    )
}
