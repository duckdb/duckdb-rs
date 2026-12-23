use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Creates directories, which writing partitioned output needs. Enable it with
/// [`VirtualFileSystemBuilder::with_create_directory`].
pub trait VirtualFileSystemCreateDirectoryCallback: VirtualFileSystemCallbacks {
    /// Create the directory and any missing parents; one that exists is not an error.
    /// A file system without directories does nothing.
    fn create_directory(&self, input: VFSCreateDirectoryInput<'_>) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemCreateDirectoryCallback::create_directory`] works with, valid for the callback.
    pub struct VFSCreateDirectoryInput<'a>(ffi::duckdb_v2_vfs_create_directory_info_handle) {
        /// The directory to create.
        path: &'a str,
    }
}

fn create_directory_callback<T: VirtualFileSystemCreateDirectoryCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_create_directory_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);

    T::create_directory(
        info.user_data()?,
        VFSCreateDirectoryInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
        },
    )
}

impl<T: VirtualFileSystemCreateDirectoryCallback> VirtualFileSystemBuilder<T> {
    /// Create directories through [`VirtualFileSystemCreateDirectoryCallback`].
    pub fn with_create_directory(mut self) -> Self {
        self.callbacks.create_directory = callback_trampoline! {
            T = VirtualFileSystemCreateDirectoryCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_create_directory_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
            ),
            exec = create_directory_callback,
        };
        self
    }
}
