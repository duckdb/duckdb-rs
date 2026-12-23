use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi, file::FileListing};

/// Lists directories. Enable it with [`VirtualFileSystemBuilder::with_list`].
pub trait VirtualFileSystemListCallback: VirtualFileSystemCallbacks {
    /// The files and directories directly inside the path, by name relative to it. Report a missing
    /// directory as [`IoFileNotFound`](crate::error::DuckDBError::IoFileNotFound), if it can be told from an empty one.
    fn list(&self, input: VFSListInput<'_>) -> Result<FileListing>;
}

vfs_input! {
    /// What [`VirtualFileSystemListCallback::list`] works with, valid for the callback.
    pub struct VFSListInput<'a>(ffi::duckdb_v2_vfs_list_info_handle) {
        /// The directory to list.
        path: &'a str,
    }
}

impl<T: VirtualFileSystemListCallback> VirtualFileSystemBuilder<T> {
    /// List directories through [`VirtualFileSystemListCallback`].
    pub fn with_list(mut self) -> Self {
        self.callbacks.list = callback_trampoline! {
            T = VirtualFileSystemListCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_list_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
                listing: *mut ffi::duckdb_v2_file_listing_handle,
            ),
            exec = list_callback,
        };
        self
    }
}

fn list_callback<T: VirtualFileSystemListCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_list_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
    listing: *mut ffi::duckdb_v2_file_listing_handle,
) -> Result<()> {
    let info = VFSInfo::new(info);
    let entries = T::list(
        info.user_data()?,
        VFSListInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
        },
    )?;

    // SAFETY: DuckDB passes a valid out parameter and takes ownership of what it holds.
    unsafe { listing.write(entries.into_handle()) };
    Ok(())
}
