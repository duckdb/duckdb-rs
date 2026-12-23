use std::os::raw::c_void;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks, file_ref,
    info::{VFSInfo, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Shrinks open files, which databases and their write-ahead logs need. Enable it with
/// [`VirtualFileSystemBuilder::with_truncate`].
pub trait VirtualFileSystemTruncateCallback: VirtualFileSystemCallbacks {
    /// Cut the file down to [`VFSFileTruncateInput::size`] bytes.
    fn file_truncate(&self, input: VFSFileTruncateInput<'_>, file: &Self::File) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemTruncateCallback::file_truncate`] works with, valid for the callback.
    pub struct VFSFileTruncateInput<'a>(ffi::duckdb_v2_vfs_file_truncate_info_handle) {
        /// The new size in bytes, no larger than the current one.
        size: usize,
    }
}

fn file_truncate_callback<T: VirtualFileSystemTruncateCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_truncate_info_handle,
    file: *mut c_void,
    size: ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned.
    let file = unsafe { file_ref::<T>(file) }?;

    T::file_truncate(
        info.user_data()?,
        VFSFileTruncateInput {
            handle: op_info,
            info,
            size: size as usize,
        },
        file,
    )
}

impl<T: VirtualFileSystemTruncateCallback> VirtualFileSystemBuilder<T> {
    /// Shrink files through [`VirtualFileSystemTruncateCallback`].
    pub fn with_truncate(mut self) -> Self {
        self.callbacks.file_truncate = callback_trampoline! {
            T = VirtualFileSystemTruncateCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_truncate_info_handle,
                file: *mut c_void,
                size: ffi::idx_t,
            ),
            exec = file_truncate_callback,
        };
        self
    }
}
