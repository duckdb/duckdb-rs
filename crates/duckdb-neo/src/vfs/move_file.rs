use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Moves files, which writing under a temporary name needs. Enable it with
/// [`VirtualFileSystemBuilder::with_move`].
pub trait VirtualFileSystemMoveCallback: VirtualFileSystemCallbacks {
    /// Move the file, replacing any target, atomically if possible. Report a missing source as
    /// [`IoFileNotFound`](crate::error::DuckDBError::IoFileNotFound).
    fn move_file(&self, input: VFSMoveInput<'_>) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemMoveCallback::move_file`] works with, valid for the callback.
    pub struct VFSMoveInput<'a>(ffi::duckdb_v2_vfs_move_info_handle) {
        /// The file to move.
        source: &'a str,
        /// The path to move it to, which this file system claims as well.
        target: &'a str,
    }
}

impl<T: VirtualFileSystemMoveCallback> VirtualFileSystemBuilder<T> {
    /// Move files through [`VirtualFileSystemMoveCallback`].
    pub fn with_move(mut self) -> Self {
        self.callbacks.move_file = callback_trampoline! {
            T = VirtualFileSystemMoveCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_move_info_handle,
                source: *const c_char,
                source_length: ffi::idx_t,
                target: *const c_char,
                target_length: ffi::idx_t,
            ),
            exec = move_file_callback,
        };
        self
    }
}

fn move_file_callback<T: VirtualFileSystemMoveCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_move_info_handle,
    source: *const c_char,
    source_length: ffi::idx_t,
    target: *const c_char,
    target_length: ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);

    T::move_file(
        info.user_data()?,
        VFSMoveInput {
            handle: op_info,
            info,
            source: path_str(source, source_length)?,
            target: path_str(target, target_length)?,
        },
    )
}
