use std::os::raw::c_void;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks, file_mut,
    info::{VFSInfo, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Discards files whose write failed. Enable it with [`VirtualFileSystemBuilder::with_abort`].
///
/// Without it DuckDB closes such a file as usual, which can leave a partial file behind.
pub trait VirtualFileSystemAbortCallback: VirtualFileSystemCallbacks {
    /// Discard the file instead of publishing it, called in place of
    /// [`file_close`](VirtualFileSystemCallbacks::file_close).
    fn file_abort(&self, input: VFSFileAbortInput<'_>, file: &mut Self::File) -> Result<()>;
}

vfs_input! {
    /// What [`VirtualFileSystemAbortCallback::file_abort`] works with, valid for the callback.
    pub struct VFSFileAbortInput<'a>(ffi::duckdb_v2_vfs_file_abort_info_handle) {}
}

fn file_abort_callback<T: VirtualFileSystemAbortCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_abort_info_handle,
    file: *mut c_void,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned, and runs no other callback on the file.
    let file = unsafe { file_mut::<T>(file) }?;

    T::file_abort(info.user_data()?, VFSFileAbortInput { handle: op_info, info }, file)
}

impl<T: VirtualFileSystemAbortCallback> VirtualFileSystemBuilder<T> {
    /// Discard files whose write failed through [`VirtualFileSystemAbortCallback`].
    pub fn with_abort(mut self) -> Self {
        self.callbacks.file_abort = callback_trampoline! {
            T = VirtualFileSystemAbortCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_abort_info_handle,
                file: *mut c_void,
            ),
            exec = file_abort_callback,
        };
        self
    }
}
