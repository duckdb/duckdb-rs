use std::os::raw::c_void;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks, file_ref,
    info::{VFSInfo, vfs_input},
};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, from_raw_parts},
    ffi,
};

/// Writes files. Enable it with [`VirtualFileSystemBuilder::with_write`]; without it the file
/// system is read-only.
pub trait VirtualFileSystemWriteCallback: VirtualFileSystemCallbacks {
    /// Write [`VFSFileWriteAtInput::data`], extending the file if needed, and return how many bytes were
    /// written. Fewer is fine, as DuckDB writes the rest again; zero fails the write.
    fn file_write_at(&self, input: VFSFileWriteAtInput<'_>, file: &Self::File) -> Result<usize>;
}

vfs_input! {
    /// What [`VirtualFileSystemWriteCallback::file_write_at`] works with, valid for the callback.
    pub struct VFSFileWriteAtInput<'a>(ffi::duckdb_v2_vfs_file_write_at_info_handle) {
        /// The bytes to write.
        data: &'a [u8],
        /// The byte offset to write at, also for a file opened to append.
        location: usize,
    }
}

impl<T: VirtualFileSystemWriteCallback> VirtualFileSystemBuilder<T> {
    /// Make the file system writable through [`VirtualFileSystemWriteCallback`].
    pub fn with_write(mut self) -> Self {
        self.callbacks.file_write_at = callback_trampoline! {
            T = VirtualFileSystemWriteCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_write_at_info_handle,
                file: *mut c_void,
                buffer: *const c_void,
                buffer_size: ffi::idx_t,
                location: ffi::idx_t,
                bytes_written: *mut ffi::idx_t,
            ),
            exec = file_write_at_callback,
        };
        self
    }
}

#[allow(clippy::too_many_arguments)]
fn file_write_at_callback<T: VirtualFileSystemWriteCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_write_at_info_handle,
    file: *mut c_void,
    buffer: *const c_void,
    buffer_size: ffi::idx_t,
    location: ffi::idx_t,
    bytes_written: *mut ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned.
    let file = unsafe { file_ref::<T>(file) }?;

    let written = T::file_write_at(
        info.user_data()?,
        VFSFileWriteAtInput {
            handle: op_info,
            info,
            // SAFETY: DuckDB passes `buffer_size` bytes, valid for the callback.
            data: unsafe { from_raw_parts(buffer, buffer_size, "write buffer") }?,
            location: location as usize,
        },
        file,
    )?;

    // SAFETY: DuckDB passes a valid out parameter.
    unsafe { bytes_written.write(written as ffi::idx_t) };
    Ok(())
}
