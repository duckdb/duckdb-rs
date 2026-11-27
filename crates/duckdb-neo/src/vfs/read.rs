use alloc::format;
use core::ffi::c_void;

use super::{
    VirtualFileSystemCallbacks, file_ref,
    info::{VFSInfo, vfs_input},
};
use crate::{Error, Result, builder_helpers::from_raw_parts, ffi};

vfs_input! {
    /// What [`VirtualFileSystemCallbacks::file_read_at`] works with, valid for the callback.
    pub struct VFSFileReadAtInput<'a>(ffi::duckdb_v2_vfs_file_read_at_info_handle) {
        /// The byte offset to read from; for a file that is not seekable, where the last read ended.
        location: usize,
    }
}

/// Where [`VirtualFileSystemCallbacks::file_read_at`] puts the bytes it reads.
/// It counts them, which tells DuckDB how many were read.
#[derive(Debug)]
pub struct VFSReadBuffer<'a> {
    buffer: &'a mut [u8],
    written: usize,
}

impl<'a> VFSReadBuffer<'a> {
    pub(super) fn new(buffer: &'a mut [u8]) -> Self {
        Self { buffer, written: 0 }
    }

    /// How many more bytes fit.
    pub fn remaining(&self) -> usize {
        self.buffer.len() - self.written
    }

    /// How many bytes were written so far.
    pub fn written(&self) -> usize {
        self.written
    }

    /// Append as much of `data` as fits, returning how many bytes that was.
    pub fn write(&mut self, data: &[u8]) -> usize {
        let count = data.len().min(self.remaining());
        self.buffer[self.written..][..count].copy_from_slice(&data[..count]);
        self.written += count;
        count
    }

    /// Let `read` fill the remaining space in place and return how many bytes it wrote, like
    /// [`Read::read`](std::io::Read::read). The space holds arbitrary bytes before that.
    pub fn write_with(&mut self, read: impl FnOnce(&mut [u8]) -> Result<usize>) -> Result<usize> {
        let count = read(&mut self.buffer[self.written..])?;
        if count > self.remaining() {
            return Err(Error::invalid_input(format!(
                "read reported {count} bytes for a buffer of {}",
                self.remaining()
            )));
        }
        self.written += count;
        Ok(count)
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn file_read_at_callback<T: VirtualFileSystemCallbacks>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_read_at_info_handle,
    file: *mut c_void,
    buffer: *mut c_void,
    buffer_size: ffi::idx_t,
    location: ffi::idx_t,
    bytes_read: *mut ffi::idx_t,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes the state `file_open` returned.
    let file = unsafe { file_ref::<T>(file) }?;
    // SAFETY: DuckDB passes a buffer of `buffer_size` bytes that only this callback uses.
    let mut output = VFSReadBuffer::new(unsafe { from_raw_parts(buffer, buffer_size, "read buffer") }?);

    T::file_read_at(
        info.user_data()?,
        VFSFileReadAtInput {
            handle: op_info,
            info,
            location: location as usize,
        },
        file,
        &mut output,
    )?;

    // SAFETY: DuckDB passes a valid out parameter.
    unsafe { bytes_read.write(output.written() as ffi::idx_t) };
    Ok(())
}
