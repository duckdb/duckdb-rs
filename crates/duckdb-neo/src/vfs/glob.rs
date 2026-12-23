use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi, file::FileListing};

/// Resolves patterns to files. Enable it with [`VirtualFileSystemBuilder::with_glob`].
///
/// Without it every path names exactly one file, whatever characters it holds.
pub trait VirtualFileSystemGlobCallback: VirtualFileSystemCallbacks {
    /// The full path of every file the pattern matches, or an empty listing. Every path DuckDB reads goes
    /// through here, so a path without a pattern matches the file it names, if there is one.
    fn glob(&self, input: VFSGlobInput<'_>) -> Result<FileListing>;
}

vfs_input! {
    /// What [`VirtualFileSystemGlobCallback::glob`] works with, valid for the callback.
    pub struct VFSGlobInput<'a>(ffi::duckdb_v2_vfs_glob_info_handle) {
        /// The pattern or path, as the user wrote it.
        pattern: &'a str,
    }
}

impl<T: VirtualFileSystemGlobCallback> VirtualFileSystemBuilder<T> {
    /// Resolve patterns through [`VirtualFileSystemGlobCallback`].
    pub fn with_glob(mut self) -> Self {
        self.callbacks.glob = callback_trampoline! {
            T = VirtualFileSystemGlobCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_glob_info_handle,
                pattern: *const c_char,
                pattern_length: ffi::idx_t,
                listing: *mut ffi::duckdb_v2_file_listing_handle,
            ),
            exec = glob_callback,
        };
        self
    }
}

fn glob_callback<T: VirtualFileSystemGlobCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_glob_info_handle,
    pattern: *const c_char,
    pattern_length: ffi::idx_t,
    listing: *mut ffi::duckdb_v2_file_listing_handle,
) -> Result<()> {
    let info = VFSInfo::new(info);
    let entries = T::glob(
        info.user_data()?,
        VFSGlobInput {
            handle: op_info,
            info,
            pattern: path_str(pattern, pattern_length)?,
        },
    )?;

    // SAFETY: DuckDB passes a valid out parameter and takes ownership of what it holds.
    unsafe { listing.write(entries.into_handle()) };
    Ok(())
}
