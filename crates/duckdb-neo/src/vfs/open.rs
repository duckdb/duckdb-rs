use alloc::vec::Vec;
use core::ffi::c_char;

use super::{
    VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{
    Result,
    builder_helpers::{from_raw_parts, into_opaque},
    check_api_call,
    enums::{FileFlag, FileProperty},
    ffi,
    file::{FileMetadata, FileMetadataView},
};

vfs_input! {
    /// What [`VirtualFileSystemCallbacks::file_open`] works with, valid for the callback.
    pub struct VFSFileOpenInput<'a>(ffi::duckdb_v2_vfs_file_open_info_handle) {
        /// The path to open.
        path: &'a str,
        /// Every flag the file is opened with, so an open with an unsupported one can be refused.
        flags: &'a [FileFlag],
        /// What a listing reported about the file, and the hints of the caller as named values.
        metadata: FileMetadataView<'a>,
    }
}

impl VFSFileOpenInput<'_> {
    /// Whether the file is opened with `flag`.
    pub fn has_flag(&self, flag: FileFlag) -> bool {
        self.flags.contains(&flag)
    }
}

/// An open file, as [`VirtualFileSystemCallbacks::file_open`] returns it.
#[derive(Debug)]
pub struct OpenedFile<F> {
    file: F,
    metadata: Option<FileMetadata>,
    seekable: bool,
    on_disk: bool,
}

impl<F> OpenedFile<F> {
    /// A seekable file that is not on local disk, with `file` as the state its callbacks receive.
    pub fn new(file: F) -> Self {
        Self {
            file,
            metadata: None,
            seekable: true,
            on_disk: false,
        }
    }

    /// Report what the open learned about the file, in place of [`VFSFileOpenInput::metadata`].
    /// Unused with a [`VirtualFileSystemFileStatCallback`](super::VirtualFileSystemFileStatCallback).
    pub fn metadata(mut self, metadata: FileMetadata) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Whether any offset can be read and written; otherwise each call continues where the last ended.
    pub fn seekable(mut self, seekable: bool) -> Self {
        self.seekable = seekable;
        self
    }

    /// Whether the file is on local disk, where random reads are cheap.
    pub fn on_disk(mut self, on_disk: bool) -> Self {
        self.on_disk = on_disk;
        self
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn file_open_callback<T: VirtualFileSystemCallbacks>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_file_open_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
    flags: *const ffi::DUCKDB_V2_FILE_FLAG,
    flag_count: ffi::idx_t,
    metadata: ffi::duckdb_v2_file_metadata_view_handle,
    out_metadata: *mut ffi::duckdb_v2_file_metadata_handle,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // SAFETY: DuckDB passes `flag_count` flags, valid for the callback.
    let flags: &[ffi::DUCKDB_V2_FILE_FLAG] = unsafe { from_raw_parts(flags, flag_count, "file flags") }?;
    let flags = flags
        .iter()
        .map(|&flag| flag.try_into())
        .collect::<Result<Vec<FileFlag>>>()?;

    let opened = T::file_open(
        info.user_data()?,
        VFSFileOpenInput {
            handle: op_info,
            info,
            path: path_str(path, path_length)?,
            flags: &flags,
            metadata: FileMetadataView::new(metadata),
        },
    )?;

    for (property, value) in [
        (FileProperty::IsSeekable, opened.seekable),
        (FileProperty::IsOnDisk, opened.on_disk),
    ] {
        check_api_call!(
            ffi::duckdb_v2_vfs_file_open_set_property,
            op_info,
            property.into(),
            value
        )?;
    }

    check_api_call!(
        ffi::duckdb_v2_vfs_file_open_set_data,
        op_info,
        &mut into_opaque(opened.file)
    )?;

    // Reporting empty metadata would replace what DuckDB already knows about the file.
    if let Some(metadata) = opened.metadata {
        // SAFETY: DuckDB passes a valid out parameter and takes ownership of what it holds.
        unsafe { out_metadata.write(metadata.into_handle()) };
    }

    Ok(())
}
