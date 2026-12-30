use alloc::vec::Vec;
use core::marker::PhantomData;

use duckdb_loadable_macros::{AsRaw, FromRaw};

use super::{FilePath, sealed::FromPathBytes};
use crate::{
    Result,
    builder_helpers::handle_unwind,
    check_api_call,
    error::Error,
    ffi,
    ffi_str::DuckDBStr,
    file::{FileListing, FileMetadata},
    links::{FileSystemLink, InstanceKeepAlive, KeepAlive},
    raw::RawExt,
};

pub(super) unsafe extern "C" fn copy_glob_callback(
    text: *const core::ffi::c_char,
    text_length: ffi::idx_t,
    user_data: *mut core::ffi::c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            if text.is_null() || user_data.is_null() {
                return Err(Error::api_error("NULL value in copy_glob_callback"));
            }

            // SAFETY: glob passes its live, exclusively borrowed output Vec as user_data.
            let items = unsafe { &mut *(user_data as *mut Vec<Vec<u8>>) };

            items.push(
                DuckDBStr::from_raw((text, text_length))
                    .as_bytes()
                    .unwrap_or_default()
                    .to_vec(),
            );

            Ok(())
        },
        err,
    );
}

unsafe extern "C" fn copy_path_callback(
    text: *const core::ffi::c_char,
    text_length: ffi::idx_t,
    user_data: *mut core::ffi::c_void,
    err: *mut ffi::duckdb_v2_error_info_handle,
) {
    handle_unwind(
        || {
            if text.is_null() || user_data.is_null() {
                return Err(Error::api_error("NULL value in copy_path_callback"));
            }

            let path = unsafe { &mut *(user_data as *mut Vec<u8>) };
            path.extend_from_slice(DuckDBStr::from_raw((text, text_length)).as_bytes().unwrap_or_default());

            Ok(())
        },
        err,
    );
}

/// A borrowed handle to DuckDB's file system.
#[derive(Debug, AsRaw, FromRaw)]
pub struct FileSystem<'link> {
    pub(super) handle: ffi::duckdb_v2_file_system_handle,
    pub(super) instance: Option<KeepAlive>,
    _marker: PhantomData<&'link ()>,
}

impl<'link> FileSystem<'link> {
    /// Borrow the file system of a [`Connection`](crate::connection::Connection), [`Instance`](crate::instance::Instance), or [`Context`](crate::connection::Context).
    /// Connection/instance files keep their owner alive; context files may outlive the callback but not its connection.
    #[allow(private_bounds)]
    pub fn new<C: FileSystemLink + InstanceKeepAlive>(link: &'link C) -> Result<Self> {
        let handle = link.get_file_system()?;

        Ok(FileSystem {
            handle,
            instance: link.keep_alive(),
            _marker: PhantomData,
        })
    }

    /// Whether a file exists at `path`; directories return false.
    pub fn exists<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_exists,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Whether `path` names a remote file, determined without opening it or loading extensions.
    pub fn is_remote<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_is_remote,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Move a file within one file system; replacement and atomicity depend on that file system.
    pub fn move_item<F: FilePath + ?Sized, T: FilePath + ?Sized>(&self, from: &F, to: &T) -> Result<()> {
        let (from, to) = (from.path_bytes()?, to.path_bytes()?);

        check_api_call!(
            ffi::duckdb_v2_file_system_path_move,
            self.raw(),
            from.as_ptr().cast(),
            from.len() as u64,
            to.as_ptr().cast(),
            to.len() as u64,
        )
    }

    /// Remove a file, returning false if it does not exist.
    pub fn remove<P: FilePath + ?Sized>(&self, path: &P) -> Result<bool> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_path_remove,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
    }

    /// Expand a path, replacing a leading `~` with the configured home directory.
    pub fn expand<P: FilePath + ?Sized>(&self, path: &P) -> Result<P::Owned> {
        let path = path.path_bytes()?;
        let mut expanded = Vec::<u8>::new();

        check_api_call!(
            ffi::duckdb_v2_file_system_path_expand,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            Some(copy_path_callback),
            (&raw mut expanded).cast::<core::ffi::c_void>()
        )?;

        P::Owned::from_path_bytes(expanded)
    }

    /// List matching file paths in unspecified order; a literal path matches only if it exists.
    /// A string pattern fails if any match is not valid UTF-8; pass a [`Path`](std::path::Path) to accept every name.
    pub fn glob<P: FilePath + ?Sized>(&self, pattern: &P) -> Result<Vec<P::Owned>> {
        let pattern = pattern.path_bytes()?;
        let mut items = Vec::<Vec<u8>>::new();

        check_api_call!(
            ffi::duckdb_v2_file_system_path_glob,
            self.raw(),
            pattern.as_ptr().cast(),
            pattern.len() as u64,
            Some(copy_glob_callback),
            (&raw mut items).cast::<core::ffi::c_void>()
        )?;

        items.into_iter().map(P::Owned::from_path_bytes).collect()
    }

    /// Create a directory and any missing parents; an existing directory is not an error.
    pub fn create_directory<P: FilePath + ?Sized>(&self, path: &P) -> Result<()> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_create_directory,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64
        )
    }

    /// List the files and directories directly inside a directory, by name relative to it.
    /// A missing directory is an error, except on file systems without directories, where it is empty.
    pub fn list_directory<P: FilePath + ?Sized>(&self, path: &P) -> Result<FileListing> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_list,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET
        )
        .map(|handle| FileListing { handle })
    }

    /// Remove a directory and everything inside it.
    /// A missing directory is an error, except on file systems without directories.
    pub fn remove_directory<P: FilePath + ?Sized>(&self, path: &P) -> Result<()> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_remove_directory,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64
        )
    }

    /// Look up a file or directory without opening it, returning `None` if nothing exists at `path`.
    pub fn stat<P: FilePath + ?Sized>(&self, path: &P) -> Result<Option<FileMetadata>> {
        let path = path.path_bytes()?;

        check_api_call!(
            ffi::duckdb_v2_file_system_stat,
            self.raw(),
            path.as_ptr().cast(),
            path.len() as u64,
            RET,
            RET_2
        )
        .map(|(handle, exists)| if exists { Some(FileMetadata { handle }) } else { None })
    }
}
