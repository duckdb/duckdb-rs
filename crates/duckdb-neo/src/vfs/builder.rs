use alloc::{string::String, vec, vec::Vec};
use core::ffi::{c_char, c_void};

use super::{
    VirtualFileSystemCallbacks, file_close_callback, file_sync_callback, open::file_open_callback,
    read::file_read_at_callback,
};
use crate::{
    Result,
    builder_helpers::{OpaqueHandle, register_callback},
    check_api_call,
    connection::FunctionRegistrar,
    ffi,
    handles::VirtualFileSystemBuilderHandle,
    raw::RawExt,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) claim: ffi::duckdb_v2_vfs_claim_callback_fn,
    pub(super) stat: ffi::duckdb_v2_vfs_stat_callback_fn,
    pub(super) list: ffi::duckdb_v2_vfs_list_callback_fn,
    pub(super) glob: ffi::duckdb_v2_vfs_glob_callback_fn,
    pub(super) remove_file: ffi::duckdb_v2_vfs_remove_file_callback_fn,
    pub(super) create_directory: ffi::duckdb_v2_vfs_create_directory_callback_fn,
    pub(super) remove_directory: ffi::duckdb_v2_vfs_remove_directory_callback_fn,
    pub(super) move_file: ffi::duckdb_v2_vfs_move_callback_fn,
    pub(super) file_write_at: ffi::duckdb_v2_vfs_file_write_at_callback_fn,
    pub(super) file_abort: ffi::duckdb_v2_vfs_file_abort_callback_fn,
    pub(super) file_stat: ffi::duckdb_v2_vfs_file_stat_callback_fn,
    pub(super) file_truncate: ffi::duckdb_v2_vfs_file_truncate_callback_fn,
}

/// Builds and registers a virtual file system.
///
/// It needs a prefix or a [`claim`](Self::with_claim) callback to be used for any path. When
/// several file systems claim a path, the one registered last handles it.
#[derive(Debug)]
pub struct VirtualFileSystemBuilder<T: VirtualFileSystemCallbacks> {
    name: String,
    prefixes: Vec<String>,
    user_data: OpaqueHandle<T>,
    pub(super) callbacks: OptionalCallbacks,
}

impl<T: VirtualFileSystemCallbacks> VirtualFileSystemBuilder<T> {
    /// Create a builder for a file system whose `name` is unique in the instance.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            prefixes: vec![],
            user_data: OpaqueHandle::new(implementation),
            callbacks: OptionalCallbacks::default(),
        }
    }

    /// Claim every path that starts with `prefix`, such as `mem://`. Can be called several times.
    pub fn add_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.prefixes.push(prefix.into());
        self
    }

    fn build(&self, handle: &VirtualFileSystemBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_vfs_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_vfs_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        for prefix in &self.prefixes {
            check_api_call!(
                ffi::duckdb_v2_vfs_add_prefix,
                handle.raw(),
                prefix.as_ptr().cast(),
                prefix.len() as u64
            )?;
        }

        self.register_required_callbacks(handle)?;
        self.register_optional_callbacks(handle)
    }

    fn register_required_callbacks(&self, handle: &VirtualFileSystemBuilderHandle) -> Result<()> {
        register_callback! {
            T = VirtualFileSystemCallbacks,
            cb = ffi::duckdb_v2_vfs_set_file_open_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_open_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
                flags: *const ffi::DUCKDB_V2_FILE_FLAG,
                flag_count: ffi::idx_t,
                metadata: ffi::duckdb_v2_file_metadata_view_handle,
                out_metadata: *mut ffi::duckdb_v2_file_metadata_handle,
            ),
            exec = file_open_callback,
        }?;

        register_callback! {
            T = VirtualFileSystemCallbacks,
            cb = ffi::duckdb_v2_vfs_set_file_read_at_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_read_at_info_handle,
                file: *mut c_void,
                buffer: *mut c_void,
                buffer_size: ffi::idx_t,
                location: ffi::idx_t,
                bytes_read: *mut ffi::idx_t,
            ),
            exec = file_read_at_callback,
        }?;

        register_callback! {
            T = VirtualFileSystemCallbacks,
            cb = ffi::duckdb_v2_vfs_set_file_sync_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_sync_info_handle,
                file: *mut c_void,
            ),
            exec = file_sync_callback,
        }?;

        register_callback! {
            T = VirtualFileSystemCallbacks,
            cb = ffi::duckdb_v2_vfs_set_file_close_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_file_close_info_handle,
                file: *mut c_void,
            ),
            exec = file_close_callback,
        }
    }

    fn register_optional_callbacks(&self, handle: &VirtualFileSystemBuilderHandle) -> Result<()> {
        let OptionalCallbacks {
            claim,
            stat,
            list,
            glob,
            remove_file,
            create_directory,
            remove_directory,
            move_file,
            file_write_at,
            file_abort,
            file_stat,
            file_truncate,
        } = self.callbacks;
        let handle = handle.raw();

        check_api_call!(ffi::duckdb_v2_vfs_set_claim_callback, handle, claim)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_stat_callback, handle, stat)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_list_callback, handle, list)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_glob_callback, handle, glob)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_remove_file_callback, handle, remove_file)?;
        check_api_call!(
            ffi::duckdb_v2_vfs_set_create_directory_callback,
            handle,
            create_directory
        )?;
        check_api_call!(
            ffi::duckdb_v2_vfs_set_remove_directory_callback,
            handle,
            remove_directory
        )?;
        check_api_call!(ffi::duckdb_v2_vfs_set_move_callback, handle, move_file)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_file_write_at_callback, handle, file_write_at)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_file_abort_callback, handle, file_abort)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_file_stat_callback, handle, file_stat)?;
        check_api_call!(ffi::duckdb_v2_vfs_set_file_truncate_callback, handle, file_truncate)
    }

    /// Register on the instance for as long as it is open; fails without a prefix or claim callback,
    /// or for a name that is empty or taken.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_vfs_handle()?;
        self.build(&handle)?;
        check_api_call!(ffi::duckdb_v2_vfs_register, handle.raw())
    }
}
