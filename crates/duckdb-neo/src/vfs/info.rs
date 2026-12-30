use alloc::{format, string::String};
use core::{cell::OnceCell, ffi::c_char, marker::PhantomData};

use crate::{
    Error, Result, builder_helpers::get_callback_data, check_api_call, connection::Context, ffi, ffi_str::DuckDBStr,
    file::FileSystem, raw::FromRaw,
};

/// What every callback receives about the operation it serves.
#[derive(Debug)]
pub(super) struct VFSInfo<'a> {
    handle: ffi::duckdb_v2_vfs_info_handle,
    context: OnceCell<Option<Context>>,
    _callback: PhantomData<&'a ()>,
}

impl<'a> VFSInfo<'a> {
    pub(super) fn new(handle: ffi::duckdb_v2_vfs_info_handle) -> Self {
        Self {
            handle,
            context: OnceCell::new(),
            _callback: PhantomData,
        }
    }

    pub(super) fn user_data<T>(&self) -> Result<&'a T> {
        get_callback_data!(&'a T, ffi::duckdb_v2_vfs_info_get_user_data, self.handle)
    }

    pub(super) fn file_system(&self) -> Result<FileSystem<'a>> {
        check_api_call!(ffi::duckdb_v2_vfs_info_get_file_system, self.handle, RET)
            // SAFETY: the file system is borrowed and outlives the callback.
            .map(|handle| unsafe { FileSystem::from_raw(handle) })
    }

    pub(super) fn context(&self) -> Result<Option<&Context>> {
        if self.context.get().is_none() {
            let handle = check_api_call!(ffi::duckdb_v2_vfs_info_try_get_context, self.handle, RET)?;
            // SAFETY: the context is borrowed for the callback, which `self` does not outlive.
            let context = (!handle.is_null()).then(|| unsafe { Context::from_raw(handle) });
            let _ = self.context.set(context);
        }

        Ok(self.context.get().and_then(Option::as_ref))
    }
}

/// Declares what a callback works with: a getter for each field, and what all callbacks share.
///
/// Each input keeps the handle of its operation, so getters DuckDB adds to it need no new callback signature.
macro_rules! vfs_input {
    (
        $(#[$meta:meta])*
        pub struct $input:ident<$lifetime:lifetime>($handle:ty) {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, $crate::AsRaw)]
        pub struct $input<$lifetime> {
            handle: $handle,
            info: $crate::vfs::info::VFSInfo<$lifetime>,
            $($field: $ty),*
        }

        impl<$lifetime> $input<$lifetime> {
            $(
                $(#[$field_meta])*
                pub fn $field(&self) -> $ty {
                    self.$field
                }
            )*

            /// The context of the client this operation is for, or `None` without one: DuckDB passes none
            /// to file operations, nor to the open of a file that clients share, such as an attached database.
            pub fn context(&self) -> $crate::Result<Option<&$crate::connection::Context>> {
                self.info.context()
            }

            /// The database's file system, to delegate to. Prefer the one of [`Self::context`] when there
            /// is one, and do not pass on paths this file system claims itself.
            pub fn file_system(&self) -> $crate::Result<$crate::file::FileSystem<$lifetime>> {
                self.info.file_system()
            }
        }
    };
}

pub(super) use vfs_input;

/// Reads a path, which must be valid for `'a`. Paths can come from the OS, so UTF-8 is not a given.
pub(super) fn path_str<'a>(path: *const c_char, path_length: ffi::idx_t) -> Result<&'a str> {
    let bytes = DuckDBStr::from_raw((path, path_length))
        .as_bytes()
        .ok_or_else(|| Error::internal("path is NULL"))?;

    core::str::from_utf8(bytes)
        .map_err(|_| Error::invalid_input(format!("path is not valid UTF-8: {}", String::from_utf8_lossy(bytes))))
}
