use std::os::raw::c_char;

use super::{
    VirtualFileSystemBuilder, VirtualFileSystemCallbacks,
    info::{VFSInfo, path_str, vfs_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Claims paths that no prefix covers. Enable it with [`VirtualFileSystemBuilder::with_claim`].
pub trait VirtualFileSystemClaimCallback: VirtualFileSystemCallbacks {
    /// Whether this file system handles the path, asked for every path DuckDB touches and no prefix claims.
    /// An error fails the operation whoever handles the path, so return `false` when in doubt.
    fn claim(&self, input: VFSClaimInput<'_>) -> Result<bool>;
}

vfs_input! {
    /// What [`VirtualFileSystemClaimCallback::claim`] works with, valid for the callback.
    pub struct VFSClaimInput<'a>(ffi::duckdb_v2_vfs_claim_info_handle) {
        /// The path to decide on.
        path: &'a str,
    }
}

fn claim_callback<T: VirtualFileSystemClaimCallback>(
    info: ffi::duckdb_v2_vfs_info_handle,
    op_info: ffi::duckdb_v2_vfs_claim_info_handle,
    path: *const c_char,
    path_length: ffi::idx_t,
    claim: *mut bool,
) -> Result<()> {
    let info = VFSInfo::new(info);
    // The path may belong to another file system, which must stay able to handle it.
    let Ok(path) = path_str(path, path_length) else {
        return Ok(());
    };

    let claimed = T::claim(
        info.user_data()?,
        VFSClaimInput {
            handle: op_info,
            info,
            path,
        },
    )?;

    // SAFETY: DuckDB passes a valid out parameter.
    unsafe { claim.write(claimed) };
    Ok(())
}

impl<T: VirtualFileSystemClaimCallback> VirtualFileSystemBuilder<T> {
    /// Claim paths through [`VirtualFileSystemClaimCallback`], in addition to the prefixes.
    pub fn with_claim(mut self) -> Self {
        self.callbacks.claim = callback_trampoline! {
            T = VirtualFileSystemClaimCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_vfs_info_handle,
                op_info: ffi::duckdb_v2_vfs_claim_info_handle,
                path: *const c_char,
                path_length: ffi::idx_t,
                claim: *mut bool,
            ),
            exec = claim_callback,
        };
        self
    }
}
