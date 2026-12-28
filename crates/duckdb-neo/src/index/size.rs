use super::{
    IndexTypeBuilder, IndexTypeCallbacks,
    info::{IndexInfo, index_input},
};
use crate::{Result, builder_helpers::callback_trampoline, ffi};

/// Reports how much memory an index holds. Enable it with [`IndexTypeBuilder::with_size`].
///
/// Without it DuckDB counts an index as 0 bytes.
pub trait IndexTypeSizeCallback: IndexTypeCallbacks {
    /// The number of bytes of memory the index holds.
    fn size(&self, input: IndexSizeInput<'_>, state: &Self::State) -> Result<usize>;
}

index_input! {
    /// What [`IndexTypeSizeCallback::size`] works with, valid for the callback.
    pub struct IndexSizeInput<'a>(ffi::duckdb_v2_index_info_handle) {}
}

impl<T: IndexTypeSizeCallback> IndexTypeBuilder<T> {
    /// Report the memory an index holds through [`IndexTypeSizeCallback`].
    pub fn with_size(mut self) -> Self {
        self.opt_callbacks.size = callback_trampoline! {
            T = IndexTypeSizeCallback,
            context = none,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
                size: *mut ffi::idx_t,
            ),
            exec = size_callback,
        };
        self
    }
}

fn size_callback<T: IndexTypeSizeCallback>(
    handle: ffi::duckdb_v2_index_info_handle,
    size: *mut ffi::idx_t,
) -> Result<()> {
    let info = IndexInfo::new(handle);
    // SAFETY: `create_callback` set the state, and DuckDB runs no callback that changes it meanwhile.
    let state = unsafe { info.state::<T::State>() }?;

    let bytes = T::size(info.user_data()?, IndexSizeInput { handle, info }, state)?;

    // SAFETY: DuckDB passes a valid out parameter.
    unsafe { size.write(bytes as ffi::idx_t) };
    Ok(())
}
