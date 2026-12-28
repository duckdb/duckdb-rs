use super::{
    IndexTypeCallbacks,
    info::{IndexInfo, index_input},
};
use crate::{
    Result,
    data_chunk::DataChunk,
    ffi,
    vector::{Access, Vector},
};

index_input! {
    /// What [`IndexTypeCallbacks::delete`] works with, valid for the callback.
    pub struct IndexDeleteInput<'a>(ffi::duckdb_v2_index_info_handle) {
        /// The keys the rows to remove were appended with, one flat vector per key.
        keys: DataChunk<'a>,
        /// The row id of each row of [`Self::keys`].
        row_ids: Vector<'a, i64>,
    }
}

pub(super) fn delete_callback<T: IndexTypeCallbacks>(
    handle: ffi::duckdb_v2_index_info_handle,
    keys: ffi::duckdb_v2_data_chunk_handle,
    row_ids: ffi::duckdb_v2_vector_handle,
) -> Result<()> {
    let info = IndexInfo::new(handle);
    // SAFETY: `create_callback` set the state, and DuckDB runs no other callback on the index.
    let state = unsafe { info.state_mut::<T::State>() }?;

    T::delete(
        info.user_data()?,
        IndexDeleteInput {
            handle,
            info,
            keys: DataChunk::borrowed(keys, false)?,
            row_ids: Vector::from_handle(&row_ids, Access::Shared)?,
        },
        state,
    )
}
