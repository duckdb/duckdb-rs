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
    /// What [`IndexTypeCallbacks::append`] works with, valid for the callback.
    pub struct IndexAppendInput<'a>(ffi::duckdb_v2_index_info_handle) {
        /// The keys of the rows to add, one flat vector per key. Rows with a NULL key are left out.
        keys: DataChunk<'a>,
        /// The row id of each row of [`Self::keys`].
        row_ids: Vector<'a, i64>,
    }
}

pub(super) fn append_callback<T: IndexTypeCallbacks>(
    handle: ffi::duckdb_v2_index_info_handle,
    keys: ffi::duckdb_v2_data_chunk_handle,
    row_ids: ffi::duckdb_v2_vector_handle,
) -> Result<()> {
    let info = IndexInfo::new(handle);
    // SAFETY: `create_callback` set the state, and DuckDB runs no other callback on the index.
    let state = unsafe { info.state_mut::<T::State>() }?;

    T::append(
        info.user_data()?,
        IndexAppendInput {
            handle,
            info,
            keys: DataChunk::borrowed(keys, false)?,
            row_ids: Vector::from_handle(&row_ids, Access::Shared)?,
        },
        state,
    )
}
