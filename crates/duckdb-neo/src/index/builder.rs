use alloc::{string::String, vec, vec::Vec};

use super::{
    IndexFilterStrategy, IndexTypeCallbacks, append::append_callback, clear_callback, create_callback,
    delete::delete_callback, destroy_callback,
};
use crate::{
    Result,
    builder_helpers::{OpaqueHandle, register_callback},
    check_api_call, ffi,
    handles::{IndexTypeBuilderHandle, IndexTypeBuilderLink},
    raw::RawExt,
};

/// The callbacks the `with_*` methods enable; DuckDB treats an unset one as a missing capability.
#[derive(Debug, Default)]
pub(super) struct OptionalCallbacks {
    pub(super) size: ffi::duckdb_v2_index_type_size_callback_fn,
    pub(super) scan_init: ffi::duckdb_v2_index_type_scan_init_callback_fn,
    pub(super) scan: ffi::duckdb_v2_index_type_scan_callback_fn,
}

/// Builds and registers an index type.
#[derive(Debug)]
pub struct IndexTypeBuilder<T: IndexTypeCallbacks> {
    name: String,
    user_data: OpaqueHandle<T>,
    pub(super) opt_callbacks: OptionalCallbacks,
    pub(super) strategies: Vec<IndexFilterStrategy>,
}

impl<T: IndexTypeCallbacks> IndexTypeBuilder<T> {
    /// Create a builder for the index type `CREATE INDEX ... USING name` refers to, in any case.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
            opt_callbacks: OptionalCallbacks::default(),
            strategies: vec![],
        }
    }

    fn build(&self, handle: &IndexTypeBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_index_type_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as ffi::idx_t
        )?;

        check_api_call!(
            ffi::duckdb_v2_index_type_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        for strategy in &self.strategies {
            strategy.register(handle)?;
        }

        self.register_required_callbacks(handle)?;
        self.register_optional_callbacks(handle)
    }

    fn register_required_callbacks(&self, handle: &IndexTypeBuilderHandle) -> Result<()> {
        register_callback! {
            T = IndexTypeCallbacks,
            cb = ffi::duckdb_v2_index_type_set_create_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
            ),
            exec = create_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_index_type_set_destroy_callback,
            handle.raw(),
            Some(destroy_callback::<T>)
        )?;

        register_callback! {
            T = IndexTypeCallbacks,
            cb = ffi::duckdb_v2_index_type_set_append_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
                keys: ffi::duckdb_v2_data_chunk_handle,
                row_ids: ffi::duckdb_v2_vector_handle,
            ),
            exec = append_callback,
        }?;

        register_callback! {
            T = IndexTypeCallbacks,
            cb = ffi::duckdb_v2_index_type_set_delete_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
                keys: ffi::duckdb_v2_data_chunk_handle,
                row_ids: ffi::duckdb_v2_vector_handle,
            ),
            exec = delete_callback,
        }?;

        register_callback! {
            T = IndexTypeCallbacks,
            cb = ffi::duckdb_v2_index_type_set_clear_callback,
            handle = handle.raw(),
            context = none,
            args = (
                info: ffi::duckdb_v2_index_info_handle,
            ),
            exec = clear_callback,
        }
    }

    fn register_optional_callbacks(&self, handle: &IndexTypeBuilderHandle) -> Result<()> {
        let OptionalCallbacks { size, scan_init, scan } = self.opt_callbacks;
        let handle = handle.raw();

        check_api_call!(ffi::duckdb_v2_index_type_set_size_callback, handle, size)?;
        check_api_call!(ffi::duckdb_v2_index_type_set_scan_init_callback, handle, scan_init)?;
        check_api_call!(ffi::duckdb_v2_index_type_set_scan_callback, handle, scan)
    }

    /// Register on an instance or extension for as long as the instance is open; fails for a name
    /// that is empty or taken.
    #[allow(private_bounds)] // Keep the handle factory private.
    pub fn register<C: IndexTypeBuilderLink>(self, link: &C) -> Result<()> {
        let handle = link.create_index_type_handle()?;
        self.build(&handle)?;
        link.register_index_type_handle(handle)
    }
}
