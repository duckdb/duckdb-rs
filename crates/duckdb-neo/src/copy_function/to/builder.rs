use alloc::string::String;
use core::marker::PhantomData;

use super::{
    CopyToFunctionCallbacks, batch::batch_to_callback, batch_size::batch_size_callback, bind::bind_to_callback,
    finalize::finalize_to_callback, flush::flush_to_callback, init::init_to_callback,
};
use crate::{
    Result, builder_helpers::callback_trampoline, check_api_call, ffi, handles::CopyFunctionBuilderHandle, raw::RawExt,
};

/// Configures the `COPY TO` side of a [`CopyFunctionBuilder`](crate::copy_function::CopyFunctionBuilder),
/// which supplies the implementation.
#[derive(Debug)]
pub struct CopyToBuilder<T> {
    callbacks: PhantomData<fn(&T)>,
    fallback_file_extension: Option<String>,
    bind_callback: ffi::duckdb_v2_copy_to_bind_callback_fn,
    init_callback: ffi::duckdb_v2_copy_to_init_callback_fn,
    batch_callback: ffi::duckdb_v2_copy_to_batch_callback_fn,
    flush_callback: ffi::duckdb_v2_copy_to_flush_callback_fn,
    batch_size_callback: ffi::duckdb_v2_copy_to_batch_size_callback_fn,
    finalize_callback: ffi::duckdb_v2_copy_to_finalize_callback_fn,
    pub(super) statistics_callback: ffi::duckdb_v2_copy_to_statistics_callback_fn,
    pub(super) file_size_callback: ffi::duckdb_v2_copy_to_file_size_callback_fn,
}

impl<T: CopyToFunctionCallbacks> CopyToBuilder<T> {
    /// Create a builder for the callbacks of `T`.
    pub fn new() -> Self {
        Self {
            callbacks: PhantomData,
            fallback_file_extension: None,
            statistics_callback: None,
            file_size_callback: None,
            bind_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_bind_info_handle),
                exec = bind_to_callback,
            },
            init_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_init_info_handle),
                exec = init_to_callback,
            },
            batch_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_batch_info_handle),
                exec = batch_to_callback,
            },
            flush_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_flush_info_handle),
                exec = flush_to_callback,
            },
            batch_size_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_batch_size_info_handle),
                exec = batch_size_callback,
            },
            finalize_callback: callback_trampoline! {
                T = CopyToFunctionCallbacks,
                args = (info: ffi::duckdb_v2_copy_to_finalize_info_handle),
                exec = finalize_to_callback,
            },
        }
    }

    /// Set the extension, without a leading dot, for files DuckDB names itself (e.g. `PARTITION_BY`).
    pub fn with_fallback_extension(mut self, value: impl Into<String>) -> Self {
        self.fallback_file_extension = Some(value.into());
        self
    }
}

impl<T: CopyToFunctionCallbacks> Default for CopyToBuilder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> CopyToBuilder<T> {
    pub(in crate::copy_function) fn build(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        if let Some(extension) = &self.fallback_file_extension {
            check_api_call!(
                ffi::duckdb_v2_copy_function_set_file_extension,
                handle.raw(),
                extension.as_ptr().cast(),
                extension.len() as u64
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_bind_callback,
            handle.raw(),
            self.bind_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_init_callback,
            handle.raw(),
            self.init_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_batch_callback,
            handle.raw(),
            self.batch_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_flush_callback,
            handle.raw(),
            self.flush_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_batch_size_callback,
            handle.raw(),
            self.batch_size_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_set_finalize_callback,
            handle.raw(),
            self.finalize_callback
        )?;

        if self.statistics_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_copy_to_set_statistics_callback,
                handle.raw(),
                self.statistics_callback
            )?;
        }

        if self.file_size_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_copy_to_set_file_size_callback,
                handle.raw(),
                self.file_size_callback
            )?;
        }

        Ok(())
    }
}
