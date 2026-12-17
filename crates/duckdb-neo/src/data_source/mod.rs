//! Scans that produce the rows of the tables of a virtual catalog.
//!
//! A data source sets up a scan at execution time and produces its rows, while whatever scans it
//! binds the scan and sets the bind data its callbacks read. Implement [`DataSourceCallbacks`] to
//! produce output chunks, and wrap the implementation in a [`DataSourceBuilder`] to hand it to a
//! [`TableScanBuilder`](crate::virtual_catalog::TableScanBuilder).
//!
//! The states of a scan are optional and have their own traits, enabled with the matching builder
//! method:
//!
//! | Trait | Builder method | Purpose |
//! |-------|----------------|---------|
//! | [`DataSourceInitGlobalCallbacks`] | [`with_init_global`](DataSourceBuilder::with_init_global) | State shared by all threads, and the thread count |
//! | [`DataSourceInitLocalCallbacks`] | [`with_init_local`](DataSourceBuilder::with_init_local) | State of one scanning thread |

use std::{any::Any, marker::PhantomData, num::NonZeroUsize};

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, register_callback},
    check_api_call,
    connection::{Context, HasFactory},
    data_chunk::DataChunk,
    ffi,
    handles::DataSourceHandle,
    raw::RawExt,
};

/// Implements the accessors data source inputs share, each over its own FFI getters.
macro_rules! data_source_input_accessors {
    (
        $input:ident,
        bind_data = $bind_getter:path,
        $(global_state = $global_getter:path,)?
        columns = ($count_getter:path, $index_getter:path) $(,)?
    ) => {
        impl<'a, T: DataSourceCallbacks + ?Sized> $input<'a, T> {
            /// The data the scan was bound with.
            pub fn bind_data(&self) -> Result<&'a T::BindData> {
                get_callback_data!(&'a T::BindData, $bind_getter, self.info)
            }

            $(
                /// The state [`DataSourceInitGlobalCallbacks::init_global`] returned; `None` without it.
                pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
                    get_callback_data!(Option<&'a T::GlobalState>, $global_getter, self.info)
                }
            )?

            /// The number of columns the scan produces.
            ///
            /// With projection pushdown this is the number of columns the query uses.
            pub fn column_count(&self) -> Result<usize> {
                check_api_call!($count_getter, self.info, RET).map(|count| count as usize)
            }

            /// The bind-declared index of the scan's column at `index`.
            pub fn column_index(&self, index: usize) -> Result<usize> {
                check_api_call!($index_getter, self.info, index as u64, RET).map(|index| index as usize)
            }
        }
    };
}

/// Produces the rows of a scan.
///
/// The states are `None` unless [`DataSourceInitGlobalCallbacks`] and
/// [`DataSourceInitLocalCallbacks`] are enabled; use `()` when they are not.
pub trait DataSourceCallbacks: Send + Sync + 'static {
    /// Data set by whatever binds the scan.
    type BindData: Any + Send + Sync;
    /// State shared by all threads of one scan.
    type GlobalState: Any + Send + Sync;
    /// Mutable state local to one scanning thread.
    type LocalState: Any + Send;

    /// **Exec:** write the next batch of rows to `output`, one vector per [`DataSourceExecInput::column_count`]
    /// column; leave it empty when the scan is done.
    fn exec(
        &self,
        context: &Context,
        input: DataSourceExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<()>;
}

/// Creates the state all threads of a scan share.
///
/// Runs once per scan, before any other scan callback. Enable it with
/// [`DataSourceBuilder::with_init_global`].
pub trait DataSourceInitGlobalCallbacks: DataSourceCallbacks {
    /// **Initialize global:** create the shared state; [`DataSourceInitGlobalInput`] can allow more threads.
    fn init_global(&self, context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState>;
}

/// Creates the state of one scanning thread.
///
/// Runs once on every thread that scans, typically to claim its share of the
/// work from the global state. Enable it with [`DataSourceBuilder::with_init_local`].
pub trait DataSourceInitLocalCallbacks: DataSourceCallbacks {
    /// **Initialize local:** create the state of the calling thread.
    fn init_local(&self, context: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<Self::LocalState>;
}

/// What [`DataSourceCallbacks::exec`] works with, valid for the callback.
///
/// With projection pushdown enabled, the columns here are the subset of
/// declared columns the query actually uses.
#[derive(Debug)]
pub struct DataSourceExecInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_exec_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

data_source_input_accessors!(
    DataSourceExecInput,
    bind_data = ffi::duckdb_v2_data_source_exec_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_exec_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_exec_get_column_count,
        ffi::duckdb_v2_data_source_exec_get_column_index
    ),
);

/// What [`DataSourceInitGlobalCallbacks::init_global`] works with, valid for the callback.
#[derive(Debug)]
pub struct DataSourceInitGlobalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

data_source_input_accessors!(
    DataSourceInitGlobalInput,
    bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
    columns = (
        ffi::duckdb_v2_data_source_init_global_get_column_count,
        ffi::duckdb_v2_data_source_init_global_get_column_index
    ),
);

impl<T: ?Sized> DataSourceInitGlobalInput<'_, T> {
    /// Allow up to `max_threads` threads to scan in parallel; the default is one.
    pub fn set_max_threads(&self, max_threads: NonZeroUsize) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_max_threads,
            self.info,
            max_threads.get() as u64
        )
    }
}

/// What [`DataSourceInitLocalCallbacks::init_local`] works with, valid for the callback.
#[derive(Debug)]
pub struct DataSourceInitLocalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

data_source_input_accessors!(
    DataSourceInitLocalInput,
    bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_init_local_get_column_count,
        ffi::duckdb_v2_data_source_init_local_get_column_index
    ),
);

fn exec_callback<T: DataSourceCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_exec_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_exec_get_local_state,
        info
    )?;

    let mut output = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_data_source_exec_get_output_chunk, info, RET)?,
        true,
    )?;

    let input = DataSourceExecInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::exec(user_data, context, input, local_state, &mut output)
}

fn init_global_callback<T: DataSourceInitGlobalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;
    let input = DataSourceInitGlobalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let global_state = T::init_global(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_global_state,
        info,
        &mut into_opaque(global_state)
    )
}

fn init_local_callback<T: DataSourceInitLocalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_local_get_user_data, info)?;
    let input = DataSourceInitLocalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let local_state = T::init_local(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_local_set_local_state,
        info,
        &mut into_opaque(local_state)
    )
}

/// Builds a data source, consumed by what scans with it.
///
/// Optional callbacks are only registered through their `with_*` method.
#[derive(Debug)]
pub struct DataSourceBuilder<T: DataSourceCallbacks> {
    user_data: OpaqueHandle<T>,
    init_global_callback: ffi::duckdb_v2_data_source_init_global_callback_fn,
    init_local_callback: ffi::duckdb_v2_data_source_init_local_callback_fn,
}

impl<T: DataSourceCallbacks> DataSourceBuilder<T> {
    /// Create a builder that scans with `implementation`.
    pub fn new(implementation: T) -> Self {
        Self {
            user_data: OpaqueHandle::new(implementation),
            init_global_callback: None,
            init_local_callback: None,
        }
    }

    pub(crate) fn build<F: HasFactory + ?Sized>(self, link: &F) -> Result<DataSourceHandle> {
        let handle = DataSourceHandle::create(link)?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback! {
            T = DataSourceCallbacks,
            cb = ffi::duckdb_v2_data_source_set_exec_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_data_source_exec_info_handle),
            exec = exec_callback,
        }?;

        if self.init_global_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_init_global_callback,
                handle.raw(),
                self.init_global_callback
            )?;
        }

        if self.init_local_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_init_local_callback,
                handle.raw(),
                self.init_local_callback
            )?;
        }

        Ok(handle)
    }
}

impl<T: DataSourceInitGlobalCallbacks> DataSourceBuilder<T> {
    /// Create the shared state and thread count through [`DataSourceInitGlobalCallbacks`].
    ///
    /// Without this the global state is `None` and the scan runs on one thread.
    pub fn with_init_global(mut self) -> Self {
        self.init_global_callback = callback_trampoline! {
            T = DataSourceInitGlobalCallbacks,
            args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
            exec = init_global_callback,
        };
        self
    }
}

impl<T: DataSourceInitLocalCallbacks> DataSourceBuilder<T> {
    /// Create the state of each scanning thread through [`DataSourceInitLocalCallbacks`].
    ///
    /// Without this the local state is `None`.
    pub fn with_init_local(mut self) -> Self {
        self.init_local_callback = callback_trampoline! {
            T = DataSourceInitLocalCallbacks,
            args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
            exec = init_local_callback,
        };
        self
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
