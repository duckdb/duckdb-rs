use alloc::{borrow::ToOwned, string::String, vec::Vec};
use core::{any::Any, marker::PhantomData, num::NonZeroUsize};

use super::CopyFunctionBuilder;
use crate::ffi_str::DuckDBStr;
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque, register_callback},
    check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    data_chunk::DataChunk,
    ffi,
    handles::{CopyFunctionBuilderHandle, DataSourceHandle},
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    value::Value,
};

/// Callback lifecycle for a user-defined `COPY FROM` format.
///
/// DuckDB binds the file path, target columns and options, optionally
/// initializes shared and worker-local read state, then repeatedly invokes
/// the exec callback to produce rows until it signals an empty batch.
///
/// A type may also implement [`CopyToFunctionCallbacks`](super::CopyToFunctionCallbacks)
/// to support `COPY ... TO` under the same format name; register both sides at once with
/// [`CopyFunctionBuilder::register_to_and_from`].
pub trait CopyFromFunctionCallbacks: Send + Sync + 'static {
    /// Data resolved while binding the file path, columns, and options.
    type BindData: Any + Send + Sync;
    /// Mutable state local to one execution worker.
    type LocalState: Any + Send + 'static;
    /// State shared by all workers reading one bound statement.
    type GlobalState: Any + Send + Sync;

    /// **Bind:** inspect the file path, target columns, and options; create shared bind data.
    fn bind(&self, context: &Context, input: CopyFromBindInput<'_>) -> Result<Self::BindData>;

    /// **Cardinality:** optionally report the estimated or exact row count after binding.
    fn cardinality(
        &self,
        _context: &Context,
        _input: CopyFromBindInput<'_>,
        _bind_data: &Self::BindData,
    ) -> Result<Option<CopyFromCardinality>> {
        Ok(None)
    }

    /// **Execute:** produce one batch of rows in the output chunk.
    ///
    /// Producing an empty batch signals the end of the read.
    fn exec(
        &self,
        context: &Context,
        input: CopyFromExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<()>;

    /// **Initialize global:** create shared read state.
    fn init_global_state(
        &self,
        _context: &Context,
        _input: CopyFromInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        Ok(None)
    }

    /// **Max threads:** maximum parallel workers, called after `init_global_state`.
    /// `None` keeps DuckDB's default of 1.
    fn max_threads(
        &self,
        _context: &Context,
        _input: CopyFromInitGlobalInput<'_, Self>,
        _global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }

    /// **Initialize local:** create state for one execution worker.
    fn init_local_state(
        &self,
        _context: &Context,
        _input: CopyFromInitLocalInput<'_, Self>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(None)
    }

    /// **Progress:** report execution progress from `0.0` to `1.0`.
    ///
    /// Only called when the format is registered with
    /// [`CopyFunctionBuilder::with_progress`]. Returning `None` reports `0.0`.
    fn progress(&self, _context: &Context, _input: CopyFromProgressInput<'_, Self>) -> Result<Option<f64>> {
        Ok(None)
    }
}

/// The bind data of a `COPY FROM`, with the type ids of the target columns its output chunks hold.
struct CopyFromFunctionBindData<T> {
    data: T,
    column_type_ids: Vec<LogicalTypeID>,
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::init_global_state`] and
    /// [`CopyFromFunctionCallbacks::max_threads`] work with, valid for the callback.
    CopyFromInitGlobalInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_data_source_init_global_info_handle) {
        from_bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::init_local_state`] works with, valid for the callback.
    CopyFromInitLocalInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_data_source_init_local_info_handle) {
        from_bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::exec`] works with, valid for the callback.
    CopyFromExecInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_data_source_exec_info_handle) {
        from_bind_data = ffi::duckdb_v2_data_source_exec_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_exec_get_global_state,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::progress`] works with, valid for the callback.
    CopyFromProgressInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_data_source_progress_info_handle) {
        from_bind_data = ffi::duckdb_v2_data_source_progress_get_bind_data,
        global_state = ffi::duckdb_v2_data_source_progress_get_global_state,
    }
}

impl<T: CopyFromFunctionCallbacks> CopyFunctionBuilder<T> {
    /// Report `COPY FROM` progress through [`CopyFromFunctionCallbacks::progress`].
    ///
    /// Without this DuckDB treats the read's progress as unknown.
    pub fn with_progress(mut self) -> Self {
        self.progress = true;
        self
    }

    pub(super) fn set_from_callbacks(&self, handle: &CopyFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_bind_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_bind_info_handle),
            exec = bind_from_callback,
        }?;

        // Without user data of its own, the data source's callbacks read the copy function's.
        let data_source = DataSourceHandle::create(link)?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_data_source_set_init_global_callback,
            handle = data_source.raw(),
            args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
            exec = init_global_from_callback,
        }?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_data_source_set_init_local_callback,
            handle = data_source.raw(),
            args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
            exec = init_local_from_callback,
        }?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_data_source_set_exec_callback,
            handle = data_source.raw(),
            args = (info: ffi::duckdb_v2_data_source_exec_info_handle),
            exec = exec_from_callback,
        }?;

        // Only registered through `with_progress`: once a callback is set,
        // DuckDB reports 0% instead of unknown progress when it sets no value.
        if self.progress {
            register_callback! {
                T = CopyFromFunctionCallbacks,
                cb = ffi::duckdb_v2_data_source_set_progress_callback,
                handle = data_source.raw(),
                args = (info: ffi::duckdb_v2_data_source_progress_info_handle),
                exec = progress_from_callback,
            }?;
        }

        check_api_call!(
            ffi::duckdb_v2_copy_from_set_data_source,
            handle.raw(),
            data_source.raw()
        )
    }

    fn build_from(&self, handle: &CopyFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        self.build_common(handle)?;
        self.set_from_callbacks(handle, link)
    }

    /// Register the `COPY FROM` side through a connection, consuming the builder.
    pub fn register_from<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        self.build_from(&handle, link)?;

        link.register_copy_function_handle(handle)
    }
}

fn bind_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_from_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_bind_get_user_data, info)?;
    let input = || CopyFromBindInput {
        handle: info,
        lifetime: PhantomData,
    };

    let bind_data = T::bind(user_data, context, input())?;
    let cardinality = T::cardinality(user_data, context, input(), &bind_data)?;
    let columns = input();
    let column_type_ids = (0..columns.column_count()?)
        .map(|index| columns.get_column(index)?.1.id())
        .collect::<Result<_>>()?;

    check_api_call!(
        ffi::duckdb_v2_copy_from_bind_set_bind_data,
        info,
        &mut into_opaque(CopyFromFunctionBindData {
            data: bind_data,
            column_type_ids,
        })
    )?;

    if let Some(cardinality) = cardinality {
        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_set_cardinality,
            info,
            cardinality.cardinality as u64,
            cardinality.is_exact
        )?;
    }

    Ok(())
}

fn init_global_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;

    let global_state = T::init_global_state(user_data, context, CopyFromInitGlobalInput::new(info))?;
    let max_threads = T::max_threads(
        user_data,
        context,
        CopyFromInitGlobalInput::new(info),
        global_state.as_ref(),
    )?;

    if let Some(global_state) = global_state {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_global_state,
            info,
            &mut into_opaque(global_state)
        )?;
    }

    if let Some(max_threads) = max_threads {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_max_threads,
            info,
            max_threads.get() as u64
        )?;
    }

    Ok(())
}

fn init_local_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_local_get_user_data, info)?;
    let local_state = T::init_local_state(user_data, context, CopyFromInitLocalInput::new(info))?;

    if let Some(local_state) = local_state {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_local_set_local_state,
            info,
            &mut into_opaque(local_state)
        )?;
    }

    Ok(())
}

fn exec_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_exec_get_user_data, info)?;
    let bound = get_callback_data!(
        &CopyFromFunctionBindData<T::BindData>,
        ffi::duckdb_v2_data_source_exec_get_bind_data,
        info
    )?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_exec_get_local_state,
        info
    )?;

    let output_handle = check_api_call!(ffi::duckdb_v2_data_source_exec_get_output_chunk, info, RET)?;
    // SAFETY: the output chunk holds the target columns bound with the bind data.
    let mut output_chunk = unsafe { DataChunk::borrowed_with_type_ids(output_handle, true, &bound.column_type_ids) }?;

    T::exec(
        user_data,
        context,
        CopyFromExecInput::new(info),
        local_state,
        &mut output_chunk,
    )
}

fn progress_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_progress_get_user_data, info)?;

    if let Some(progress) = T::progress(user_data, context, CopyFromProgressInput::new(info))? {
        check_api_call!(ffi::duckdb_v2_data_source_progress_set_progress, info, progress)?;
    }

    Ok(())
}

/// What [`CopyFromFunctionCallbacks::bind`] and [`CopyFromFunctionCallbacks::cardinality`]
/// work with: the target columns, file path, and options. Valid for the callback.
///
/// Column order and types are fixed by the target table: the exec callback's
/// output chunk must carry them, in this order.
#[derive(Debug)]
pub struct CopyFromBindInput<'a> {
    handle: ffi::duckdb_v2_copy_from_bind_info_handle,
    lifetime: PhantomData<&'a ()>,
}

impl CopyFromBindInput<'_> {
    /// Return the input path as written in the `COPY FROM` statement.
    pub fn file_path(&self) -> Result<String> {
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_file_path, self.handle, RET, RET_2)
            .map(|path| DuckDBStr::from_raw(path).as_str().unwrap_or_default().to_owned())
    }

    /// Return the number of columns the target table expects.
    pub fn column_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_column_count, self.handle, RET).map(|res| res as usize)
    }

    /// Return a target column's borrowed name and owned logical type.
    ///
    /// An out-of-range index returns an error.
    pub fn get_column(&self, index: usize) -> Result<(&str, LogicalType)> {
        let name = check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_column_name,
            self.handle,
            index as u64,
            RET,
            RET_2
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_column_type,
            self.handle,
            index as u64,
            RET
        )
        .map(|owned_type| {
            (
                DuckDBStr::from_raw(name).as_str().unwrap_or_default(),
                LogicalType::from_handle(owned_type),
            )
        })
    }

    /// Return the number of options, ordered case-insensitively by name, excluding `FORMAT`.
    pub fn option_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_option_count, self.handle, RET).map(|res| res as usize)
    }

    /// Return an option's case-preserving name and owned value.
    /// An out-of-range index returns an error.
    pub fn get_option(&self, index: usize) -> Result<(&str, Value)> {
        let name = check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_option_name,
            self.handle,
            index as u64,
            RET,
            RET_2
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_option_value,
            self.handle,
            index as u64,
            RET
        )
        .map(|value| {
            (
                DuckDBStr::from_raw(name).as_str().unwrap_or_default(),
                Value { handle: value },
            )
        })
    }
}

/// A `COPY ... FROM` read's estimated or exact row count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyFromCardinality {
    /// The estimated number of rows the read will produce.
    pub cardinality: usize,
    /// Whether the row count is exact, which also makes it an upper bound.
    pub is_exact: bool,
}
