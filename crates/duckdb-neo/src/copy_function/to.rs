use std::{any::Any, collections::HashMap, marker::PhantomData, num::NonZeroUsize, sync::Arc};

use crate::ffi_str::DuckDBStr;
use crate::{
    Result,
    builder_helpers::{callback_trampoline, get_callback_data, into_opaque},
    check_api_call,
    column_data_collection::ColumnDataCollection,
    connection::Context,
    ffi,
    handles::CopyFunctionBuilderHandle,
    logical_type::LogicalType,
    raw::RawExt,
    value::Value,
};

/// Binds `COPY TO` input columns, then prepares and flushes batches.
/// Initialization and finalization run once per output file, including partitioned output.
pub trait CopyToFunctionCallbacks: Send + Sync + 'static {
    /// State for one output file; partitioned output creates one per file.
    type InitData: Any + Send + Sync;
    /// Data resolved while binding the input columns.
    type BindData: Any + Send + Sync;
    /// A prepared batch passed from [`Self::batch`] to [`Self::flush`].
    type BatchData: Any + Send + Sync;

    /// **Bind:** inspect the input columns and create shared bind data.
    fn bind(&self, context: &Context, input: CopyToBindInput<'_>) -> Result<Self::BindData>;

    /// **Initialize:** open [`CopyToInitInput::file_path`] and create file-level state.
    fn init(&self, context: &Context, input: CopyToInitInput<'_, Self>) -> Result<Self::InitData>;

    /// **Batch:** prepare metadata or encoded data for the `rows` of one batch.
    ///
    /// The rows are retained until flushing finishes. Return `()` as batch data
    /// to defer all processing to [`Self::flush`]. Scan it with this callback's
    /// `context`; neither the reference nor its scan can escape the callback.
    ///
    /// ```compile_fail,E0507
    /// # use duckdb_neo::column_data_collection::ColumnDataCollection;
    /// fn take_input<'a>(input: &ColumnDataCollection<'a>) -> ColumnDataCollection<'a> {
    ///     *input
    /// }
    /// ```
    fn batch(
        &self,
        context: &Context,
        input: CopyToBatchInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
    ) -> Result<Self::BatchData>;

    /// **Batch size:** choose the target number of rows per batch during planning.
    ///
    /// Skipped when the statement supplies `BATCH_SIZE`. A supplied count must be positive.
    /// The final batch or a batch limited by `BATCH_SIZE_BYTES` may be smaller.
    #[allow(unused_variables)]
    fn batch_size(&self, context: &Context, input: CopyToBatchSizeInput<'_, Self>) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }

    /// **Flush:** write one prepared batch to the output.
    ///
    /// `rows` is the same collection passed to [`Self::batch`]. Scan it with
    /// this callback's `context` to process rows in DuckDB's flush order.
    fn flush(
        &self,
        context: &Context,
        input: CopyToFlushInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
        batch_data: &mut Self::BatchData,
    ) -> Result<()>;

    /// **Finalize:** finish and close the output after all batches are flushed.
    fn finalize(&self, context: &Context, input: CopyToFinalizeInput<'_, Self>) -> Result<()>;
}

#[derive(Debug)]
pub(super) struct CopyFunctionBindData<T> {
    pub(super) data: T,
    logical_types: Arc<[LogicalType]>,
}

struct CopyFunctionBatchData<T> {
    data: T,
    // DuckDB retains the batch within its query; callbacks only borrow the collection.
    input: ColumnDataCollection<'static>,
}

copy_input! {
    /// What [`CopyToFunctionCallbacks::init`] works with, valid for the callback.
    CopyToInitInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_init_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_init_get_bind_data,
    }
}

impl<'a, T: ?Sized> CopyToInitInput<'a, T> {
    /// The path of the file to write, which may differ from [`CopyToBindInput::file_path`]
    /// for temporary files or partitioned output.
    pub fn file_path(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_copy_to_init_get_file_path, self.info, RET, RET_2)
            .map(|x| DuckDBStr::from_raw(x).as_str().unwrap_or_default())
    }
}

copy_input! {
    /// What [`CopyToFunctionCallbacks::batch`] works with, valid for the callback.
    CopyToBatchInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_batch_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_batch_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_batch_get_init_data,
    }
}

copy_input! {
    /// What [`CopyToFunctionCallbacks::batch_size`] works with, valid for the callback.
    CopyToBatchSizeInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_batch_size_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_batch_size_get_bind_data,
    }
}

copy_input! {
    /// What [`CopyToFunctionCallbacks::flush`] works with, valid for the callback.
    CopyToFlushInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_flush_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_flush_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_flush_get_init_data,
    }
}

copy_input! {
    /// What [`CopyToFunctionCallbacks::finalize`] works with, valid for the callback.
    CopyToFinalizeInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_finalize_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_finalize_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_finalize_get_init_data,
    }
}

fn bind_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_bind_info_handle,
) -> Result<()> {
    let input = CopyToBindInput {
        handle: info,
        lifetime: PhantomData,
    };
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_bind_get_user_data, info)?;
    let logical_types = input.logical_types()?;

    let bind_data = T::bind(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_bind_set_bind_data,
        info,
        &mut into_opaque(CopyFunctionBindData {
            data: bind_data,
            logical_types: logical_types.into(),
        })
    )
}

fn init_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_init_get_user_data, info)?;
    let init_data = T::init(user_data, context, CopyToInitInput::new(info))?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_init_set_init_data,
        info,
        &mut into_opaque(init_data)
    )
}

fn batch_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_batch_info_handle,
) -> Result<()> {
    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_batch_get_bind_data,
        info
    )?;

    let collection = ColumnDataCollection {
        handle: check_api_call!(ffi::duckdb_v2_copy_to_batch_take_input, info, RET)?,
        logical_types: Arc::clone(&bind_data.logical_types),
        column_names: None,
        origin: None,
        _marker: PhantomData,
    };

    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_batch_get_user_data, info)?;
    let batch_data = T::batch(user_data, context, CopyToBatchInput::new(info), &collection)?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_batch_set_batch_data,
        info,
        &mut into_opaque(CopyFunctionBatchData {
            data: batch_data,
            input: collection,
        })
    )
}

fn batch_size_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_batch_size_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_batch_size_get_user_data, info)?;
    let target = T::batch_size(user_data, context, CopyToBatchSizeInput::new(info))?;

    if let Some(target) = target {
        check_api_call!(ffi::duckdb_v2_copy_to_batch_size_set_target, info, target.get() as u64)
    } else {
        Ok(())
    }
}

fn flush_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_flush_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_flush_get_user_data, info)?;

    // SAFETY: DuckDB flushes each batch once, exclusively borrowing its stored owner.
    let batch_data = get_callback_data!(
        &mut CopyFunctionBatchData<T::BatchData>,
        ffi::duckdb_v2_copy_to_flush_get_batch_data,
        info
    )?;

    T::flush(
        user_data,
        context,
        CopyToFlushInput::new(info),
        &batch_data.input,
        &mut batch_data.data,
    )
}

fn finalize_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_finalize_get_user_data, info)?;
    T::finalize(user_data, context, CopyToFinalizeInput::new(info))
}

/// Configures the `COPY TO` side of a [`CopyFunctionBuilder`](super::CopyFunctionBuilder),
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
    pub(super) fn build(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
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

/// What [`CopyToFunctionCallbacks::bind`] works with: the input columns, output path,
/// and options. Valid for the callback.
///
/// Column order matches the input relation being copied. Returned logical
/// types are owned copies.
#[derive(Debug)]
pub struct CopyToBindInput<'a> {
    handle: ffi::duckdb_v2_copy_to_bind_info_handle,
    lifetime: PhantomData<&'a ()>,
}

impl CopyToBindInput<'_> {
    fn logical_types(&self) -> Result<Vec<LogicalType>> {
        (0..self.len()?)
            .map(|index| self.get_column(index).map(|(_, logical_type)| logical_type))
            .collect()
    }

    /// Return the number of input columns.
    pub fn len(&self) -> Result<usize> {
        self.column_count()
    }

    /// Return the number of input columns.
    pub fn column_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_copy_to_bind_get_column_count, self.handle, RET).map(|res| res as usize)
    }

    /// Return whether there are no input columns.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.len()? == 0)
    }

    /// Return a column's borrowed name and owned logical type.
    ///
    /// An out-of-range index returns an error.
    pub fn get_column(&self, index: usize) -> Result<(&str, LogicalType)> {
        let name = check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_column_name,
            self.handle,
            index as u64,
            RET,
            RET_2
        )?;

        let owned_type = check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_column_type,
            self.handle,
            index as u64,
            RET
        )?;

        let logical_type = LogicalType::from_handle(owned_type);

        Ok((DuckDBStr::from_raw(name).as_str().unwrap_or_default(), logical_type))
    }

    /// Return the output path as written in the `COPY TO` statement.
    ///
    /// The initialization callback receives the actual file path, which may
    /// differ for temporary files or partitioned output.
    pub fn file_path(&self) -> Result<String> {
        check_api_call!(ffi::duckdb_v2_copy_to_bind_get_file_path, self.handle, RET, RET_2)
            .map(|x| DuckDBStr::from_raw(x).as_str().unwrap_or_default().to_owned())
    }

    /// Return the number of format-specific options, ordered case-insensitively by name.
    pub fn option_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_copy_to_bind_get_option_count, self.handle, RET).map(|x| x as usize)
    }

    /// Return an option's case-preserving name and owned value; out-of-range indices return an error.
    pub fn get_option(&self, index: usize) -> Result<(&str, Value)> {
        let name = check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_option_name,
            self.handle,
            index as u64,
            RET,
            RET_2
        )?;
        let handle = check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_option_value,
            self.handle,
            index as u64,
            RET
        )?;
        Ok((DuckDBStr::from_raw(name).as_str().unwrap_or_default(), Value { handle }))
    }

    /// Return format-specific options in an unordered map with case-preserving keys.
    /// Engine-handled options are excluded; bare options yield `true`, lists unnamed structs.
    pub fn options(&self) -> Result<HashMap<String, Value>> {
        let len = self.option_count()?;
        let mut items: HashMap<String, Value> = HashMap::with_capacity(len);

        for i in 0..len {
            let (name, value) = self.get_option(i)?;
            items.insert(name.to_owned(), value);
        }
        Ok(items)
    }
}
