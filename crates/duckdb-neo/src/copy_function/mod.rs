//! User-defined `COPY TO` and `COPY FROM` formats.
//!
//! Implement [`CopyToFunctionCallbacks`] to inspect input columns, initialize the
//! destination, prepare batch data, flush it alongside the retained input
//! [`ColumnDataCollection`], and finalize the output. Implement
//! [`CopyFromFunctionCallbacks`] to bind the file path and target columns, and
//! read the rows with a [`DataSourceBuilder`]. A type may implement either
//! trait, or both to support the format's name on both sides of `COPY`. Register with [`CopyFunctionBuilder`]; opt into
//! reporting `RETURN_STATS` statistics with [`CopyToStatisticsCallbacks`].

use std::{any::Any, collections::HashMap, marker::PhantomData, num::NonZeroUsize};

use crate::{
    Result,
    builder_helpers::{OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, register_callback},
    check_api_call,
    column_data_collection::ColumnDataCollection,
    connection::{Context, FunctionRegistrar, HasFactory},
    data_source::{DataSourceBuilder, DataSourceCallbacks},
    ffi,
    handles::CopyFunctionBuilderHandle,
    logical_type::LogicalType,
    raw::RawExt,
    str_from_tuple, string_from_tuple,
    value::Value,
};

#[derive(Debug)]
struct CopyFunctionBindData<T> {
    data: T,
    logical_types: Vec<LogicalType>,
}

struct CopyFunctionBatchData<T> {
    data: T,
    // DuckDB retains the batch within its query; callbacks only borrow the collection.
    input: ColumnDataCollection<'static>,
}

fn bind_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_bind_info_handle,
) -> Result<()> {
    let bind_info = CopyToBindInfo { handle: info };
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_bind_get_user_data, info)?;
    let logical_types = bind_info.logical_types()?;

    let bind_data = T::bind(user_data, context, &bind_info)?;

    check_api_call!(
        ffi::duckdb_v2_copy_to_bind_set_bind_data,
        info,
        &mut into_opaque(CopyFunctionBindData {
            data: bind_data,
            logical_types,
        })
    )
}

fn init_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_init_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_init_get_user_data, info)?;

    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_init_get_bind_data,
        info
    )?;

    let file_path = check_api_call!(ffi::duckdb_v2_copy_to_init_get_file_path, info, RET, RET_2).map(str_from_tuple)?;

    let init_data = T::init(user_data, context, &bind_data.data, file_path)?;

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

    let logical_types = bind_data.logical_types.clone();

    let collection = ColumnDataCollection {
        handle: check_api_call!(ffi::duckdb_v2_copy_to_batch_take_input, info, RET)?,
        logical_types,
        column_names: None,
        origin: None,
        _marker: PhantomData,
    };

    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_batch_get_user_data, info)?;
    let init_data = get_callback_data!(&T::InitData, ffi::duckdb_v2_copy_to_batch_get_init_data, info)?;

    let batch_data = T::batch(user_data, context, &bind_data.data, init_data, &collection)?;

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
    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_batch_size_get_bind_data,
        info
    )?;

    let target = T::batch_size(user_data, context, &bind_data.data)?;

    if let Some(target) = target {
        check_api_call!(ffi::duckdb_v2_copy_to_batch_size_set_target, info, target.get() as u64)
    } else {
        Ok(())
    }
}

fn statistics_callback<T: CopyToStatisticsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_statistics_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_statistics_get_bind_data,
        info
    )?;

    let init_data = get_callback_data!(&T::InitData, ffi::duckdb_v2_copy_to_statistics_get_init_data, info)?;

    let statistics = T::statistics(user_data, context, &bind_data.data, init_data)?;

    if let Some(file_size) = statistics.file_size {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, file_size as u64)?;
    }
    if let Some(row_count) = statistics.row_count {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_row_count, info, row_count as u64)?;
    }
    Ok(())
}

fn file_size_callback<T: CopyToFileSizeCallbacks>(info: ffi::duckdb_v2_copy_to_statistics_info_handle) -> Result<()> {
    let size = T::file_size()?;

    check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, size as u64)
}

fn flush_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_flush_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_flush_get_user_data, info)?;

    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_flush_get_bind_data,
        info
    )?;

    let init_data = get_callback_data!(&T::InitData, ffi::duckdb_v2_copy_to_flush_get_init_data, info)?;

    // SAFETY: DuckDB flushes each batch once, exclusively borrowing its stored owner.
    let batch_data = get_callback_data!(
        &mut CopyFunctionBatchData<T::BatchData>,
        ffi::duckdb_v2_copy_to_flush_get_batch_data,
        info
    )?;

    T::flush(
        user_data,
        context,
        &bind_data.data,
        init_data,
        &batch_data.input,
        &mut batch_data.data,
    )?;

    Ok(())
}

fn finalize_to_callback<T: CopyToFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_finalize_get_user_data, info)?;

    let bind_data = get_callback_data!(
        &CopyFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_to_finalize_get_bind_data,
        info
    )?;

    let init_data = get_callback_data!(&T::InitData, ffi::duckdb_v2_copy_to_finalize_get_init_data, info)?;

    T::finalize(user_data, context, &bind_data.data, init_data)?;

    Ok(())
}

/// Builds and registers a user-defined `COPY TO` and/or `COPY FROM` format.
#[derive(Debug)]
pub struct CopyFunctionBuilder<T> {
    user_data: OpaqueHandle<T>,
    name: String,
    fallback_file_extension: Option<String>,
    statistics_callback: ffi::duckdb_v2_copy_to_statistics_callback_fn,
    file_size_callback: ffi::duckdb_v2_copy_to_file_size_callback_fn,
}

impl<T> CopyFunctionBuilder<T> {
    /// Create a copy-function builder with its SQL format name.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
            fallback_file_extension: None,
            statistics_callback: None,
        }
    }

    /// Set the extension, without a leading dot, for files DuckDB names itself (e.g. `PARTITION_BY`).
    pub fn with_fallback_extension(mut self, value: impl Into<String>) -> Self {
        self.fallback_file_extension = Some(value.into());
        self
    }
}

impl<T> CopyFunctionBuilder<T> {
    fn build_common(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        if let Some(extension) = &self.fallback_file_extension {
            check_api_call!(
                ffi::duckdb_v2_copy_function_set_file_extension,
                handle.raw(),
                extension.as_ptr().cast(),
                extension.len() as u64
            )
        } else {
            Ok(())
        }
    }
}

impl<T: CopyToStatisticsCallbacks> CopyFunctionBuilder<T> {
    /// Report the statistics of each written file through [`CopyToStatisticsCallbacks`].
    ///
    /// Without this DuckDB rejects `COPY ... TO` statements that ask for `RETURN_STATS`.
    pub fn with_statistics(mut self) -> Self {
        self.statistics_callback = callback_trampoline! {
            T = CopyToStatisticsCallbacks,
            args = (info: ffi::duckdb_v2_copy_to_statistics_info_handle),
            exec = statistics_callback,
        };
        self
    }
}

impl<T: CopyToFileSizeCallbacks> CopyFunctionBuilder<T> {
    /// Report the statistics of each written file through [`CopyToStatisticsCallbacks`].
    ///
    /// Without this DuckDB rejects `COPY ... TO` statements that ask for `RETURN_STATS`.
    pub fn with_file_size(mut self) -> Self {
        self.file_size_callback = callback_trampoline! {
            T = CopyToFileSizeCallbacks,
            context = none,
            args = (info: ffi::duckdb_v2_copy_to_statistics_info_handle),
            exec = file_size_callback,
        };
        self
    }
}

impl<T: CopyToFunctionCallbacks> CopyFunctionBuilder<T> {
    fn build(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        self.build_common(handle)?;

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_bind_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_bind_info_handle),
            exec = bind_to_callback,
        }?;

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_init_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_init_info_handle),
            exec = init_to_callback,
        }?;

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_batch_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_batch_info_handle),
            exec = batch_to_callback,
        }?;

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_flush_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_flush_info_handle),
            exec = flush_to_callback,
        }?;

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_batch_size_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_batch_size_info_handle),
            exec = batch_size_callback,
        }?;

        if self.statistics_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_copy_to_set_statistics_callback,
                handle.raw(),
                self.statistics_callback
            )?;
        }

        register_callback! {
            T = CopyToFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_to_set_finalize_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_to_finalize_info_handle),
            exec = finalize_to_callback,
        }
    }

    /// Register the `COPY TO` side through a connection, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        self.build(&handle)?;

        link.register_copy_function_handle(handle)
    }
}

impl<T: CopyFromFunctionCallbacks> CopyFunctionBuilder<T> {
    fn set_from_callbacks<S, C>(
        &self,
        handle: &CopyFunctionBuilderHandle,
        link: &C,
        source: &DataSourceBuilder<S>,
    ) -> Result<()>
    where
        S: DataSourceCallbacks<BindData = T::BindData>,
        C: HasFactory,
    {
        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_bind_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_bind_info_handle),
            exec = bind_from_callback,
        }?;

        let data_source = source.build(link)?;
        check_api_call!(
            ffi::duckdb_v2_copy_from_set_data_source,
            handle.raw(),
            data_source.raw()
        )
    }

    /// Register the `COPY FROM` side, reading with `source`, through a connection, consuming the builder.
    pub fn register_from<C, S>(self, link: &C, source: DataSourceBuilder<S>) -> Result<()>
    where
        C: FunctionRegistrar,
        S: DataSourceCallbacks<BindData = T::BindData>,
    {
        let handle = link.create_copy_function_handle()?;
        self.build_common(&handle)?;
        self.set_from_callbacks(&handle, link, &source)?;

        link.register_copy_function_handle(handle)
    }
}

impl<T: CopyToFunctionCallbacks + CopyFromFunctionCallbacks> CopyFunctionBuilder<T> {
    /// Register both `COPY TO` and `COPY FROM`, reading with `source`, through a connection, consuming the builder.
    pub fn register_to_and_from<C, S>(self, link: &C, source: DataSourceBuilder<S>) -> Result<()>
    where
        C: FunctionRegistrar,
        S: DataSourceCallbacks<BindData = <T as CopyFromFunctionCallbacks>::BindData>,
    {
        let handle = link.create_copy_function_handle()?;
        self.build(&handle)?;
        self.set_from_callbacks(&handle, link, &source)?;

        link.register_copy_function_handle(handle)
    }
}

/// Input columns, output path, and options available while binding `COPY TO`.
///
/// Column order matches the input relation being copied. Returned logical
/// types are owned copies.
#[derive(Debug)]
pub struct CopyToBindInfo {
    handle: ffi::duckdb_v2_copy_to_bind_info_handle,
}

impl CopyToBindInfo {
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
        )
        .map(str_from_tuple)?;

        check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_column_type,
            self.handle,
            index as u64,
            RET
        )
        .map(|handle| (name, LogicalType { handle }))
    }

    /// Return the output path as written in the `COPY TO` statement.
    ///
    /// The initialization callback receives the actual file path, which may
    /// differ for temporary files or partitioned output.
    pub fn file_path(&self) -> Result<String> {
        check_api_call!(ffi::duckdb_v2_copy_to_bind_get_file_path, self.handle, RET, RET_2).map(string_from_tuple)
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
        )
        .map(str_from_tuple)?;
        check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_option_value,
            self.handle,
            index as u64,
            RET
        )
        .map(|handle| (name, Value { handle }))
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

fn bind_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_from_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_bind_get_user_data, info)?;

    let file_path =
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_file_path, info, RET, RET_2).map(str_from_tuple)?;

    let bind_info = CopyFromBindInfo { handle: info };

    let bind_data = T::bind(user_data, context, file_path, &bind_info)?;
    let cardinality = T::cardinality(user_data, context, &bind_data)?;

    check_api_call!(
        ffi::duckdb_v2_copy_from_bind_set_bind_data,
        info,
        &mut into_opaque(bind_data)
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

/// Statistics of one written file, returned by `COPY ... TO` with `RETURN_STATS`.
///
/// DuckDB reports `0` for a value left as `None`.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct CopyToStatistics {
    /// The number of rows written to the file.
    pub row_count: Option<usize>,
    /// The size of the file in bytes.
    pub file_size: Option<usize>,
}

/// The target columns, file path, and options supplied to a `COPY ... FROM`
/// format during binding.
///
/// Column order and types are fixed by the target table: the data source's
/// output chunk must carry them, in this order.
#[derive(Debug)]
pub struct CopyFromBindInfo {
    handle: ffi::duckdb_v2_copy_from_bind_info_handle,
}

impl CopyFromBindInfo {
    /// Return the input path as written in the `COPY FROM` statement.
    pub fn file_path(&self) -> Result<String> {
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_file_path, self.handle, RET, RET_2).map(string_from_tuple)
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
        )
        .map(str_from_tuple)?;

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_column_type,
            self.handle,
            index as u64,
            RET
        )
        .map(|owned_type| (name, LogicalType { handle: owned_type }))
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
        )
        .map(str_from_tuple)?;

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_option_value,
            self.handle,
            index as u64,
            RET
        )
        .map(|value| (name, Value { handle: value }))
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

/// Binds a user-defined `COPY FROM` format.
///
/// DuckDB binds the file path, target columns and options, then scans with the
/// [`DataSourceBuilder`] passed at registration, whose callbacks read the bind
/// data created here.
///
/// A type may also implement [`CopyToFunctionCallbacks`] to support `COPY
/// ... TO` under the same format name; register both sides at once with
/// [`CopyFunctionBuilder::register_to_and_from`].
pub trait CopyFromFunctionCallbacks: Send + Sync + 'static {
    /// Data resolved while binding the file path, columns, and options.
    type BindData: Any + Send + Sync;

    /// **Bind:** inspect the file path, target columns, and options; create shared bind data.
    fn bind(&self, context: &Context, file_path: &str, bind_info: &CopyFromBindInfo) -> Result<Self::BindData>;

    /// **Cardinality:** optionally report the estimated or exact row count after binding.
    fn cardinality(&self, _context: &Context, _bind_data: &Self::BindData) -> Result<Option<CopyFromCardinality>> {
        Ok(None)
    }
}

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
    fn bind(&self, context: &Context, bind_info: &CopyToBindInfo) -> Result<Self::BindData>;

    /// **Initialize:** open the output path and create file-level state.
    fn init(&self, context: &Context, bind_data: &Self::BindData, file_path: &str) -> Result<Self::InitData>;

    /// **Batch:** prepare metadata or encoded data for one input collection.
    ///
    /// The input is retained until flushing finishes. Return `()` as batch data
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
        bind_data: &Self::BindData,
        init_data: &Self::InitData,
        input: &ColumnDataCollection<'_>,
    ) -> Result<Self::BatchData>;

    /// **Batch size:** choose the target number of rows per batch during planning.
    ///
    /// Skipped when the statement supplies `BATCH_SIZE`. A supplied count must be positive.
    /// The final batch or a batch limited by `BATCH_SIZE_BYTES` may be smaller.
    #[allow(unused_variables)]
    fn batch_size(&self, context: &Context, bind_data: &Self::BindData) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }

    /// **Flush:** write one prepared batch to the output.
    ///
    /// `input` is the same collection passed to [`Self::batch`]. Scan it with
    /// this callback's `context` to process rows in DuckDB's flush order.
    fn flush(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        init_data: &Self::InitData,
        input: &ColumnDataCollection<'_>,
        batch_data: &mut Self::BatchData,
    ) -> Result<()>;

    /// **Finalize:** finish and close the output after all batches are flushed.
    fn finalize(&self, context: &Context, bind_data: &Self::BindData, init_data: &Self::InitData) -> Result<()>;
}

pub trait CopyToFileSizeCallbacks: CopyToFunctionCallbacks {
    fn file_size() -> Result<usize>;
}

/// Reports the statistics of each file a `COPY ... TO` format writes.
///
/// Implement this for formats that can describe the files they write, which
/// `COPY ... TO` returns when the statement asks for them with `RETURN_STATS`.
/// Enable the callback with [`CopyFunctionBuilder::with_statistics`]; it is
/// ignored, and never registered, without it.
pub trait CopyToStatisticsCallbacks: CopyToFunctionCallbacks {
    /// **Statistics:** describe one written file.
    ///
    /// Runs once per output file, after [`CopyToFunctionCallbacks::finalize`]
    /// for that file, and only when the statement asks for `RETURN_STATS`.
    fn statistics(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        init_data: &Self::InitData,
    ) -> Result<CopyToStatistics>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
