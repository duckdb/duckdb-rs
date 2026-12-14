//! User-defined `COPY TO` and `COPY FROM` formats.
//!
//! Implement [`CopyToFunctionCallbacks`] to inspect input columns, initialize the
//! destination, prepare batch data, flush it alongside the retained input
//! [`ColumnDataCollection`], and finalize the output. Implement
//! [`CopyFromFunctionCallbacks`] to bind the file path and target columns,
//! optionally set up shared and worker-local read state, and produce output
//! chunks. A type may implement either trait, or both to support the format's
//! name on both sides of `COPY`. Register with [`CopyFunctionBuilder`]; opt into
//! reporting `RETURN_STATS` statistics with [`CopyToStatisticsCallbacks`].

use std::{any::Any, collections::HashMap, marker::PhantomData, num::NonZeroUsize, sync::Arc};

use crate::ffi_str::DuckDBStr;
use crate::{
    Result,
    builder_helpers::{OpaqueHandle, callback_trampoline, get_callback_data, into_opaque, register_callback},
    check_api_call,
    column_data_collection::ColumnDataCollection,
    connection::{Context, FunctionRegistrar},
    data_chunk::DataChunk,
    ffi,
    handles::CopyFunctionBuilderHandle,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    value::Value,
};

#[derive(Debug)]
struct CopyFunctionBindData<T> {
    data: T,
    logical_types: Arc<[LogicalType]>,
}

/// The bind data of a `COPY FROM`, with the type ids of the target columns its output chunks hold.
struct CopyFromFunctionBindData<T> {
    data: T,
    column_type_ids: Vec<LogicalTypeID>,
}

struct CopyFunctionBatchData<T> {
    data: T,
    // DuckDB retains the batch within its query; callbacks only borrow the collection.
    input: ColumnDataCollection<'static>,
}

/// Declares a copy callback input over `$info`, with the accessors its callback can use.
macro_rules! copy_input {
    (
        $(#[$meta:meta])*
        $name:ident: $callbacks:ident($info:ty) { $($accessor:ident = $getter:path),* $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub struct $name<'a, T: ?Sized> {
            info: $info,
            lifetime: PhantomData<&'a ()>,
            callbacks: PhantomData<fn(&T)>,
        }

        impl<'a, T: ?Sized> $name<'a, T> {
            fn new(info: $info) -> Self {
                Self {
                    info,
                    lifetime: PhantomData,
                    callbacks: PhantomData,
                }
            }
        }

        impl<'a, T: $callbacks + ?Sized> $name<'a, T> {
            $(copy_input!(@accessor $accessor, $getter);)*
        }
    };
    (@accessor to_bind_data, $getter:path) => {
        /// The data the bind callback returned.
        pub fn bind_data(&self) -> Result<&'a T::BindData> {
            get_callback_data!(&'a CopyFunctionBindData<T::BindData>, $getter, self.info).map(|bound| &bound.data)
        }
    };
    (@accessor from_bind_data, $getter:path) => {
        /// The data the bind callback returned.
        pub fn bind_data(&self) -> Result<&'a T::BindData> {
            get_callback_data!(&'a CopyFromFunctionBindData<T::BindData>, $getter, self.info).map(|bound| &bound.data)
        }
    };
    (@accessor init_data, $getter:path) => {
        /// The data the init callback returned for this output file.
        pub fn init_data(&self) -> Result<&'a T::InitData> {
            get_callback_data!(&'a T::InitData, $getter, self.info)
        }
    };
    (@accessor global_state, $getter:path) => {
        /// The state the global init callback returned, if any.
        pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
            get_callback_data!(Option<&'a T::GlobalState>, $getter, self.info)
        }
    };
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
        check_api_call!(ffi::duckdb_v2_copy_to_init_get_file_path, self.info, RET)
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
    /// What [`CopyToStatisticsCallbacks::statistics`] works with, valid for the callback.
    CopyToStatisticsInput: CopyToFunctionCallbacks(ffi::duckdb_v2_copy_to_statistics_info_handle) {
        to_bind_data = ffi::duckdb_v2_copy_to_statistics_get_bind_data,
        init_data = ffi::duckdb_v2_copy_to_statistics_get_init_data,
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

copy_input! {
    /// What [`CopyFromFunctionCallbacks::init_global_state`] and
    /// [`CopyFromFunctionCallbacks::max_threads`] work with, valid for the callback.
    CopyFromInitGlobalInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_copy_from_init_global_info_handle) {
        from_bind_data = ffi::duckdb_v2_copy_from_init_global_get_bind_data,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::init_local_state`] works with, valid for the callback.
    CopyFromInitLocalInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_copy_from_init_local_info_handle) {
        from_bind_data = ffi::duckdb_v2_copy_from_init_local_get_bind_data,
        global_state = ffi::duckdb_v2_copy_from_init_local_get_global_state,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::exec`] works with, valid for the callback.
    CopyFromExecInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_copy_from_exec_info_handle) {
        from_bind_data = ffi::duckdb_v2_copy_from_exec_get_bind_data,
        global_state = ffi::duckdb_v2_copy_from_exec_get_global_state,
    }
}

copy_input! {
    /// What [`CopyFromFunctionCallbacks::progress`] works with, valid for the callback.
    CopyFromProgressInput: CopyFromFunctionCallbacks(ffi::duckdb_v2_copy_from_progress_info_handle) {
        from_bind_data = ffi::duckdb_v2_copy_from_progress_get_bind_data,
        global_state = ffi::duckdb_v2_copy_from_progress_get_global_state,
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

fn statistics_callback<T: CopyToStatisticsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_to_statistics_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_to_statistics_get_user_data, info)?;
    let statistics = T::statistics(user_data, context, CopyToStatisticsInput::new(info))?;

    if let Some(file_size) = statistics.file_size {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_file_size, info, file_size as u64)?;
    }
    if let Some(row_count) = statistics.row_count {
        check_api_call!(ffi::duckdb_v2_copy_to_statistics_set_row_count, info, row_count as u64)?;
    }
    Ok(())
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

/// Builds and registers a user-defined `COPY TO` and/or `COPY FROM` format.
#[derive(Debug)]
pub struct CopyFunctionBuilder<T> {
    user_data: OpaqueHandle<T>,
    name: String,
    progress: bool,
    fallback_file_extension: Option<String>,
    statistics_callback: ffi::duckdb_v2_copy_to_statistics_callback_fn,
}

impl<T> CopyFunctionBuilder<T> {
    /// Create a copy-function builder with its SQL format name.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
            progress: false,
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
            &mut (&self.name).into()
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
                &extension.into()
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
    /// Report `COPY FROM` progress through [`CopyFromFunctionCallbacks::progress`].
    ///
    /// Without this DuckDB treats the read's progress as unknown.
    pub fn with_progress(mut self) -> Self {
        self.progress = true;
        self
    }

    fn set_from_callbacks(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_bind_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_bind_info_handle),
            exec = bind_from_callback,
        }?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_init_global_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_init_global_info_handle),
            exec = init_global_from_callback,
        }?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_init_local_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_init_local_info_handle),
            exec = init_local_from_callback,
        }?;

        register_callback! {
            T = CopyFromFunctionCallbacks,
            cb = ffi::duckdb_v2_copy_from_set_exec_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_copy_from_exec_info_handle),
            exec = exec_from_callback,
        }?;

        // Only registered through `with_progress`: once a callback is set,
        // DuckDB reports 0% instead of unknown progress when it sets no value.
        if self.progress {
            register_callback! {
                T = CopyFromFunctionCallbacks,
                cb = ffi::duckdb_v2_copy_from_set_progress_callback,
                handle = handle.raw(),
                args = (info: ffi::duckdb_v2_copy_from_progress_info_handle),
                exec = progress_from_callback,
            }?;
        }

        Ok(())
    }

    fn build_from(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        self.build_common(handle)?;
        self.set_from_callbacks(handle)
    }

    /// Register the `COPY FROM` side through a connection, consuming the builder.
    pub fn register_from<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        self.build_from(&handle)?;

        link.register_copy_function_handle(handle)
    }
}

impl<T: CopyToFunctionCallbacks + CopyFromFunctionCallbacks> CopyFunctionBuilder<T> {
    /// Register both `COPY TO` and `COPY FROM` through a connection, consuming the builder.
    pub fn register_to_and_from<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        self.build(&handle)?;
        self.set_from_callbacks(&handle)?;

        link.register_copy_function_handle(handle)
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
        let mut name = ffi::duckdb_v2_str::default();

        check_api_call!(
            ffi::duckdb_v2_copy_to_bind_get_column_name,
            self.handle,
            index as u64,
            &mut name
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
        check_api_call!(ffi::duckdb_v2_copy_to_bind_get_file_path, self.handle, RET)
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
            RET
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
    info: ffi::duckdb_v2_copy_from_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_init_global_get_user_data, info)?;

    let global_state = T::init_global_state(user_data, context, CopyFromInitGlobalInput::new(info))?;
    let max_threads = T::max_threads(
        user_data,
        context,
        CopyFromInitGlobalInput::new(info),
        global_state.as_ref(),
    )?;

    if let Some(global_state) = global_state {
        check_api_call!(
            ffi::duckdb_v2_copy_from_init_global_set_global_state,
            info,
            &mut into_opaque(global_state)
        )?;
    }

    if let Some(max_threads) = max_threads {
        check_api_call!(
            ffi::duckdb_v2_copy_from_init_global_set_max_threads,
            info,
            max_threads.get() as u64
        )?;
    }

    Ok(())
}

fn init_local_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_from_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_init_local_get_user_data, info)?;
    let local_state = T::init_local_state(user_data, context, CopyFromInitLocalInput::new(info))?;

    if let Some(local_state) = local_state {
        check_api_call!(
            ffi::duckdb_v2_copy_from_init_local_set_local_state,
            info,
            &mut into_opaque(local_state)
        )?;
    }

    Ok(())
}

fn exec_from_callback<T: CopyFromFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_copy_from_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_exec_get_user_data, info)?;
    let bound = get_callback_data!(
        &CopyFromFunctionBindData<T::BindData>,
        ffi::duckdb_v2_copy_from_exec_get_bind_data,
        info
    )?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_copy_from_exec_get_local_state,
        info
    )?;

    let output_handle = check_api_call!(ffi::duckdb_v2_copy_from_exec_get_output_chunk, info, RET)?;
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
    info: ffi::duckdb_v2_copy_from_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_copy_from_progress_get_user_data, info)?;

    if let Some(progress) = T::progress(user_data, context, CopyFromProgressInput::new(info))? {
        check_api_call!(ffi::duckdb_v2_copy_from_progress_set_progress, info, progress)?;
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
        check_api_call!(ffi::duckdb_v2_copy_from_bind_get_file_path, self.handle, RET)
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
        let mut name = ffi::duckdb_v2_str::default();

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_column_name,
            self.handle,
            index as u64,
            &mut name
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
        let mut name = ffi::duckdb_v2_str::default();

        check_api_call!(
            ffi::duckdb_v2_copy_from_bind_get_option_name,
            self.handle,
            index as u64,
            &mut name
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

/// Callback lifecycle for a user-defined `COPY FROM` format.
///
/// DuckDB binds the file path, target columns and options, optionally
/// initializes shared and worker-local read state, then repeatedly invokes
/// the exec callback to produce rows until it signals an empty batch.
///
/// A type may also implement [`CopyToFunctionCallbacks`] to support `COPY
/// ... TO` under the same format name; register both sides at once with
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
    fn statistics(&self, context: &Context, input: CopyToStatisticsInput<'_, Self>) -> Result<CopyToStatistics>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
