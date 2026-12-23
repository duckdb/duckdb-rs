//! User-defined table functions and their scan lifecycle.
//!
//! Implement [`TableFunctionCallbacks`] to bind arguments and declare output
//! columns, initialize shared and worker-local scan state, and produce chunks.
//! [`TableFunctionBuilder`] registers the implementation and configures
//! projection pushdown. Optional cardinality estimates and progress reports
//! help DuckDB optimize query plans and track execution. Functions that can
//! apply the query's filters themselves implement
//! [`TableFilterPushdownCallbacks`] on top, and functions that can describe the
//! batches they produce implement [`TablePartitioningCallbacks`]. Scans that
//! track what they read can report it to the profiler through
//! [`TableMetricsCallbacks`], and functions that describe their scan in query
//! plans implement [`TableToStringCallbacks`]. Readers wrapped
//! by a [`MultiFileFunctionBuilder`](crate::multi_file::MultiFileFunctionBuilder)
//! can also implement [`TableGetBindInfoCallbacks`] and [`TableClaimBatchCallbacks`].

use std::{any::Any, collections::HashMap, marker::PhantomData, num::NonZeroUsize, sync::Arc};

use crate::ffi;

use crate::{
    Error, Result,
    bind_arguments::BindArguments,
    builder_helpers::{callback_trampoline, ffi_enum_redeclaration, get_callback_data, into_opaque, share_opaque},
    check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    data_chunk::DataChunk,
    enums::TableFunctionProperty,
    ffi_str::DuckDBStr,
    handles::{DataSourceHandle, TableFunctionBuilderHandle},
    logical_type::LogicalType,
    raw::RawExt,
    signature::SignatureBuilder,
};

/// Implements the accessors table function inputs share, each over its own FFI getters.
macro_rules! table_input_accessors {
    (
        $input:ident,
        bind_data = $bind_getter:path
        $(, global_state = $global_getter:path)?
        $(, columns = ($count_getter:path, $index_getter:path))?
        $(,)?
    ) => {
        impl<'a, T: TableFunctionCallbacks + ?Sized> $input<'a, T> {
            /// The data [`TableFunctionCallbacks::bind`] returned.
            pub fn bind_data(&self) -> Result<&'a T::BindData> {
                get_callback_data!(&'a T::BindData, $bind_getter, self.info)
            }

            $(
                /// The state [`TableFunctionCallbacks::init_global_state`] returned, if any.
                pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
                    get_callback_data!(
                        Option<&'a $crate::table_function::scan_state::ScanState<T::GlobalState>>,
                        $global_getter,
                        self.info
                    )
                    .map(|scan| scan.and_then(|scan| scan.data.as_ref()))
                }
            )?

            $(
                /// The number of columns the scan produces.
                pub fn column_count(&self) -> Result<usize> {
                    check_api_call!($count_getter, self.info, RET).map(|count| count as usize)
                }

                /// The column the scan's column at `index` stands for.
                pub fn column_index(&self, index: usize) -> Result<$crate::table_function::ColumnIndex> {
                    check_api_call!($index_getter, self.info, index as u64, RET)
                        .and_then($crate::table_function::ColumnIndex::from_raw)
                }
            )?
        }
    };
}

mod claim_batch;
mod filter_pushdown;
mod get_bind_info;
mod metrics;
mod partitioning;
mod scan_state;
mod stats;
mod to_string;
mod virtual_columns;

pub use claim_batch::{TableClaimBatchCallbacks, TableClaimBatchInput};
pub use filter_pushdown::{TableFilterPushdownCallbacks, TableFilterPushdownInput};
pub use get_bind_info::{TableGetBindInfoCallbacks, TableGetBindInfoInput};
pub use metrics::{ScanMetric, TableMetricsCallbacks, TableMetricsInput};
pub use partitioning::{
    TablePartitionDataInput, TablePartitionInfo, TablePartitioningCallbacks, TablePartitioningInput,
};
use scan_state::ScanState;
pub use stats::{TableStatsCallbacks, TableStatsInput};
pub use to_string::{TableToStringCallbacks, TableToStringInput};
pub use virtual_columns::{ColumnIndex, TableVirtualColumn};

/// Binds the schema, initializes shared and worker-local state, then produces chunks.
/// Progress is optional; filter pushdown and partitioning use separate callback traits.
pub trait TableFunctionCallbacks: Send + Sync + 'static {
    /// Data shared from binding through optimization and execution.
    type BindData: Any + Send + Sync;
    /// Mutable state local to one execution worker.
    type LocalState: Any + Send;
    /// State shared by all workers scanning one function instance.
    type GlobalState: Any + Send + Sync;

    /// Produce one output chunk, one vector per [`TableExecInput::column_count`] column;
    /// call `set_size(0)` on vector 0 or leave it empty when exhausted.
    fn exec(
        &self,
        context: &Context,
        input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<()>;

    /// **Bind:** validate arguments, declare columns, and create shared data.
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData>;

    /// **Progress:** report execution progress from `0.0` to `1.0`.
    ///
    /// Only called when the function is registered with
    /// [`TableFunctionBuilder::with_progress`]. Returning `None` reports `0.0`.
    fn progress(&self, _context: &Context, _input: TableProgressInput<'_, Self>) -> Result<Option<f64>> {
        Ok(None)
    }

    /// **Initialize local:** create state for one execution worker.
    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(None)
    }

    /// **Initialize global:** create shared scan state.
    fn init_global_state(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        Ok(None)
    }

    /// **Max threads:** maximum parallel workers, called after `init_global_state`.
    /// `None` keeps DuckDB's default of 1.
    fn max_threads(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
        _global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }
}

ffi_enum_redeclaration! {
    pub enum OrderPreservation <- ffi::DUCKDB_V2_ORDER_PRESERVATION {
        None = DUCKDB_V2_ORDER_PRESERVATION_NO_ORDER,
        Insertion = DUCKDB_V2_ORDER_PRESERVATION_INSERTION_ORDER,
        Fixes = DUCKDB_V2_ORDER_PRESERVATION_FIXED_ORDER
    }
}

/// What [`TableFunctionCallbacks::bind`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableBindInput<'a> {
    arguments: BindArguments<'a>,
    result: ffi::duckdb_v2_table_function_bind_info_handle,
}

impl<'a> TableBindInput<'a> {
    /// The arguments, cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }

    /// Append a result column in declaration order.
    pub fn add_result_column(&self, name: &str, logical_type: &LogicalType) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_add_result_column,
            self.result,
            name.as_ptr().cast(),
            name.len() as u64,
            logical_type.raw()
        )
    }

    /// Hint the output row count to the optimizer; a different actual count is not an error.
    /// Setting `is_exact` also makes the estimate an upper bound.
    pub fn set_cardinality(&self, cardinality: usize, is_exact: bool) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_set_cardinality,
            self.result,
            cardinality as u64,
            is_exact
        )
    }

    /// Return the number of input columns of a table in-out function; 0 for a function that scans.
    pub fn input_column_count(&self) -> Result<usize> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_get_input_column_count,
            self.result,
            RET
        )
        .map(|count| count as usize)
    }

    /// Return the type of the input column at `index`.
    pub fn input_column_type(&self, index: usize) -> Result<LogicalType> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_get_input_column_type,
            self.result,
            index as u64,
            RET
        )
        .map(LogicalType::from_handle)
    }

    /// Return the name of the input column at `index`; empty for positional arguments.
    pub fn input_column_name(&self, index: usize) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_get_input_column_name,
            self.result,
            index as u64,
            RET,
            RET_2
        )
        .map(|name| DuckDBStr::from_raw(name).as_str().unwrap_or_default())
    }

    /// The columns `COPY FROM` or a multi-file scan expects; empty for a direct call.
    pub fn expected_columns(&self) -> Result<Vec<(&'a str, LogicalType)>> {
        let count = check_api_call!(
            ffi::duckdb_v2_table_function_bind_get_expected_column_count,
            self.result,
            RET
        )?;
        (0..count)
            .map(|index| {
                let name = check_api_call!(
                    ffi::duckdb_v2_table_function_bind_get_expected_column_name,
                    self.result,
                    index,
                    RET,
                    RET_2
                )?;
                let logical_type = check_api_call!(
                    ffi::duckdb_v2_table_function_bind_get_expected_column_type,
                    self.result,
                    index,
                    RET
                )?;
                Ok((
                    DuckDBStr::from_raw(name).as_str().unwrap_or_default(),
                    LogicalType::from_handle(logical_type),
                ))
            })
            .collect()
    }

    /// Set output ordering; defaults to [`OrderPreservation::Insertion`].
    /// [`OrderPreservation::None`] allows parallel output without a partition-data callback.
    pub fn set_order(&self, order: OrderPreservation) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_bind_set_order_preservation,
            self.result,
            order.into()
        )
    }
}

fn bind_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_table_function_bind_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;

    let input = TableBindInput {
        arguments: BindArguments::new(&info),
        result,
    };
    let bind_data = T::bind(user_data, context, input)?;

    check_api_call!(
        ffi::duckdb_v2_function_bind_set_bind_data,
        info,
        &mut into_opaque(bind_data)
    )
}

/// What [`TableFunctionCallbacks::exec`] works with, valid for the callback.
///
/// With projection pushdown enabled, the columns here are the subset of
/// declared columns the query actually uses.
#[derive(Debug)]
pub struct TableExecInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_exec_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableExecInput,
    bind_data = ffi::duckdb_v2_data_source_exec_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_exec_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_exec_get_column_count,
        ffi::duckdb_v2_data_source_exec_get_column_index
    ),
);

fn exec_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_exec_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_data_source_exec_get_local_state,
        info
    )?;

    let scan = get_callback_data!(
        &ScanState<T::GlobalState>,
        ffi::duckdb_v2_data_source_exec_get_global_state,
        info
    )?;

    let mut output = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_data_source_exec_get_output_chunk, info, RET)?,
        true,
    )?;
    // SAFETY: every output chunk of one scan has the same columns.
    unsafe { output.set_type_ids(scan.column_type_ids(&output)?) };

    let input = TableExecInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::exec(user_data, context, input, local_state, &mut output)
}

/// What [`TableFunctionCallbacks::init_global_state`] and
/// [`TableFunctionCallbacks::max_threads`] work with, valid for the callback.
#[derive(Debug)]
pub struct TableInitGlobalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableInitGlobalInput,
    bind_data = ffi::duckdb_v2_data_source_init_global_get_bind_data,
    columns = (
        ffi::duckdb_v2_data_source_init_global_get_column_count,
        ffi::duckdb_v2_data_source_init_global_get_column_index
    ),
);

/// What [`TableFunctionCallbacks::init_local_state`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableInitLocalInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableInitLocalInput,
    bind_data = ffi::duckdb_v2_data_source_init_local_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_init_local_get_global_state,
    columns = (
        ffi::duckdb_v2_data_source_init_local_get_column_count,
        ffi::duckdb_v2_data_source_init_local_get_column_index
    ),
);

fn init_global_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_global_get_user_data, info)?;
    let input = || TableInitGlobalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    let global_state = T::init_global_state(user_data, context, input())?;
    let max_threads = T::max_threads(user_data, context, input(), global_state.as_ref())?;

    check_api_call!(
        ffi::duckdb_v2_data_source_init_global_set_global_state,
        info,
        &mut into_opaque(ScanState::new(global_state))
    )?;

    if let Some(max_threads) = max_threads {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_global_set_max_threads,
            info,
            max_threads.get() as u64
        )?;
    }

    Ok(())
}

fn init_local_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_init_local_get_user_data, info)?;
    let input = TableInitLocalInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    if let Some(local_state) = T::init_local_state(user_data, context, input)? {
        check_api_call!(
            ffi::duckdb_v2_data_source_init_local_set_local_state,
            info,
            &mut into_opaque(local_state)
        )?;
    }

    Ok(())
}

/// What [`TableFunctionCallbacks::progress`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableProgressInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_progress_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

table_input_accessors!(
    TableProgressInput,
    bind_data = ffi::duckdb_v2_data_source_progress_get_bind_data,
    global_state = ffi::duckdb_v2_data_source_progress_get_global_state,
);

fn progress_callback<T: TableFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_data_source_progress_get_user_data, info)?;
    let input = TableProgressInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    if let Some(progress) = T::progress(user_data, context, input)? {
        check_api_call!(ffi::duckdb_v2_data_source_progress_set_progress, info, progress)?
    }

    Ok(())
}

/// Builds and registers a user-defined table function.
#[derive(Debug)]
pub struct TableFunctionBuilder<T> {
    pub(crate) name: String,
    signature: SignatureBuilder,
    implementation: Option<Arc<T>>,
    bind_callback: ffi::duckdb_v2_table_function_bind_callback_fn,
    init_local_callback: ffi::duckdb_v2_data_source_init_local_callback_fn,
    init_global_callback: ffi::duckdb_v2_data_source_init_global_callback_fn,
    exec_callback: ffi::duckdb_v2_data_source_exec_callback_fn,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    projection_pushdown: bool,
    virtual_columns: Vec<TableVirtualColumn>,
    progress_callback: ffi::duckdb_v2_data_source_progress_callback_fn,
    metrics_callback: ffi::duckdb_v2_data_source_metrics_callback_fn,
    to_string_callback: ffi::duckdb_v2_table_function_to_string_callback_fn,
    filter_pushdown_callback: ffi::duckdb_v2_table_function_filter_pushdown_callback_fn,
    partition_data_callback: ffi::duckdb_v2_data_source_partition_data_callback_fn,
    partitioning_callback: ffi::duckdb_v2_table_function_partitioning_callback_fn,
    stats_callback: ffi::duckdb_v2_table_function_stats_callback_fn,
    claim_batch_callback: ffi::duckdb_v2_data_source_claim_batch_callback_fn,
    get_bind_info_callback: ffi::duckdb_v2_table_function_get_bind_info_callback_fn,
}

impl<T: TableFunctionCallbacks> TableFunctionBuilder<T> {
    /// Create a builder from a name, signature, and callback implementation.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        Self::with_implementation(name.into(), signature, Some(Arc::new(implementation)))
    }

    /// Create a `COPY FROM` reader; `signature` must require just the path, as `VARCHAR` or `ANY`.
    /// SQL can also call the reader by `name`, for which `read_<format>` is recommended.
    pub fn for_copy(name: impl Into<String>, signature: SignatureBuilder) -> Self {
        Self::with_implementation(name.into(), signature, None)
    }

    fn with_implementation(name: String, signature: SignatureBuilder, implementation: Option<Arc<T>>) -> Self {
        TableFunctionBuilder {
            name,
            signature,
            implementation,
            bind_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (
                    info: ffi::duckdb_v2_function_bind_info_handle,
                    result: ffi::duckdb_v2_table_function_bind_info_handle,
                ),
                exec = bind_callback,
            },
            init_local_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_local_info_handle),
                exec = init_local_callback,
            },
            init_global_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_init_global_info_handle),
                exec = init_global_callback,
            },
            exec_callback: callback_trampoline! {
                T = TableFunctionCallbacks,
                args = (info: ffi::duckdb_v2_data_source_exec_info_handle),
                exec = exec_callback,
            },
            properties: HashMap::new(),
            projection_pushdown: false,
            virtual_columns: Vec::new(),
            progress_callback: None,
            metrics_callback: None,
            to_string_callback: None,
            filter_pushdown_callback: None,
            partition_data_callback: None,
            partitioning_callback: None,
            claim_batch_callback: None,
            stats_callback: None,
            get_bind_info_callback: None,
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: TableFunctionProperty) -> Self {
        let (key, value) = item.into();
        self.properties.insert(key, value);
        self
    }

    /// Enable or disable projection pushdown.
    ///
    /// When enabled, the init and exec inputs report only requested columns and map
    /// them back to the bind-declared schema. Execution output contains those
    /// projected columns in the reported order.
    pub fn with_projection_pushdown(mut self, projection_pushdown: bool) -> Self {
        self.projection_pushdown = projection_pushdown;
        self
    }

    /// Report scan progress through [`TableFunctionCallbacks::progress`].
    ///
    /// Without this DuckDB treats the function's progress as unknown.
    pub fn with_progress(mut self) -> Self {
        self.progress_callback = callback_trampoline! {
            T = TableFunctionCallbacks,
            args = (info: ffi::duckdb_v2_data_source_progress_info_handle),
            exec = progress_callback,
        };
        self
    }
}

impl<T> TableFunctionBuilder<T> {
    fn build(
        &mut self,
        handle: &TableFunctionBuilderHandle,
        link: &dyn HasFactory,
        implementation: &Arc<T>,
    ) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_table_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        let signature = check_api_call!(ffi::duckdb_v2_table_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_table_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        for (key, value) in &self.properties {
            check_api_call!(ffi::duckdb_v2_table_function_set_property, handle.raw(), *key, *value)?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_projection_pushdown,
            handle.raw(),
            self.projection_pushdown
        )?;

        for virtual_column in &self.virtual_columns {
            check_api_call!(
                ffi::duckdb_v2_table_function_add_virtual_column,
                handle.raw(),
                (*virtual_column).into()
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_user_data,
            handle.raw(),
            &mut share_opaque(implementation)
        )?;

        // Without user data of its own, the data source's callbacks read the table function's.
        let data_source = DataSourceHandle::create(link)?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_local_callback,
            data_source.raw(),
            self.init_local_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_init_global_callback,
            data_source.raw(),
            self.init_global_callback
        )?;

        check_api_call!(
            ffi::duckdb_v2_data_source_set_exec_callback,
            data_source.raw(),
            self.exec_callback
        )?;

        // Only registered through `with_progress`: once a callback is set,
        // DuckDB reports 0% instead of unknown progress when it sets no value.
        if self.progress_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_progress_callback,
                data_source.raw(),
                self.progress_callback
            )?;
        }

        // Only registered through `with_filter_pushdown`, so that DuckDB does
        // not ask a function that cannot claim any filter.
        if self.filter_pushdown_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_filter_pushdown_callback,
                handle.raw(),
                self.filter_pushdown_callback
            )?;
        }

        // Partitioning requires partition data; register both only when requested.
        // The partition data callback also controls batch ordering.
        if self.partition_data_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_partition_data_callback,
                data_source.raw(),
                self.partition_data_callback
            )?;

            check_api_call!(
                ffi::duckdb_v2_table_function_set_partitioning_callback,
                handle.raw(),
                self.partitioning_callback
            )?;
        }

        if self.claim_batch_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_claim_batch_callback,
                data_source.raw(),
                self.claim_batch_callback
            )?;
        }

        if self.metrics_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_data_source_set_metrics_callback,
                data_source.raw(),
                self.metrics_callback
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_data_source,
            handle.raw(),
            data_source.raw()
        )?;

        if self.get_bind_info_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_get_bind_info_callback,
                handle.raw(),
                self.get_bind_info_callback
            )?;
        }

        if self.stats_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_stats_callback,
                handle.raw(),
                self.stats_callback
            )?;
        }

        if self.to_string_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_table_function_set_to_string_callback,
                handle.raw(),
                self.to_string_callback
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_table_function_set_bind_callback,
            handle.raw(),
            self.bind_callback
        )
    }

    fn register_as<C: FunctionRegistrar>(mut self, link: &C, implementation: &Arc<T>) -> Result<()> {
        let handle = link.create_table_function_handle()?;
        self.build(&handle, link, implementation)?;

        link.register_table_function_handle(handle)
    }

    pub(crate) fn register_reader<C: FunctionRegistrar>(self, link: &C, implementation: &Arc<T>) -> Result<()> {
        if self.implementation.is_some() {
            return Err(Error::invalid_input(format!(
                "the copy function supplies the implementation of its reader {:?}: create it with `for_copy`",
                self.name
            )));
        }
        self.register_as(link, implementation)
    }

    /// Register through a connection, consuming the builder.
    /// Returns an error for a [`for_copy`](Self::for_copy) reader, which its copy function registers.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let Some(implementation) = self.implementation.take() else {
            return Err(Error::invalid_input(format!(
                "table function {:?} has no implementation: register it through a `CopyFunctionBuilder`",
                self.name
            )));
        };
        self.register_as(link, &implementation)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
