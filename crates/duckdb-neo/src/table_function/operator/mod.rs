//! Table in-out functions, whose rows an operator produces from an input instead of a scan.
//! The input is either the call's arguments or a table passed as a subquery.

use std::{marker::PhantomData, sync::Arc};

use super::{TableBindCallbacks, TableFunctionCommon};
use crate::{
    Result,
    builder_helpers::{callback_trampoline, ffi_enum_redeclaration, get_callback_data, into_opaque},
    check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    enums::TableFunctionProperty,
    ffi,
    handles::{DataSourceHandle, TableFunctionBuilderHandle},
    operator::{OperatorBuilder, OperatorCallbacks},
    raw::RawExt,
    signature::SignatureBuilder,
};

ffi_enum_redeclaration! {
    /// Where the input chunks of an [`OperatorTableFunctionBuilder`]'s operator come from.
    ///
    /// [`TableBindInput::input_column_count`](super::TableBindInput::input_column_count)
    /// and its siblings describe the input columns during bind.
    pub enum TableOperatorInput <- ffi::DUCKDB_V2_TABLE_OPERATOR_INPUT {
        /// The positional arguments, one input row per set of them.
        ///
        /// Constant arguments, e.g. `f(1)`, are a single input row. Arguments that reference a
        /// preceding table, e.g. `FROM t, f(t.x)`, are one row per row of `t`, and every produced
        /// row is joined to the row it was produced for. The operator cannot finalize.
        Arguments = DUCKDB_V2_TABLE_OPERATOR_INPUT_ARGUMENTS,
        /// A table passed as a subquery, e.g. `f((SELECT * FROM t))`, possibly on several threads.
        ///
        /// The table is the only positional argument, so the signature may only declare named parameters.
        /// Such a function cannot be overloaded, and cannot finalize when the table is correlated with an outer query.
        Table = DUCKDB_V2_TABLE_OPERATOR_INPUT_TABLE,
    }
}

/// Reports the progress of an [`OperatorTableFunctionBuilder`]'s operator.
///
/// Enable the callback with [`OperatorTableFunctionBuilder::with_progress`]. DuckDB only asks
/// a function called with constant [`TableOperatorInput::Arguments`], which runs as a scan;
/// otherwise the query's progress is that of the input.
pub trait TableOperatorProgressCallbacks: OperatorCallbacks {
    /// **Progress:** report execution progress from `0.0` to `1.0`; `None` reports `0.0`.
    fn progress(&self, context: &Context, input: TableOperatorProgressInput<'_, Self>) -> Result<Option<f64>>;
}

/// What [`TableOperatorProgressCallbacks::progress`] works with, valid for the callback.
#[derive(Debug)]
pub struct TableOperatorProgressInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_data_source_progress_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: OperatorCallbacks + ?Sized> TableOperatorProgressInput<'a, T> {
    /// The data [`TableBindCallbacks::bind`] returned.
    pub fn bind_data(&self) -> Result<&'a T::BindData> {
        get_callback_data!(
            &'a T::BindData,
            ffi::duckdb_v2_data_source_progress_get_bind_data,
            self.info
        )
    }

    /// The state [`init_global`](crate::operator::OperatorInitGlobalCallbacks::init_global) returned, if enabled.
    pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
        get_callback_data!(
            Option<&'a T::GlobalState>,
            ffi::duckdb_v2_data_source_progress_get_global_state,
            self.info
        )
    }
}

fn progress_callback<O: TableOperatorProgressCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_data_source_progress_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Arc<O>, ffi::duckdb_v2_data_source_progress_get_user_data, info)?;
    let input = TableOperatorProgressInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };

    if let Some(progress) = O::progress(user_data, context, input)? {
        check_api_call!(ffi::duckdb_v2_data_source_progress_set_progress, info, progress)?
    }

    Ok(())
}

/// Builds and registers a table in-out function, whose rows an operator produces from an input.
///
/// Unlike a [`TableFunctionBuilder`](super::TableFunctionBuilder), it transforms its
/// [`TableOperatorInput`] instead of scanning, so the scan-only features are missing:
/// filter and projection pushdown, partitioning, metrics and virtual columns.
#[derive(Debug)]
pub struct OperatorTableFunctionBuilder<T: TableBindCallbacks, O: OperatorCallbacks<BindData = T::BindData>> {
    pub(super) common: TableFunctionCommon<T>,
    operator: OperatorBuilder<O>,
    input: TableOperatorInput,
    progress_callback: ffi::duckdb_v2_data_source_progress_callback_fn,
}

impl<T: TableBindCallbacks, O: OperatorCallbacks<BindData = T::BindData>> OperatorTableFunctionBuilder<T, O> {
    /// Create a builder from a name, signature, bind implementation, and the operator producing the rows from `input`.
    pub fn new(
        name: &str,
        signature: SignatureBuilder,
        implementation: T,
        operator: OperatorBuilder<O>,
        input: TableOperatorInput,
    ) -> Self {
        Self {
            common: TableFunctionCommon::new(name, signature, implementation),
            operator,
            input,
            progress_callback: None,
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: TableFunctionProperty) -> Self {
        self.common.set_property(item);
        self
    }

    fn build(&mut self, handle: &TableFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        self.common.build(handle, link)?;

        let operator = self.operator.build(link)?;
        check_api_call!(
            ffi::duckdb_v2_table_function_set_operator,
            handle.raw(),
            operator.raw(),
            self.input.into()
        )?;

        // An operator reads no data source; one that holds only the progress callback
        // reports progress, reading the operator's user data and global state.
        if self.progress_callback.is_some() {
            let data_source = DataSourceHandle::create(link)?;
            check_api_call!(
                ffi::duckdb_v2_data_source_set_user_data,
                data_source.raw(),
                &mut into_opaque(Arc::clone(&self.operator.implementation))
            )?;
            check_api_call!(
                ffi::duckdb_v2_data_source_set_progress_callback,
                data_source.raw(),
                self.progress_callback
            )?;
            check_api_call!(
                ffi::duckdb_v2_table_function_set_data_source,
                handle.raw(),
                data_source.raw()
            )?;
        }

        Ok(())
    }

    /// Register through a connection, consuming the builder.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let handle = link.create_table_function_handle()?;
        self.build(&handle, link)?;

        link.register_table_function_handle(handle)
    }
}

impl<T: TableBindCallbacks, O: TableOperatorProgressCallbacks<BindData = T::BindData>>
    OperatorTableFunctionBuilder<T, O>
{
    /// Report progress through [`TableOperatorProgressCallbacks::progress`].
    pub fn with_progress(mut self) -> Self {
        self.progress_callback = callback_trampoline! {
            O = TableOperatorProgressCallbacks,
            args = (info: ffi::duckdb_v2_data_source_progress_info_handle),
            exec = progress_callback,
        };
        self
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
