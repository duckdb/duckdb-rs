use alloc::vec::Vec;

use super::TableFunctionCallbacks;
use crate::{
    Result,
    bind_arguments::BindArguments,
    builder_helpers::{ffi_enum_redeclaration, get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
    ffi_str::DuckDBStr,
    logical_type::LogicalType,
    raw::RawExt,
};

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

pub(super) fn bind_callback<T: TableFunctionCallbacks>(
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
