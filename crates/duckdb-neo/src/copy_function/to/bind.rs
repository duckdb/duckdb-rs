use alloc::{borrow::ToOwned, collections::BTreeMap, string::String, sync::Arc, vec::Vec};
use core::marker::PhantomData;

use super::CopyToFunctionCallbacks;
use crate::{
    Result,
    builder_helpers::{get_callback_data, into_opaque},
    check_api_call,
    connection::Context,
    ffi,
    ffi_str::DuckDBStr,
    logical_type::LogicalType,
    value::Value,
};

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

    /// Return format-specific options in a map with case-preserving keys.
    /// Engine-handled options are excluded; bare options yield `true`, lists unnamed structs.
    pub fn options(&self) -> Result<BTreeMap<String, Value>> {
        let len = self.option_count()?;
        let mut items = BTreeMap::new();

        for i in 0..len {
            let (name, value) = self.get_option(i)?;
            items.insert(name.to_owned(), value);
        }
        Ok(items)
    }
}

#[derive(Debug)]
pub(super) struct CopyFunctionBindData<T> {
    pub(super) data: T,
    pub(super) logical_types: Arc<[LogicalType]>,
}

pub(super) fn bind_to_callback<T: CopyToFunctionCallbacks>(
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
