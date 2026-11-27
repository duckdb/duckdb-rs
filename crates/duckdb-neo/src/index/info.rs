use alloc::{format, vec::Vec};
use core::marker::PhantomData;

use crate::{
    Error, Result, builder_helpers::get_callback_data, check_api_call, ffi, ffi_str::DuckDBStr,
    logical_type::LogicalType, value::Value,
};

/// What every callback receives about the index it serves.
#[derive(Debug, Clone, Copy)]
pub(super) struct IndexInfo<'a> {
    handle: ffi::duckdb_v2_index_info_handle,
    _callback: PhantomData<&'a ()>,
}

impl<'a> IndexInfo<'a> {
    pub(super) fn new(handle: ffi::duckdb_v2_index_info_handle) -> Self {
        Self {
            handle,
            _callback: PhantomData,
        }
    }

    pub(super) fn user_data<T>(&self) -> Result<&'a T> {
        get_callback_data!(&'a T, ffi::duckdb_v2_index_info_get_user_data, self.handle)
    }

    /// # Safety
    /// The create callback must have set an `S`, and no mutable reference to it may be live.
    pub(super) unsafe fn state<S>(&self) -> Result<&'a S> {
        get_callback_data!(&'a S, ffi::duckdb_v2_index_info_get_state, self.handle)
    }

    /// # Safety
    /// As for [`Self::state`], and no other reference to the state may be live.
    pub(super) unsafe fn state_mut<S>(&self) -> Result<&'a mut S> {
        get_callback_data!(&'a mut S, ffi::duckdb_v2_index_info_get_state, self.handle)
    }

    pub(super) fn name(&self) -> Result<&'a str> {
        check_api_call!(ffi::duckdb_v2_index_info_get_index_name, self.handle, RET, RET_2)
            .and_then(|name| text(name, "index name"))
    }

    pub(super) fn key_count(&self) -> Result<usize> {
        check_api_call!(ffi::duckdb_v2_index_info_get_key_count, self.handle, RET).map(|count| count as usize)
    }

    pub(super) fn key_type(&self, index: usize) -> Result<LogicalType> {
        check_api_call!(
            ffi::duckdb_v2_index_info_get_key_type,
            self.handle,
            index as ffi::idx_t,
            RET
        )
        .map(LogicalType::from_handle)
    }

    pub(super) fn options(&self) -> Result<Vec<(&'a str, Value)>> {
        (0..self.option_count()?)
            .map(|index| Ok((self.option_name(index)?, self.option_value(index)?)))
            .collect()
    }

    pub(super) fn option(&self, name: &str) -> Result<Option<Value>> {
        for index in 0..self.option_count()? {
            if self.option_name(index)?.eq_ignore_ascii_case(name) {
                return self.option_value(index).map(Some);
            }
        }
        Ok(None)
    }

    fn option_count(&self) -> Result<ffi::idx_t> {
        check_api_call!(ffi::duckdb_v2_index_info_get_option_count, self.handle, RET)
    }

    fn option_name(&self, index: ffi::idx_t) -> Result<&'a str> {
        check_api_call!(
            ffi::duckdb_v2_index_info_get_option_name,
            self.handle,
            index,
            RET,
            RET_2
        )
        .and_then(|name| text(name, "option name"))
    }

    fn option_value(&self, index: ffi::idx_t) -> Result<Value> {
        check_api_call!(ffi::duckdb_v2_index_info_get_option_value, self.handle, index, RET)
            .map(|handle| Value { handle })
    }
}

fn text<'a>(raw: (*const core::ffi::c_char, ffi::idx_t), what: &str) -> Result<&'a str> {
    DuckDBStr::from_raw(raw)
        .as_str()
        .ok_or_else(|| Error::internal(format!("{what} is NULL")))
}

/// Declares what a callback works with: a getter for each field, and what all callbacks share.
///
/// Each input keeps the handle of its operation, so getters DuckDB adds to it need no new callback signature.
macro_rules! index_input {
    (
        $(#[$meta:meta])*
        pub struct $input:ident<$lifetime:lifetime>($handle:ty) {
            $($(#[$field_meta:meta])* $field:ident: $ty:ty),* $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, $crate::AsRaw)]
        pub struct $input<$lifetime> {
            handle: $handle,
            info: $crate::index::info::IndexInfo<$lifetime>,
            $($field: $ty),*
        }

        impl<$lifetime> $input<$lifetime> {
            $(
                $(#[$field_meta])*
                pub fn $field(&self) -> &$ty {
                    &self.$field
                }
            )*

            /// The name of the index.
            pub fn name(&self) -> $crate::Result<&$lifetime str> {
                self.info.name()
            }

            /// The number of keys: the expressions between the parentheses of `CREATE INDEX`.
            pub fn key_count(&self) -> $crate::Result<usize> {
                self.info.key_count()
            }

            /// The type of the key at `index`; fails when it is out of bounds.
            pub fn key_type(&self, index: usize) -> $crate::Result<$crate::logical_type::LogicalType> {
                self.info.key_type(index)
            }

            /// The options of the `WITH` clause of `CREATE INDEX`, ordered by name.
            pub fn options(&self) -> $crate::Result<::alloc::vec::Vec<(&$lifetime str, $crate::value::Value)>> {
                self.info.options()
            }

            /// The `WITH` option called `name`, in any case, or `None` when it was not passed.
            pub fn option(&self, name: &str) -> $crate::Result<Option<$crate::value::Value>> {
                self.info.option(name)
            }
        }
    };
}

pub(super) use index_input;
