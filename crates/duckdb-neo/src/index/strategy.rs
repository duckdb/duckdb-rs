use alloc::{string::String, vec, vec::Vec};

use crate::{Result, check_api_call, ffi, handles::IndexTypeBuilderHandle, logical_type::LogicalType, raw::RawExt};

/// A filter an index can scan for: a call of a scalar function with a key of the index as one
/// argument and constants as the others.
///
/// Operators are functions named `=`, `<`, `>=` and so on. `BETWEEN` arrives as its two comparisons, and
/// `key IN (...)` as `list_contains` with the key at position 1. Filters match the first strategy that fits.
#[derive(Debug, Clone)]
pub struct IndexFilterStrategy {
    id: u64,
    function_name: String,
    function_schema: Option<String>,
    key_argument: usize,
    argument_types: Vec<Option<LogicalType>>,
}

impl IndexFilterStrategy {
    /// Match calls of `function_name` with the key as first argument. Scan keys carry `id`, which
    /// DuckDB does not interpret, so strategies can share one.
    pub fn new(id: u64, function_name: impl Into<String>) -> Self {
        Self {
            id,
            function_name: function_name.into(),
            function_schema: None,
            key_argument: 0,
            argument_types: vec![],
        }
    }

    /// The schema of the function in the system catalog, `main` by default.
    pub fn function_schema(mut self, schema: impl Into<String>) -> Self {
        self.function_schema = Some(schema.into());
        self
    }

    /// The position of the key among the arguments, 0 by default: `1` matches `constant < key`.
    pub fn key_argument(mut self, position: usize) -> Self {
        self.key_argument = position;
        self
    }

    /// Match only calls with exactly these argument types, the key's included; `None` is any type.
    /// Without this every overload of the function matches.
    pub fn argument_types(mut self, types: impl IntoIterator<Item = Option<LogicalType>>) -> Self {
        self.argument_types = types.into_iter().collect();
        self
    }

    pub(super) fn register(&self, handle: &IndexTypeBuilderHandle) -> Result<()> {
        let strategy = check_api_call!(
            ffi::duckdb_v2_index_type_add_strategy,
            handle.raw(),
            ffi::DUCKDB_V2_INDEX_STRATEGY_KIND::DUCKDB_V2_INDEX_STRATEGY_KIND_FILTER,
            self.id,
            RET
        )?;

        check_api_call!(
            ffi::duckdb_v2_index_strategy_set_function_name,
            strategy,
            self.function_name.as_ptr().cast(),
            self.function_name.len() as ffi::idx_t
        )?;

        if let Some(schema) = &self.function_schema {
            check_api_call!(
                ffi::duckdb_v2_index_strategy_set_function_schema,
                strategy,
                schema.as_ptr().cast(),
                schema.len() as ffi::idx_t
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_index_strategy_set_key_argument,
            strategy,
            self.key_argument as ffi::idx_t
        )?;

        for argument_type in &self.argument_types {
            check_api_call!(
                ffi::duckdb_v2_index_strategy_add_argument_type,
                strategy,
                argument_type.as_ref().map_or(core::ptr::null_mut(), RawExt::raw)
            )?;
        }

        Ok(())
    }
}
