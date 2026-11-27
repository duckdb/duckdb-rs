use alloc::format;

use super::{TableFunctionBuilder, TableFunctionCallbacks};
use crate::{Error, Result, builder_helpers::ffi_enum_redeclaration, ffi};

ffi_enum_redeclaration! {
    /// A column a table function can produce next to the columns it declares in bind.
    ///
    /// Declared with [`TableFunctionBuilder::add_virtual_column`]. The scan sees it as
    /// [`ColumnIndex::Virtual`].
    pub enum TableVirtualColumn <- ffi::DUCKDB_V2_TABLE_VIRTUAL_COLUMN {
        /// `file_row_number`, a `BIGINT` holding the position of the row within the file it was read from,
        /// counting from 0. A query asks for it by name.
        FileRowNumber = DUCKDB_V2_TABLE_VIRTUAL_COLUMN_FILE_ROW_NUMBER,
        /// Stands in for the declared columns when a query reads none of them, e.g. for `count(*)`.
        /// Only the size of its vector counts: set it and write no values. Without it, the scan
        /// produces its first declared column instead.
        Empty = DUCKDB_V2_TABLE_VIRTUAL_COLUMN_EMPTY,
    }
}

/// A column of a scan: one declared in bind, or a virtual column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnIndex {
    /// The column at this index in bind declaration order.
    Declared(usize),
    /// A virtual column declared with [`TableFunctionBuilder::add_virtual_column`].
    Virtual(TableVirtualColumn),
}

impl ColumnIndex {
    /// The bind-declared index, or `None` for a virtual column.
    pub fn declared(self) -> Option<usize> {
        match self {
            ColumnIndex::Declared(index) => Some(index),
            ColumnIndex::Virtual(_) => None,
        }
    }

    pub(crate) fn from_raw(index: ffi::idx_t) -> Result<Self> {
        // The C API identifies a virtual column by 2^63 plus its enum value.
        const VIRTUAL_COLUMN_START: ffi::idx_t = 1 << 63;
        let Some(offset) = index.checked_sub(VIRTUAL_COLUMN_START) else {
            return Ok(ColumnIndex::Declared(index as usize));
        };
        [TableVirtualColumn::FileRowNumber, TableVirtualColumn::Empty]
            .into_iter()
            .find(|column| *column as ffi::idx_t == offset)
            .map(ColumnIndex::Virtual)
            .ok_or_else(|| Error::api_error(format!("Unknown virtual column index {index:#x}")))
    }
}

impl<T: TableFunctionCallbacks> TableFunctionBuilder<T> {
    /// Declare a virtual column the scan produces when a query asks for it; requires projection pushdown.
    pub fn add_virtual_column(mut self, virtual_column: TableVirtualColumn) -> Self {
        self.virtual_columns.push(virtual_column);
        self
    }
}
