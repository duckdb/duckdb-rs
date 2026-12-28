use super::{TableFunctionBuilder, TableFunctionCallbacks};
use crate::{builder_helpers::ffi_enum_redeclaration, ffi};

ffi_enum_redeclaration! {
    /// A column a table function can produce next to the columns it declares in bind.
    ///
    /// Declared with [`TableFunctionBuilder::add_virtual_column`]. The scan sees it as
    /// [`ColumnIndex::Virtual`](crate::data_source::ColumnIndex::Virtual).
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

impl<T: TableFunctionCallbacks, I> TableFunctionBuilder<T, I> {
    /// Declare a virtual column the scan produces when a query asks for it; requires projection pushdown.
    pub fn add_virtual_column(mut self, virtual_column: TableVirtualColumn) -> Self {
        self.virtual_columns.push(virtual_column);
        self
    }
}
