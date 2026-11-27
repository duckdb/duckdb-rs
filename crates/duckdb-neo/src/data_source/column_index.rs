use alloc::format;

use crate::{Error, Result, ffi, table_function::TableVirtualColumn};

/// A column of a scan: one declared in bind, or a virtual column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ColumnIndex {
    /// The column at this index in bind declaration order.
    Declared(usize),
    /// A virtual column declared with
    /// [`TableFunctionBuilder::add_virtual_column`](crate::table_function::TableFunctionBuilder::add_virtual_column).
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
