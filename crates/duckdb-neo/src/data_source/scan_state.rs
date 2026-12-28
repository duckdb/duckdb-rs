use std::sync::OnceLock;

use crate::{Result, data_chunk::DataChunk, logical_type::LogicalTypeID};

/// The global state of one scan, with the column types its exec callback would otherwise ask
/// DuckDB for on every call.
///
/// DuckDB fixes the columns per scan: projection pushdown can request different ones from two
/// scans that share their bind data. The first execution fetches the types.
#[derive(Debug)]
pub(super) struct ScanState<G> {
    pub(super) data: Option<G>,
    column_type_ids: OnceLock<Box<[LogicalTypeID]>>,
}

impl<G> ScanState<G> {
    pub(super) fn new(data: Option<G>) -> Self {
        Self {
            data,
            column_type_ids: OnceLock::new(),
        }
    }

    #[inline]
    pub(super) fn column_type_ids(&self, output: &DataChunk<'_>) -> Result<&[LogicalTypeID]> {
        match self.column_type_ids.get() {
            Some(type_ids) => Ok(type_ids),
            None => self.init_column_type_ids(output),
        }
    }

    #[cold]
    #[inline(never)]
    fn init_column_type_ids(&self, output: &DataChunk<'_>) -> Result<&[LogicalTypeID]> {
        let type_ids = output.fetch_type_ids()?;
        Ok(self.column_type_ids.get_or_init(|| type_ids))
    }
}
