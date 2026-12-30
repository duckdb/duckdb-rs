#[cfg(feature = "std")]
use alloc::boxed::Box;
#[cfg(feature = "std")]
use std::sync::OnceLock;

use crate::{Result, data_chunk::DataChunk, logical_type::LogicalTypeID};

/// The global state of one scan, with the column types its exec callback would otherwise ask
/// DuckDB for on every call.
///
/// DuckDB fixes the columns per scan: projection pushdown can request different ones from two
/// scans that share their bind data. The first execution fetches the types.
/// Without `std` they are not cached, and each vector fetches its own.
#[derive(Debug)]
pub(super) struct ScanState<G> {
    pub(super) data: G,
    #[cfg(feature = "std")]
    column_type_ids: OnceLock<Box<[LogicalTypeID]>>,
}

impl<G> ScanState<G> {
    pub(super) fn new(data: G) -> Self {
        Self {
            data,
            #[cfg(feature = "std")]
            column_type_ids: OnceLock::new(),
        }
    }

    #[cfg(feature = "std")]
    #[inline]
    pub(super) fn column_type_ids(&self, output: &DataChunk<'_>) -> Result<Option<&[LogicalTypeID]>> {
        match self.column_type_ids.get() {
            Some(type_ids) => Ok(Some(type_ids)),
            None => self.init_column_type_ids(output).map(Some),
        }
    }

    #[cfg(not(feature = "std"))]
    #[inline(always)]
    pub(super) fn column_type_ids(&self, _output: &DataChunk<'_>) -> Result<Option<&[LogicalTypeID]>> {
        Ok(None)
    }

    #[cfg(feature = "std")]
    #[cold]
    #[inline(never)]
    fn init_column_type_ids(&self, output: &DataChunk<'_>) -> Result<&[LogicalTypeID]> {
        let type_ids = output.fetch_type_ids()?;
        Ok(self.column_type_ids.get_or_init(|| type_ids))
    }
}
