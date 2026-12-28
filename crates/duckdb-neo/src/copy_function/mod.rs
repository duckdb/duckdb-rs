//! User-defined `COPY TO` and `COPY FROM` formats.
//!
//! Implement [`CopyToFunctionCallbacks`] to inspect input columns, initialize the
//! destination, prepare batch data, flush it alongside the retained input
//! [`ColumnDataCollection`](crate::column_data_collection::ColumnDataCollection),
//! and finalize the output, and configure it with [`CopyToBuilder`]. `COPY FROM`
//! reads through a table function: implement
//! [`TableFunctionCallbacks`](crate::table_function::TableFunctionCallbacks) and
//! configure it with [`CopyFromBuilder`], or name a registered one. A type may
//! implement either trait, or both to support the format's name on both sides of
//! `COPY`. Register with [`CopyFunctionBuilder`]; opt into reporting `RETURN_STATS`
//! statistics with [`CopyToStatisticsCallbacks`], and into `FILE_SIZE_BYTES` with
//! [`CopyToFileSizeCallbacks`].

mod builder;
mod from;
mod to;

pub use builder::CopyFunctionBuilder;
pub use from::CopyFromBuilder;
pub use to::{
    CopyToBatchInput, CopyToBatchSizeInput, CopyToBindInput, CopyToBuilder, CopyToFileSizeCallbacks,
    CopyToFileSizeInput, CopyToFinalizeInput, CopyToFlushInput, CopyToFunctionCallbacks, CopyToInitInput,
    CopyToStatisticsCallbacks, CopyToStatisticsInput, CopyToStatisticsOutput,
};

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
