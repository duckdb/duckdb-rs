//! User-defined table functions.
//!
//! A table function plans a call and leaves producing the rows to a [data source](crate::data_source).
//! Implement [`TableFunctionCallbacks`] to bind arguments and declare output columns, next to the
//! [`DataSourceCallbacks`] that scan, and register both with [`TableFunctionBuilder`].
//!
//! Each further capability is a trait of its own, enabled by a `with_*` method on the builder.
//! Functions that can apply the query's filters themselves implement
//! [`TableFilterPushdownCallbacks`], and functions that know how their partitions line up with
//! columns implement [`TablePartitioningCallbacks`]. [`TableStatsCallbacks`] narrows column
//! statistics, and [`TableToStringCallbacks`] describes the scan in query plans. Readers wrapped
//! by a [`MultiFileFunctionBuilder`](crate::multi_file::MultiFileFunctionBuilder)
//! can also implement [`TableGetBindInfoCallbacks`].

mod bind;
mod builder;
mod filter_pushdown;
mod get_bind_info;
mod partitioning;
mod stats;
mod to_string;
mod virtual_columns;

pub use bind::{OrderPreservation, TableBindInput};
pub use builder::TableFunctionBuilder;
pub use filter_pushdown::{TableFilterPushdownCallbacks, TableFilterPushdownInput};
pub use get_bind_info::{TableGetBindInfoCallbacks, TableGetBindInfoInput};
pub use partitioning::{TablePartitionInfo, TablePartitioningCallbacks, TablePartitioningInput};
pub use stats::{TableStatsCallbacks, TableStatsInput};
pub use to_string::{TableToStringCallbacks, TableToStringInput};
pub use virtual_columns::TableVirtualColumn;

use crate::{Result, connection::Context, data_source::DataSourceCallbacks};

/// Plans the calls of a table function, which its [`DataSourceCallbacks`] then scan.
pub trait TableFunctionCallbacks: DataSourceCallbacks {
    /// **Bind:** validate arguments, declare columns, and create the data the scan shares.
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
