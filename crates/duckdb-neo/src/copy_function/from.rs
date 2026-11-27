use alloc::{boxed::Box, string::String};

use crate::{data_source::DataSourceBuilder, table_function::TableFunctionBuilder};

/// Configures the table function a `COPY FROM` format reads through, created over a
/// [`CopyDataSourceBuilder`]. Its [`CopyFunctionBuilder`](super::CopyFunctionBuilder) registers it.
///
/// The signature must require just the path, as `VARCHAR` or `ANY`. SQL can also call the reader by
/// its name, for which `read_<format>` is recommended.
///
/// DuckDB passes the reader the file path as its first argument and the statement's options as
/// named arguments, rejecting options the signature does not declare. Its bind callback must
/// declare the columns of
/// [`TableBindInput::expected_columns`](crate::table_function::TableBindInput::expected_columns),
/// which is empty when SQL calls the reader directly.
pub type CopyFromBuilder<T> = TableFunctionBuilder<T, ()>;

/// Configures the data source of a [`CopyFromBuilder`], created with [`default`](Default::default).
///
/// It scans with the implementation given to the [`CopyFunctionBuilder`](super::CopyFunctionBuilder),
/// so a data source with its own is rejected:
///
/// ```compile_fail,E0308
/// use duckdb_neo::{
///     copy_function::CopyFromBuilder, data_source::DataSourceBuilder, signature::SignatureBuilder,
///     table_function::TableFunctionCallbacks,
/// };
///
/// fn reader<T: TableFunctionCallbacks>(implementation: T) -> CopyFromBuilder<T> {
///     CopyFromBuilder::new("read", SignatureBuilder::new(), DataSourceBuilder::new(implementation))
/// }
/// ```
pub type CopyDataSourceBuilder<T> = DataSourceBuilder<T, ()>;

#[derive(Debug)]
pub(super) enum CopyFromSource<T> {
    Reader(Box<CopyFromBuilder<T>>),
    Existing(String),
}
