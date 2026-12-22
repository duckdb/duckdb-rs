use crate::table_function::TableFunctionBuilder;

/// Configures the table function a `COPY FROM` format reads through, created with
/// [`for_copy`](TableFunctionBuilder::for_copy).
///
/// DuckDB passes the reader the file path as its first argument and the statement's options as
/// named arguments, rejecting options the signature does not declare. Its bind callback must
/// declare the columns of
/// [`TableBindInput::expected_columns`](crate::table_function::TableBindInput::expected_columns),
/// which is empty when SQL calls the reader directly.
pub type CopyFromBuilder<T> = TableFunctionBuilder<T>;

#[derive(Debug)]
pub(super) enum CopyFromSource<T> {
    Reader(Box<CopyFromBuilder<T>>),
    Existing(String),
}
