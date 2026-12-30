use alloc::{boxed::Box, string::String, sync::Arc};

use super::{CopyFromBuilder, CopyToBuilder, from::CopyFromSource};
use crate::{Result, builder_helpers::share_opaque, check_api_call, connection::FunctionRegistrar, ffi, raw::RawExt};

/// Builds and registers a user-defined `COPY TO` and/or `COPY FROM` format.
///
/// Both sides share one implementation. A [`CopyFromBuilder`] is registered as a table function
/// of its own first, and stays registered if registering the format fails; register inside a
/// transaction to undo both.
#[derive(Debug)]
pub struct CopyFunctionBuilder<T> {
    name: String,
    user_data: Arc<T>,
    to: Option<CopyToBuilder<T>>,
    from: Option<CopyFromSource<T>>,
}

impl<T> CopyFunctionBuilder<T> {
    fn new(
        name: impl Into<String>,
        user_data: T,
        to: Option<CopyToBuilder<T>>,
        from: Option<CopyFromSource<T>>,
    ) -> Self {
        Self {
            name: name.into(),
            user_data: Arc::new(user_data),
            to,
            from,
        }
    }

    /// Create a format that supports `COPY TO`.
    pub fn with_to(name: impl Into<String>, to: CopyToBuilder<T>, user_data: T) -> Self {
        Self::new(name, user_data, Some(to), None)
    }

    /// Create a format that supports `COPY FROM`.
    pub fn with_from(name: impl Into<String>, from: CopyFromBuilder<T>, user_data: T) -> Self {
        Self::new(name, user_data, None, Some(CopyFromSource::Reader(Box::new(from))))
    }

    /// Create a format that supports both directions, sharing one implementation.
    pub fn with_to_and_from(
        name: impl Into<String>,
        to: CopyToBuilder<T>,
        from: CopyFromBuilder<T>,
        user_data: T,
    ) -> Self {
        Self::new(name, user_data, Some(to), Some(CopyFromSource::Reader(Box::new(from))))
    }

    /// Read `COPY FROM` through the registered table function `table_function`, which keeps its own
    /// implementation. Replaces a reader set before.
    pub fn read_through(mut self, table_function: impl Into<String>) -> Self {
        self.from = Some(CopyFromSource::Existing(table_function.into()));
        self
    }

    /// Register through a connection or extension, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        check_api_call!(
            ffi::duckdb_v2_copy_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        // The reader gets the implementation through its table function: DuckDB does not pass it on.
        if let Some(to) = &self.to {
            check_api_call!(
                ffi::duckdb_v2_copy_function_set_user_data,
                handle.raw(),
                &mut share_opaque(&self.user_data)
            )?;
            to.build(&handle)?;
        }

        if let Some(from) = self.from {
            let table_function = match from {
                CopyFromSource::Existing(name) => name,
                CopyFromSource::Reader(reader) => {
                    let name = reader.name.clone();
                    reader.register_with(link, &self.user_data)?;
                    name
                }
            };

            check_api_call!(
                ffi::duckdb_v2_copy_from_set_table_function,
                handle.raw(),
                table_function.as_ptr().cast(),
                table_function.len() as u64
            )?;
        }

        link.register_copy_function_handle(handle)
    }
}

impl CopyFunctionBuilder<()> {
    /// Create a format that supports `COPY FROM` through the registered table function `table_function`.
    pub fn with_from_existing(name: impl Into<String>, table_function: impl Into<String>) -> Self {
        Self::new(name, (), None, Some(CopyFromSource::Existing(table_function.into())))
    }
}
