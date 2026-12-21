//! User-defined `COPY TO` and `COPY FROM` formats.
//!
//! Implement [`CopyToFunctionCallbacks`] to inspect input columns, initialize the
//! destination, prepare batch data, flush it alongside the retained input
//! [`ColumnDataCollection`](crate::column_data_collection::ColumnDataCollection),
//! and finalize the output. Implement [`CopyFromFunctionCallbacks`] to bind the
//! file path and target columns, optionally set up shared and worker-local read
//! state, and produce output chunks. A type may implement either trait, or both
//! to support the format's name on both sides of `COPY`. Register with
//! [`CopyFunctionBuilder`]; opt into reporting `RETURN_STATS` statistics with
//! [`CopyToStatisticsCallbacks`], and into `FILE_SIZE_BYTES` with [`CopyToFileSizeCallbacks`].

use alloc::string::String;

use crate::{
    Result, builder_helpers::OpaqueHandle, check_api_call, connection::FunctionRegistrar, ffi,
    handles::CopyFunctionBuilderHandle, raw::RawExt,
};

/// Declares a copy callback input over `$info`, with the accessors its callback can use.
macro_rules! copy_input {
    (
        $(#[$meta:meta])*
        $name:ident: $callbacks:ident($info:ty) { $($accessor:ident = $getter:path),* $(,)? }
    ) => {
        $(#[$meta])*
        #[derive(Debug)]
        pub struct $name<'a, T: ?Sized> {
            info: $info,
            lifetime: PhantomData<&'a ()>,
            callbacks: PhantomData<fn(&T)>,
        }

        impl<'a, T: ?Sized> $name<'a, T> {
            fn new(info: $info) -> Self {
                Self {
                    info,
                    lifetime: PhantomData,
                    callbacks: PhantomData,
                }
            }
        }

        impl<'a, T: $callbacks + ?Sized> $name<'a, T> {
            $(copy_input!(@accessor $accessor, $getter);)*
        }
    };
    (@accessor to_bind_data, $getter:path) => {
        /// The data the bind callback returned.
        pub fn bind_data(&self) -> Result<&'a T::BindData> {
            get_callback_data!(&'a CopyFunctionBindData<T::BindData>, $getter, self.info).map(|bound| &bound.data)
        }
    };
    (@accessor from_bind_data, $getter:path) => {
        /// The data the bind callback returned.
        pub fn bind_data(&self) -> Result<&'a T::BindData> {
            get_callback_data!(&'a CopyFromFunctionBindData<T::BindData>, $getter, self.info).map(|bound| &bound.data)
        }
    };
    (@accessor init_data, $getter:path) => {
        /// The data the init callback returned for this output file.
        pub fn init_data(&self) -> Result<&'a T::InitData> {
            get_callback_data!(&'a T::InitData, $getter, self.info)
        }
    };
    (@accessor global_state, $getter:path) => {
        /// The state the global init callback returned, if any.
        pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
            get_callback_data!(Option<&'a T::GlobalState>, $getter, self.info)
        }
    };
}

mod from;
mod statistics;
mod to;

pub use from::{
    CopyFromBindInput, CopyFromCardinality, CopyFromExecInput, CopyFromFunctionCallbacks, CopyFromInitGlobalInput,
    CopyFromInitLocalInput, CopyFromProgressInput,
};
pub use statistics::{
    CopyToFileSizeCallbacks, CopyToFileSizeInput, CopyToStatistics, CopyToStatisticsCallbacks, CopyToStatisticsInput,
};
pub use to::{
    CopyToBatchInput, CopyToBatchSizeInput, CopyToBindInput, CopyToFinalizeInput, CopyToFlushInput,
    CopyToFunctionCallbacks, CopyToInitInput,
};

/// Builds and registers a user-defined `COPY TO` and/or `COPY FROM` format.
#[derive(Debug)]
pub struct CopyFunctionBuilder<T> {
    user_data: OpaqueHandle<T>,
    name: String,
    progress: bool,
    fallback_file_extension: Option<String>,
    statistics_callback: ffi::duckdb_v2_copy_to_statistics_callback_fn,
    file_size_callback: ffi::duckdb_v2_copy_to_file_size_callback_fn,
}

impl<T> CopyFunctionBuilder<T> {
    /// Create a copy-function builder with its SQL format name.
    pub fn new(name: impl Into<String>, implementation: T) -> Self {
        Self {
            name: name.into(),
            user_data: OpaqueHandle::new(implementation),
            progress: false,
            fallback_file_extension: None,
            statistics_callback: None,
            file_size_callback: None,
        }
    }

    /// Set the extension, without a leading dot, for files DuckDB names itself (e.g. `PARTITION_BY`).
    pub fn with_fallback_extension(mut self, value: impl Into<String>) -> Self {
        self.fallback_file_extension = Some(value.into());
        self
    }
}

impl<T> CopyFunctionBuilder<T> {
    fn build_common(&self, handle: &CopyFunctionBuilderHandle) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_copy_function_set_name,
            handle.raw(),
            self.name.as_ptr().cast(),
            self.name.len() as u64
        )?;

        check_api_call!(
            ffi::duckdb_v2_copy_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        if let Some(extension) = &self.fallback_file_extension {
            check_api_call!(
                ffi::duckdb_v2_copy_function_set_file_extension,
                handle.raw(),
                extension.as_ptr().cast(),
                extension.len() as u64
            )
        } else {
            Ok(())
        }
    }
}

impl<T: CopyToFunctionCallbacks + CopyFromFunctionCallbacks> CopyFunctionBuilder<T> {
    /// Register both `COPY TO` and `COPY FROM` through a connection, consuming the builder.
    pub fn register_to_and_from<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_copy_function_handle()?;
        self.build(&handle)?;
        self.set_from_callbacks(&handle, link)?;

        link.register_copy_function_handle(handle)
    }
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
