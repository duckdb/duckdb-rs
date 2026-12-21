//! Streaming operators that transform a stream of input chunks into output chunks.
//!
//! DuckDB may run an operator on several threads at once: each thread processes
//! part of the input with a local state of its own, next to a global state all
//! threads share. Implement [`OperatorCallbacks`] to turn input chunks into
//! output chunks, and wrap the implementation in an [`OperatorBuilder`] to hand
//! it to an [`OperatorTableFunctionBuilder`](crate::table_function::OperatorTableFunctionBuilder).
//!
//! Every other part of an operator is optional and has its own trait, enabled
//! with the matching builder method:
//!
//! | Trait | Builder method | Purpose |
//! |-------|----------------|---------|
//! | [`OperatorInitGlobalCallbacks`] | [`with_init_global`](OperatorBuilder::with_init_global) | State shared by all threads, and an optional thread limit |
//! | [`OperatorInitLocalCallbacks`] | [`with_init_local`](OperatorBuilder::with_init_local) | State of one thread |
//! | [`OperatorFinalizeCallbacks`] | [`with_finalize`](OperatorBuilder::with_finalize) | Output held back until the input ends |

use std::{any::Any, marker::PhantomData, num::NonZeroUsize, sync::Arc};

use crate::{
    Result,
    builder_helpers::{callback_trampoline, ffi_enum_redeclaration, get_callback_data, into_opaque, register_callback},
    check_api_call,
    connection::{Context, HasFactory},
    data_chunk::DataChunk,
    ffi,
    handles::OperatorHandle,
    raw::RawExt,
};

ffi_enum_redeclaration! {
    /// What an execute call is done with, returned by [`OperatorCallbacks::execute`].
    pub enum OperatorResult <- ffi::DUCKDB_V2_OPERATOR_RESULT {
        /// The input chunk is consumed; execute runs again with the next one.
        NeedMoreInput = DUCKDB_V2_OPERATOR_RESULT_NEED_MORE_INPUT,
        /// The output chunk is full; execute runs again with the same input chunk.
        HaveMoreOutput = DUCKDB_V2_OPERATOR_RESULT_HAVE_MORE_OUTPUT,
        /// The operator needs no more input at all; every thread stops and none finalizes,
        /// so rows other threads held back are dropped.
        Finished = DUCKDB_V2_OPERATOR_RESULT_FINISHED,
    }
}

/// Declares an operator callback input over `$info`, with the accessors its callback can use.
macro_rules! operator_input {
    (
        $(#[$meta:meta])*
        $name:ident($info:ty) {
            bind_data = $bind_getter:path
            $(, global_state = $global_getter:path)?
            $(,)?
        }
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

        impl<'a, T: OperatorCallbacks + ?Sized> $name<'a, T> {
            /// The data the bind callback of the function running the operator returned.
            pub fn bind_data(&self) -> Result<&'a T::BindData> {
                get_callback_data!(&'a T::BindData, $bind_getter, self.info)
            }

            $(
                /// The state [`OperatorInitGlobalCallbacks::init_global`] returned, if enabled.
                pub fn global_state(&self) -> Result<Option<&'a T::GlobalState>> {
                    get_callback_data!(Option<&'a T::GlobalState>, $global_getter, self.info)
                }
            )?
        }
    };
}

operator_input! {
    /// What [`OperatorInitGlobalCallbacks::init_global`] and
    /// [`OperatorInitGlobalCallbacks::max_threads`] work with, valid for the callback.
    OperatorInitGlobalInput(ffi::duckdb_v2_operator_init_global_info_handle) {
        bind_data = ffi::duckdb_v2_operator_init_global_get_bind_data,
    }
}

operator_input! {
    /// What [`OperatorInitLocalCallbacks::init_local`] works with, valid for the callback.
    OperatorInitLocalInput(ffi::duckdb_v2_operator_init_local_info_handle) {
        bind_data = ffi::duckdb_v2_operator_init_local_get_bind_data,
        global_state = ffi::duckdb_v2_operator_init_local_get_global_state,
    }
}

operator_input! {
    /// What [`OperatorCallbacks::execute`] works with, valid for the callback.
    OperatorExecuteInput(ffi::duckdb_v2_operator_execute_info_handle) {
        bind_data = ffi::duckdb_v2_operator_execute_get_bind_data,
        global_state = ffi::duckdb_v2_operator_execute_get_global_state,
    }
}

operator_input! {
    /// What [`OperatorFinalizeCallbacks::finalize`] works with, valid for the callback.
    OperatorFinalizeInput(ffi::duckdb_v2_operator_finalize_info_handle) {
        bind_data = ffi::duckdb_v2_operator_finalize_get_bind_data,
        global_state = ffi::duckdb_v2_operator_finalize_get_global_state,
    }
}

fn init_global_callback<T: OperatorInitGlobalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_operator_init_global_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Arc<T>, ffi::duckdb_v2_operator_init_global_get_user_data, info)?;

    let global_state = T::init_global(user_data, context, OperatorInitGlobalInput::new(info))?;
    let max_threads = T::max_threads(user_data, context, OperatorInitGlobalInput::new(info), &global_state)?;

    if let Some(max_threads) = max_threads {
        check_api_call!(
            ffi::duckdb_v2_operator_init_global_set_max_threads,
            info,
            max_threads.get() as u64
        )?;
    }

    check_api_call!(
        ffi::duckdb_v2_operator_init_global_set_global_state,
        info,
        &mut into_opaque(global_state)
    )
}

fn init_local_callback<T: OperatorInitLocalCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_operator_init_local_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Arc<T>, ffi::duckdb_v2_operator_init_local_get_user_data, info)?;

    let local_state = T::init_local(user_data, context, OperatorInitLocalInput::new(info))?;

    check_api_call!(
        ffi::duckdb_v2_operator_init_local_set_local_state,
        info,
        &mut into_opaque(local_state)
    )
}

fn execute_callback<T: OperatorCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_operator_execute_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Arc<T>, ffi::duckdb_v2_operator_execute_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_operator_execute_get_local_state,
        info
    )?;

    let mut chunk = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_operator_execute_get_input_chunk, info, RET)?,
        false,
    )?;
    let mut output = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_operator_execute_get_output_chunk, info, RET)?,
        true,
    )?;

    let result = T::execute(
        user_data,
        context,
        OperatorExecuteInput::new(info),
        local_state,
        &mut chunk,
        &mut output,
    )?;

    check_api_call!(ffi::duckdb_v2_operator_execute_set_result, info, result.into())
}

fn finalize_callback<T: OperatorFinalizeCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_operator_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Arc<T>, ffi::duckdb_v2_operator_finalize_get_user_data, info)?;
    let local_state = get_callback_data!(
        Option<&mut T::LocalState>,
        ffi::duckdb_v2_operator_finalize_get_local_state,
        info
    )?;

    let mut output = DataChunk::borrowed(
        check_api_call!(ffi::duckdb_v2_operator_finalize_get_output_chunk, info, RET)?,
        true,
    )?;

    let have_more_output = T::finalize(
        user_data,
        context,
        OperatorFinalizeInput::new(info),
        local_state,
        &mut output,
    )?;

    check_api_call!(
        ffi::duckdb_v2_operator_finalize_set_have_more_output,
        info,
        have_more_output
    )
}

/// Builds a streaming operator.
///
/// Optional callbacks are only registered through their `with_*` method,
/// so DuckDB falls back to its defaults for the others.
#[derive(Debug)]
pub struct OperatorBuilder<T: OperatorCallbacks> {
    pub(crate) implementation: Arc<T>,
    init_global: ffi::duckdb_v2_operator_init_global_callback_fn,
    init_local: ffi::duckdb_v2_operator_init_local_callback_fn,
    finalize: ffi::duckdb_v2_operator_finalize_callback_fn,
}

impl<T: OperatorCallbacks> OperatorBuilder<T> {
    /// Create a builder that transforms its input with `implementation`.
    pub fn new(implementation: T) -> Self {
        Self {
            implementation: Arc::new(implementation),
            init_global: None,
            init_local: None,
            finalize: None,
        }
    }

    pub(crate) fn build<F: HasFactory + ?Sized>(&self, link: &F) -> Result<OperatorHandle> {
        let handle = OperatorHandle::create(link)?;

        check_api_call!(
            ffi::duckdb_v2_operator_set_user_data,
            handle.raw(),
            &mut into_opaque(Arc::clone(&self.implementation))
        )?;

        register_callback! {
            T = OperatorCallbacks,
            cb = ffi::duckdb_v2_operator_set_execute_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_operator_execute_info_handle),
            exec = execute_callback,
        }?;

        if self.init_global.is_some() {
            check_api_call!(
                ffi::duckdb_v2_operator_set_init_global_callback,
                handle.raw(),
                self.init_global
            )?;
        }
        if self.init_local.is_some() {
            check_api_call!(
                ffi::duckdb_v2_operator_set_init_local_callback,
                handle.raw(),
                self.init_local
            )?;
        }
        if self.finalize.is_some() {
            check_api_call!(
                ffi::duckdb_v2_operator_set_finalize_callback,
                handle.raw(),
                self.finalize
            )?;
        }

        Ok(handle)
    }
}

impl<T: OperatorInitGlobalCallbacks> OperatorBuilder<T> {
    /// Create the shared state and thread limit through [`OperatorInitGlobalCallbacks`].
    ///
    /// Without this the global state is `None`.
    pub fn with_init_global(mut self) -> Self {
        self.init_global = callback_trampoline! {
            T = OperatorInitGlobalCallbacks,
            args = (info: ffi::duckdb_v2_operator_init_global_info_handle),
            exec = init_global_callback,
        };
        self
    }
}

impl<T: OperatorInitLocalCallbacks> OperatorBuilder<T> {
    /// Create the state of each thread through [`OperatorInitLocalCallbacks`].
    ///
    /// Without this the local state is `None`.
    pub fn with_init_local(mut self) -> Self {
        self.init_local = callback_trampoline! {
            T = OperatorInitLocalCallbacks,
            args = (info: ffi::duckdb_v2_operator_init_local_info_handle),
            exec = init_local_callback,
        };
        self
    }
}

impl<T: OperatorFinalizeCallbacks> OperatorBuilder<T> {
    /// Write held-back output once a thread's input ends, through [`OperatorFinalizeCallbacks`].
    pub fn with_finalize(mut self) -> Self {
        self.finalize = callback_trampoline! {
            T = OperatorFinalizeCallbacks,
            args = (info: ffi::duckdb_v2_operator_finalize_info_handle),
            exec = finalize_callback,
        };
        self
    }
}

/// Transforms the input chunks of an operator into output chunks.
///
/// The bind data is set by the function that runs the operator. The states
/// are `None` unless [`OperatorInitGlobalCallbacks`] and
/// [`OperatorInitLocalCallbacks`] are enabled; use `()` when they are not.
pub trait OperatorCallbacks: Send + Sync + 'static {
    /// Data set by the bind callback of the function running the operator.
    type BindData: Any + Send + Sync;
    /// State shared by all threads running the operator.
    type GlobalState: Any + Send + Sync;
    /// Mutable state local to one thread.
    type LocalState: Any + Send;

    /// **Execute:** write the rows produced for `chunk` to `output`, which may stay empty.
    ///
    /// `chunk` is read-only apart from flattening its vectors, and stays the same
    /// while this returns [`OperatorResult::HaveMoreOutput`]. `output` holds at
    /// most [`capacity`](DataChunk::capacity) rows; its first vector's size is the row count.
    fn execute(
        &self,
        context: &Context,
        input: OperatorExecuteInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        chunk: &mut DataChunk<'_>,
        output: &mut DataChunk<'_>,
    ) -> Result<OperatorResult>;
}

/// Creates the state all threads of an operator share.
///
/// Runs once per operator in a query plan, before any input reaches it. Enable
/// it with [`OperatorBuilder::with_init_global`].
pub trait OperatorInitGlobalCallbacks: OperatorCallbacks {
    /// **Initialize global:** create the shared state.
    fn init_global(&self, context: &Context, input: OperatorInitGlobalInput<'_, Self>) -> Result<Self::GlobalState>;

    /// **Max threads:** limit the threads running the operator, right after [`init_global`](Self::init_global).
    /// `None`, the default, runs it on as many threads as feed it; the engine may use fewer.
    #[allow(unused_variables)]
    fn max_threads(
        &self,
        context: &Context,
        input: OperatorInitGlobalInput<'_, Self>,
        global_state: &Self::GlobalState,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(None)
    }
}

/// Creates the state of one thread running an operator.
///
/// Runs once on every thread, before any input reaches it on that thread.
/// Enable it with [`OperatorBuilder::with_init_local`].
pub trait OperatorInitLocalCallbacks: OperatorCallbacks {
    /// **Initialize local:** create the state of the calling thread.
    fn init_local(&self, context: &Context, input: OperatorInitLocalInput<'_, Self>) -> Result<Self::LocalState>;
}

/// Writes the output an operator held back, e.g. the rows of a buffering operator.
///
/// Runs on every thread once its input is exhausted, even if it received none, but on
/// no thread once [`execute`](OperatorCallbacks::execute) returned [`OperatorResult::Finished`].
/// Not every way of running an operator supports it. Enable it with
/// [`OperatorBuilder::with_finalize`].
pub trait OperatorFinalizeCallbacks: OperatorCallbacks {
    /// **Finalize:** write held-back rows to `output`, returning `true` to run again for more.
    fn finalize(
        &self,
        context: &Context,
        input: OperatorFinalizeInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<bool>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
pub(crate) mod tests;
