//! Connection state: data that extensions attach to a connection under a key, e.g. per-session settings.
//!
//! A state lives until it is removed or its connection is destroyed. Reach it through
//! [`HasState::state`], implemented for [`Connection`] and [`Context`], so callbacks see the state of
//! the connection they run on. Keys are case-sensitive and shared by everything on the connection,
//! DuckDB's own extensions included: prefix them with the extension name, e.g. `my_extension.session`.
//!
//! The type of a state's data is only checked for states this crate created. Reading a state that other code created
//! through the C API under the same key is undefined behavior.
//!
//! A state may hook into the queries, transactions and profiles of its connection, see [`StateBuilder`].

use core::{
    ffi::{c_char, c_void},
    fmt::Display,
    marker::PhantomData,
    ptr,
};

use duckdb_loadable_macros::AsRaw;

use crate::{
    Error, Result,
    builder_helpers::{Stored, callback_trampoline, downcast_stored, into_stored_opaque},
    connection::{Connection, Context},
    error::check_api_call,
    ffi,
    ffi_str::DuckDBStr,
    raw::RawExt,
};

impl Stored {
    fn data_of<'a, T: 'static>(data: *mut c_void, source: impl Display) -> Result<&'a T> {
        // SAFETY: states of this API store a `Stored`, which lives until the state is removed; keys of other
        // states must not collide, see the module notes.
        unsafe { downcast_stored(data, source) }
    }
}

mod sealed {
    pub trait Sealed {}
}

/// Gives access to the states of a connection; implemented for [`Connection`] and [`Context`].
///
/// The `_raw` methods work on the user data pointer of any state, also one registered through the C API.
/// For the states of this crate, use the typed methods of [`State`] instead.
pub trait HasState: sealed::Sealed {
    /// Look up the user data of the state under `key`: `None` if there is none, a NULL pointer if it set none.
    fn get_state_raw(&self, key: &str) -> Result<Option<*mut c_void>>;

    /// Return the user data of the state under `key`, creating the state with `init` if there is none.
    ///
    /// # Safety
    /// `init` must be sound to call with `init_user_data`, and the context and state handles DuckDB passes.
    unsafe fn get_or_create_state_raw(
        &self,
        key: &str,
        init: ffi::duckdb_v2_context_state_init_callback_fn,
        init_user_data: *mut c_void,
    ) -> Result<*mut c_void>;

    /// Remove the state under `key`, destroying its user data; a key without state is not an error.
    ///
    /// # Safety
    /// No pointer or reference to the state's data may be used afterwards, on any thread.
    unsafe fn remove_state(&self, key: &str) -> Result<()>;

    /// Borrow the states of the connection.
    fn state(&self) -> State<'_>
    where
        Self: Sized,
    {
        State { handle: self }
    }
}

impl sealed::Sealed for Connection {}
impl sealed::Sealed for Context {}

macro_rules! impl_has_state {
    ($type:ty, $get:path, $get_or_create:path, $remove:path) => {
        impl HasState for $type {
            fn get_state_raw(&self, key: &str) -> Result<Option<*mut c_void>> {
                // DuckDB leaves `data` untouched when there is no state.
                let mut data = ptr::null_mut();
                let found = check_api_call!(
                    $get,
                    self.raw(),
                    key.as_ptr().cast(),
                    key.len() as ffi::idx_t,
                    RET,
                    &raw mut data
                )?;
                Ok(found.then_some(data))
            }

            unsafe fn get_or_create_state_raw(
                &self,
                key: &str,
                init: ffi::duckdb_v2_context_state_init_callback_fn,
                init_user_data: *mut c_void,
            ) -> Result<*mut c_void> {
                check_api_call!(
                    $get_or_create,
                    self.raw(),
                    key.as_ptr().cast(),
                    key.len() as ffi::idx_t,
                    init,
                    init_user_data,
                    RET
                )
            }

            unsafe fn remove_state(&self, key: &str) -> Result<()> {
                check_api_call!($remove, self.raw(), key.as_ptr().cast(), key.len() as ffi::idx_t)
            }
        }
    };
}

impl_has_state!(
    Connection,
    ffi::duckdb_v2_connection_get_state,
    ffi::duckdb_v2_connection_get_or_create_state,
    ffi::duckdb_v2_connection_remove_state
);

impl_has_state!(
    Context,
    ffi::duckdb_v2_context_get_state,
    ffi::duckdb_v2_context_get_or_create_state,
    ffi::duckdb_v2_context_remove_state
);

/// The states of a connection, borrowed from the connection or the context of a callback.
///
/// The data of a state is shared by every thread working for the connection, so it must be `Send + Sync`;
/// change it through interior mutability.
#[derive(Clone, Copy)]
pub struct State<'conn> {
    handle: &'conn dyn HasState,
}

impl core::fmt::Debug for State<'_> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("State").finish_non_exhaustive()
    }
}

impl<'conn> State<'conn> {
    /// Look up the data of the state under `key`; `None` if there is none.
    /// Fails if the state holds data of another type than `T`.
    pub fn get<T: Send + Sync + 'static>(&self, key: &str) -> Result<Option<&'conn T>> {
        self.handle
            .get_state_raw(key)?
            .map(|data| Stored::data_of(data, format_args!("connection state '{key}'")))
            .transpose()
    }

    /// Return the data of the state under `key`, creating it with `init` if there is none; like `get`, fails on
    /// another type than `T`. Racing callers may each run `init`, but all get the state registered first.
    pub fn get_or_create<T: Send + Sync + 'static, F: FnOnce(&Context) -> Result<T>>(
        &self,
        key: &str,
        init: StateBuilder<T, F>,
    ) -> Result<&'conn T> {
        let mut init = Some(init);
        let trampoline: ffi::duckdb_v2_context_state_init_callback_fn = callback_trampoline! {
            F = StateInit,
            args = (context, user_data: *mut c_void, state: ffi::duckdb_v2_context_state_handle),
            exec = init_callback,
        };
        // SAFETY: `init_callback` takes the `Option<StateBuilder>` passed with it, which outlives the call.
        let data = unsafe {
            self.handle
                .get_or_create_state_raw(key, trampoline, (&raw mut init).cast())
        }?;
        Stored::data_of(data, format_args!("connection state '{key}'"))
    }

    /// Remove the state under `key`, dropping its data; a key without state is not an error.
    ///
    /// # Safety
    /// No reference returned for the state may be used afterwards, on any thread.
    pub unsafe fn remove(&self, key: &str) -> Result<()> {
        unsafe { self.handle.remove_state(key) }
    }
}

/// Creates the data of a state for [`StateBuilder::new`]; [`StateBuilder::from_fn`] takes a closure instead.
pub trait StateInitCallbacks: Sized + Send + Sync + 'static {
    /// Create the data of a new state. May use the context, state functions included.
    fn init(context: &Context) -> Result<Self>;
}

/// Runs when a query starts, enabled with [`StateBuilder::with_query_begin`].
pub trait StateQueryBeginCallbacks: Send + Sync + 'static {
    /// Called before any of the query runs. An error fails the query, which still ends: the query end hooks run.
    fn query_begin(&self, context: &Context) -> Result<()>;
}

/// Runs when a query ends, enabled with [`StateBuilder::with_query_end`].
pub trait StateQueryEndCallbacks: Send + Sync + 'static {
    /// Called with the error of the query if it failed or was cancelled. An error of the hook is dropped.
    fn query_end(&self, context: &Context, error: Option<&str>) -> Result<()>;
}

/// Runs when a transaction starts, enabled with [`StateBuilder::with_transaction_begin`].
pub trait StateTransactionBeginCallbacks: Send + Sync + 'static {
    /// An error fails the statement starting the transaction and rolls the transaction back.
    fn transaction_begin(&self, context: &Context) -> Result<()>;
}

/// Runs after a transaction committed, enabled with [`StateBuilder::with_transaction_commit`].
pub trait StateTransactionCommitCallbacks: Send + Sync + 'static {
    /// An error of the hook is dropped.
    fn transaction_commit(&self, context: &Context) -> Result<()>;
}

/// Runs after a transaction was rolled back, enabled with [`StateBuilder::with_transaction_rollback`].
pub trait StateTransactionRollbackCallbacks: Send + Sync + 'static {
    /// Called also for a transaction whose commit failed. An error of the hook is dropped.
    fn transaction_rollback(&self, context: &Context) -> Result<()>;
}

/// Adds to the profile of a query, enabled with [`StateBuilder::with_profiling`].
pub trait StateProfilingCallbacks: Send + Sync + 'static {
    /// Called when the text profile of a query is written, as `EXPLAIN ANALYZE` does.
    /// An error of the hook is dropped.
    fn profile(&self, profile: &StateProfile<'_>) -> Result<()>;
}

#[derive(Default)]
struct Hooks {
    query_begin: ffi::duckdb_v2_context_state_query_begin_callback_fn,
    query_end: ffi::duckdb_v2_context_state_query_end_callback_fn,
    transaction_begin: ffi::duckdb_v2_context_state_transaction_begin_callback_fn,
    transaction_commit: ffi::duckdb_v2_context_state_transaction_end_callback_fn,
    transaction_rollback: ffi::duckdb_v2_context_state_transaction_end_callback_fn,
    profiling: ffi::duckdb_v2_context_state_profiling_callback_fn,
}

/// Sets up a new state for [`State::get_or_create`]: [`StateInitCallbacks::init`] or the closure of
/// [`StateBuilder::from_fn`] creates its data, and the hooks its `with_*` methods enable run on events of its
/// connection.
///
/// The hooks belong to the state, so only those the builder that creates it enables take effect: once a key has a
/// state, later builders for it are dropped unused. Build the states of a key in one place to keep their hooks the
/// same.
///
/// Hooks also run for the queries DuckDB runs on behalf of another. Errors and panics of the hooks for events that
/// cannot fail any longer, such as a commit, are dropped.
pub struct StateBuilder<T, F = fn(&Context) -> Result<T>> {
    init: F,
    hooks: Hooks,
    data: PhantomData<fn() -> T>,
}

impl<T, F> core::fmt::Debug for StateBuilder<T, F> {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("StateBuilder").finish_non_exhaustive()
    }
}

impl<T: StateInitCallbacks> StateBuilder<T> {
    /// Set up a state whose data [`StateInitCallbacks::init`] creates, without hooks.
    pub fn new() -> Self {
        StateBuilder::from_fn(T::init)
    }
}

impl<T: StateInitCallbacks> Default for StateBuilder<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Send + Sync + 'static, F: FnOnce(&Context) -> Result<T>> StateBuilder<T, F> {
    /// Set up a state whose data `init` creates, without hooks. `init` may use the context, state functions included.
    pub fn from_fn(init: F) -> Self {
        StateBuilder {
            init,
            hooks: Hooks::default(),
            data: PhantomData,
        }
    }

    /// Enable [`StateQueryBeginCallbacks::query_begin`].
    pub fn with_query_begin(mut self) -> Self
    where
        T: StateQueryBeginCallbacks,
    {
        self.hooks.query_begin = callback_trampoline! {
            T = StateQueryBeginCallbacks,
            args = (context, user_data: *mut c_void),
            exec = query_begin_callback,
        };
        self
    }

    /// Enable [`StateQueryEndCallbacks::query_end`].
    pub fn with_query_end(mut self) -> Self
    where
        T: StateQueryEndCallbacks,
    {
        self.hooks.query_end = callback_trampoline! {
            T = StateQueryEndCallbacks,
            err = none,
            args = (context, user_data: *mut c_void, error: *const c_char, error_length: ffi::idx_t),
            exec = query_end_callback,
        };
        self
    }

    /// Enable [`StateTransactionBeginCallbacks::transaction_begin`].
    pub fn with_transaction_begin(mut self) -> Self
    where
        T: StateTransactionBeginCallbacks,
    {
        self.hooks.transaction_begin = callback_trampoline! {
            T = StateTransactionBeginCallbacks,
            args = (context, user_data: *mut c_void),
            exec = transaction_begin_callback,
        };
        self
    }

    /// Enable [`StateTransactionCommitCallbacks::transaction_commit`].
    pub fn with_transaction_commit(mut self) -> Self
    where
        T: StateTransactionCommitCallbacks,
    {
        self.hooks.transaction_commit = callback_trampoline! {
            T = StateTransactionCommitCallbacks,
            err = none,
            args = (context, user_data: *mut c_void),
            exec = transaction_commit_callback,
        };
        self
    }

    /// Enable [`StateTransactionRollbackCallbacks::transaction_rollback`].
    pub fn with_transaction_rollback(mut self) -> Self
    where
        T: StateTransactionRollbackCallbacks,
    {
        self.hooks.transaction_rollback = callback_trampoline! {
            T = StateTransactionRollbackCallbacks,
            err = none,
            args = (context, user_data: *mut c_void),
            exec = transaction_rollback_callback,
        };
        self
    }

    /// Enable [`StateProfilingCallbacks::profile`].
    pub fn with_profiling(mut self) -> Self
    where
        T: StateProfilingCallbacks,
    {
        self.hooks.profiling = callback_trampoline! {
            T = StateProfilingCallbacks,
            context = none,
            args = (profile: ffi::duckdb_v2_context_state_profile_handle, user_data: *mut c_void),
            exec = profiling_callback,
        };
        self
    }
}

/// The profile of a query being written, valid only during [`StateProfilingCallbacks::profile`].
///
/// ```compile_fail
/// # use duckdb_neo::state::StateProfile;
/// fn keep(profile: StateProfile<'_>) -> StateProfile<'static> {
///     profile
/// }
/// ```
#[derive(Debug, AsRaw)]
pub struct StateProfile<'a> {
    handle: ffi::duckdb_v2_context_state_profile_handle,
    _callback: PhantomData<&'a ()>,
}

impl StateProfile<'_> {
    /// Add `text` to the profile, next to what the other states of the connection write.
    pub fn write(&self, text: &str) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_context_state_profile_write,
            self.raw(),
            text.as_ptr().cast(),
            text.len() as ffi::idx_t
        )
    }
}

/// The init of [`State::get_or_create`], naming its data type so that the trampoline needs one generic.
trait StateInit {
    type Data: Send + Sync + 'static;

    fn init(self, context: &Context) -> Result<Self::Data>;
}

impl<T: Send + Sync + 'static, F: FnOnce(&Context) -> Result<T>> StateInit for F {
    type Data = T;

    fn init(self, context: &Context) -> Result<T> {
        self(context)
    }
}

fn register<F: StateInit>(
    builder: StateBuilder<F::Data, F>,
    context: &Context,
    state: ffi::duckdb_v2_context_state_handle,
) -> Result<()> {
    let data = builder.init.init(context)?;
    let hooks = builder.hooks;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_query_begin_callback,
        state,
        hooks.query_begin
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_query_end_callback,
        state,
        hooks.query_end
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_transaction_begin_callback,
        state,
        hooks.transaction_begin
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_transaction_commit_callback,
        state,
        hooks.transaction_commit
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_transaction_rollback_callback,
        state,
        hooks.transaction_rollback
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_profiling_callback,
        state,
        hooks.profiling
    )?;
    check_api_call!(
        ffi::duckdb_v2_context_state_set_user_data,
        state,
        &mut into_stored_opaque(data)
    )
}

fn init_callback<F: StateInit>(
    context: &Context,
    user_data: *mut c_void,
    state: ffi::duckdb_v2_context_state_handle,
) -> Result<()> {
    // SAFETY: `get_or_create` passes its `Option<StateBuilder>`, borrowed for the duration of the call.
    let init = unsafe { user_data.cast::<Option<StateBuilder<F::Data, F>>>().as_mut() }
        .ok_or_else(|| Error::internal("connection state init without a builder"))?
        .take()
        .ok_or_else(|| Error::internal("connection state init called twice"))?;
    register(init, context, state)
}

fn query_begin_callback<T: StateQueryBeginCallbacks>(context: &Context, user_data: *mut c_void) -> Result<()> {
    Stored::data_of::<T>(user_data, "connection state")?.query_begin(context)
}

fn query_end_callback<T: StateQueryEndCallbacks>(
    context: &Context,
    user_data: *mut c_void,
    error: *const c_char,
    error_length: ffi::idx_t,
) -> Result<()> {
    let data = Stored::data_of::<T>(user_data, "connection state")?;
    let error = match error.is_null() {
        true => None,
        false => DuckDBStr::from_raw((error, error_length)).to_string_lossy(),
    };
    data.query_end(context, error.as_deref())
}

fn transaction_begin_callback<T: StateTransactionBeginCallbacks>(
    context: &Context,
    user_data: *mut c_void,
) -> Result<()> {
    Stored::data_of::<T>(user_data, "connection state")?.transaction_begin(context)
}

fn transaction_commit_callback<T: StateTransactionCommitCallbacks>(
    context: &Context,
    user_data: *mut c_void,
) -> Result<()> {
    Stored::data_of::<T>(user_data, "connection state")?.transaction_commit(context)
}

fn transaction_rollback_callback<T: StateTransactionRollbackCallbacks>(
    context: &Context,
    user_data: *mut c_void,
) -> Result<()> {
    Stored::data_of::<T>(user_data, "connection state")?.transaction_rollback(context)
}

fn profiling_callback<T: StateProfilingCallbacks>(
    profile: ffi::duckdb_v2_context_state_profile_handle,
    user_data: *mut c_void,
) -> Result<()> {
    let profile = StateProfile {
        handle: profile,
        _callback: PhantomData,
    };
    Stored::data_of::<T>(user_data, "connection state")?.profile(&profile)
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
