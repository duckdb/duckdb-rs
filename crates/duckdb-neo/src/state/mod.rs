//! Connection state: data that extensions attach to a connection under a key, e.g. per-session settings.
//!
//! A state lives until it is removed or its connection is destroyed. Reach it through
//! [`HasState::state`], implemented for [`Connection`] and [`Context`], so callbacks see the state of
//! the connection they run on. Keys are case-sensitive and shared by everything on the connection,
//! DuckDB's own extensions included: prefix them with the extension name, e.g. `my_extension.session`.
//!
//! A state may hook into the queries, transactions and profiles of its connection, see [`StateInitBuilder`].

use std::{
    any::type_name,
    ffi::{c_char, c_void},
    fmt::Display,
    marker::PhantomData,
    ptr,
};

use duckdb_loadable_macros::AsRaw;

use crate::{
    Error, Result,
    builder_helpers::{Stored, callback_trampoline, into_stored_opaque, register_callback},
    connection::{Connection, Context},
    error::check_api_call,
    ffi,
    ffi_str::DuckDBStr,
    raw::RawExt,
};

fn entry_of<'a, T: 'static>(data: *mut c_void, source: impl Display) -> Result<&'a StateEntry<T>> {
    // SAFETY: states of this API store a `Stored`, which lives until the state is removed; keys of other
    // states must not collide, see the module notes.
    let stored = unsafe { data.cast::<Stored>().as_ref() }
        .ok_or_else(|| Error::invalid_input(format!("{source} holds no data")))?;
    stored
        .downcast_ref()
        .ok_or_else(|| Error::invalid_input(format!("{source} does not hold a `{}`", type_name::<T>())))
}

fn data_of<'a, T: 'static>(data: *mut c_void, key: &str) -> Result<&'a T> {
    entry_of(data, format_args!("connection state '{key}'")).map(|entry| &entry.data)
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

impl std::fmt::Debug for State<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("State").finish_non_exhaustive()
    }
}

impl<'conn> State<'conn> {
    /// Look up the data of the state under `key`; `None` if there is none.
    /// Fails if the state holds data of another type than `T`.
    pub fn get<T: Send + Sync + 'static>(&self, key: &str) -> Result<Option<&'conn T>> {
        self.handle
            .get_state_raw(key)?
            .map(|data| data_of(data, key))
            .transpose()
    }

    /// Return the data of the state under `key`, creating it with `init` if there is none; like `get`, fails on
    /// another type than `T`. Racing callers may each run `init`, but all get the state registered first.
    pub fn get_or_create<T: Send + Sync + 'static, F: FnOnce(&Context) -> Result<T>>(
        &self,
        key: &str,
        init: StateInitBuilder<T, F>,
    ) -> Result<&'conn T> {
        let mut init = Some(init);
        let trampoline: ffi::duckdb_v2_context_state_init_callback_fn = callback_trampoline! {
            F = StateInit,
            args = (context, user_data: *mut c_void, state: ffi::duckdb_v2_context_state_handle),
            exec = init_callback,
        };
        // SAFETY: `init_callback` takes the `Option<StateInitBuilder>` passed with it, which outlives the call.
        let data = unsafe {
            self.handle
                .get_or_create_state_raw(key, trampoline, (&raw mut init).cast())
        }?;
        data_of(data, key)
    }

    /// Remove the state under `key`, dropping its data; a key without state is not an error.
    ///
    /// # Safety
    /// No reference returned for the state may be used afterwards, on any thread.
    pub unsafe fn remove(&self, key: &str) -> Result<()> {
        unsafe { self.handle.remove_state(key) }
    }
}

type Hook<T> = Box<dyn Fn(&Context, &T) -> Result<()> + Send + Sync>;
type QueryEndHook<T> = Box<dyn Fn(&Context, &T, Option<&str>) -> Result<()> + Send + Sync>;
type ProfilingHook<T> = Box<dyn Fn(&T, &StateProfile<'_>) -> Result<()> + Send + Sync>;

struct Hooks<T> {
    query_begin: Option<Hook<T>>,
    query_end: Option<QueryEndHook<T>>,
    transaction_begin: Option<Hook<T>>,
    transaction_commit: Option<Hook<T>>,
    transaction_rollback: Option<Hook<T>>,
    profiling: Option<ProfilingHook<T>>,
}

impl<T> Default for Hooks<T> {
    fn default() -> Self {
        Hooks {
            query_begin: None,
            query_end: None,
            transaction_begin: None,
            transaction_commit: None,
            transaction_rollback: None,
            profiling: None,
        }
    }
}

/// The user data of a state of this API, which DuckDB hands to every hook.
struct StateEntry<T> {
    data: T,
    hooks: Hooks<T>,
}

/// Sets up a new state for [`State::get_or_create`]: `init` creates its data, and the hooks run on events of its
/// connection with that data. `init` may use the context, state functions included.
///
/// The hooks belong to the state, so only those of the builder that creates it take effect: once a key has a state,
/// later builders for it are dropped unused. Build the states of a key in one place to keep their hooks the same.
///
/// Hooks also run for the queries DuckDB runs on behalf of another. Errors and panics of the hooks for events that
/// cannot fail any longer, such as a commit, are dropped.
pub struct StateInitBuilder<T, F> {
    init: F,
    hooks: Hooks<T>,
}

impl<T, F> std::fmt::Debug for StateInitBuilder<T, F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StateInitBuilder").finish_non_exhaustive()
    }
}

impl<T: Send + Sync + 'static, F: FnOnce(&Context) -> Result<T>> StateInitBuilder<T, F> {
    pub fn new(init: F) -> Self {
        StateInitBuilder {
            init,
            hooks: Hooks::default(),
        }
    }

    /// Run `hook` when a query starts, before any of it runs.
    /// An error fails the query, which still ends: the query end hooks run.
    pub fn with_query_begin(mut self, hook: impl Fn(&Context, &T) -> Result<()> + Send + Sync + 'static) -> Self {
        self.hooks.query_begin = Some(Box::new(hook));
        self
    }

    /// Run `hook` when a query ends, with its error if it failed or was cancelled. An error of the hook is dropped.
    pub fn with_query_end(
        mut self,
        hook: impl Fn(&Context, &T, Option<&str>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.query_end = Some(Box::new(hook));
        self
    }

    /// Run `hook` when a transaction starts. An error fails the statement starting it and rolls the transaction back.
    pub fn with_transaction_begin(mut self, hook: impl Fn(&Context, &T) -> Result<()> + Send + Sync + 'static) -> Self {
        self.hooks.transaction_begin = Some(Box::new(hook));
        self
    }

    /// Run `hook` after a transaction committed. An error of the hook is dropped.
    pub fn with_transaction_commit(
        mut self,
        hook: impl Fn(&Context, &T) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.transaction_commit = Some(Box::new(hook));
        self
    }

    /// Run `hook` after a transaction was rolled back, also one whose commit failed. An error of the hook is dropped.
    pub fn with_transaction_rollback(
        mut self,
        hook: impl Fn(&Context, &T) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.transaction_rollback = Some(Box::new(hook));
        self
    }

    /// Run `hook` when the text profile of a query is written, as `EXPLAIN ANALYZE` does, to add to it.
    /// An error of the hook is dropped.
    pub fn with_profiling(
        mut self,
        hook: impl Fn(&T, &StateProfile<'_>) -> Result<()> + Send + Sync + 'static,
    ) -> Self {
        self.hooks.profiling = Some(Box::new(hook));
        self
    }
}

/// The profile of a query being written, valid only during the hook of [`StateInitBuilder::with_profiling`].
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

fn register<T: StateData, F: StateInit<Data = T>>(
    builder: StateInitBuilder<T, F>,
    context: &Context,
    state: ffi::duckdb_v2_context_state_handle,
) -> Result<()> {
    let data = builder.init.init(context)?;
    let hooks = &builder.hooks;
    if hooks.query_begin.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_query_begin_callback,
            handle = state,
            args = (context, user_data: *mut c_void),
            exec = query_begin_callback,
        }?;
    }
    if hooks.query_end.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_query_end_callback,
            handle = state,
            err = none,
            args = (context, user_data: *mut c_void, error: *const c_char, error_length: ffi::idx_t),
            exec = query_end_callback,
        }?;
    }
    if hooks.transaction_begin.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_transaction_begin_callback,
            handle = state,
            args = (context, user_data: *mut c_void),
            exec = transaction_begin_callback,
        }?;
    }
    if hooks.transaction_commit.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_transaction_commit_callback,
            handle = state,
            err = none,
            args = (context, user_data: *mut c_void),
            exec = transaction_commit_callback,
        }?;
    }
    if hooks.transaction_rollback.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_transaction_rollback_callback,
            handle = state,
            err = none,
            args = (context, user_data: *mut c_void),
            exec = transaction_rollback_callback,
        }?;
    }
    if hooks.profiling.is_some() {
        register_callback! {
            T = StateData,
            cb = ffi::duckdb_v2_context_state_set_profiling_callback,
            handle = state,
            context = none,
            args = (profile: ffi::duckdb_v2_context_state_profile_handle, user_data: *mut c_void),
            exec = profiling_callback,
        }?;
    }
    let entry = StateEntry {
        data,
        hooks: builder.hooks,
    };
    check_api_call!(
        ffi::duckdb_v2_context_state_set_user_data,
        state,
        &mut into_stored_opaque(entry)
    )
}

fn init_callback<F: StateInit>(
    context: &Context,
    user_data: *mut c_void,
    state: ffi::duckdb_v2_context_state_handle,
) -> Result<()> {
    // SAFETY: `get_or_create` passes its `Option<StateInitBuilder>`, borrowed for the duration of the call.
    let init = unsafe { user_data.cast::<Option<StateInitBuilder<F::Data, F>>>().as_mut() }
        .ok_or_else(|| Error::internal("connection state init without a builder"))?
        .take()
        .ok_or_else(|| Error::internal("connection state init called twice"))?;
    register(init, context, state)
}

/// The data type of a state, so that the hook trampolines need one generic.
trait StateData: Send + Sync + 'static {}

impl<T: Send + Sync + 'static> StateData for T {}

fn query_begin_callback<T: StateData>(context: &Context, user_data: *mut c_void) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    hooks.query_begin.as_ref().map_or(Ok(()), |hook| hook(context, data))
}

fn query_end_callback<T: StateData>(
    context: &Context,
    user_data: *mut c_void,
    error: *const c_char,
    error_length: ffi::idx_t,
) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    let error = match error.is_null() {
        true => None,
        false => DuckDBStr::from_raw((error, error_length)).to_string_lossy(),
    };
    hooks
        .query_end
        .as_ref()
        .map_or(Ok(()), |hook| hook(context, data, error.as_deref()))
}

fn transaction_begin_callback<T: StateData>(context: &Context, user_data: *mut c_void) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    hooks
        .transaction_begin
        .as_ref()
        .map_or(Ok(()), |hook| hook(context, data))
}

fn transaction_commit_callback<T: StateData>(context: &Context, user_data: *mut c_void) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    hooks
        .transaction_commit
        .as_ref()
        .map_or(Ok(()), |hook| hook(context, data))
}

fn transaction_rollback_callback<T: StateData>(context: &Context, user_data: *mut c_void) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    hooks
        .transaction_rollback
        .as_ref()
        .map_or(Ok(()), |hook| hook(context, data))
}

fn profiling_callback<T: StateData>(
    profile: ffi::duckdb_v2_context_state_profile_handle,
    user_data: *mut c_void,
) -> Result<()> {
    let StateEntry { data, hooks } = entry_of::<T>(user_data, "connection state")?;
    let profile = StateProfile {
        handle: profile,
        _callback: PhantomData,
    };
    hooks.profiling.as_ref().map_or(Ok(()), |hook| hook(data, &profile))
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
