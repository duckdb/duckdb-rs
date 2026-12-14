//! User-defined aggregate functions and their execution state.
//!
//! Implement [`AggregateCallbacks`] to define binding, state initialization,
//! update, combine, and finalization, and [`AggregateDestroyCallbacks`] for
//! custom destruction. Register the implementation with
//! [`AggregateFunctionBuilder`]. During execution,
//! [`States`] provides borrowed access to DuckDB's per-group state pointers.
//!
//! Aggregates over one argument can implement [`UnaryAggregate`] instead, which
//! updates and finalizes one row at a time and is registered with
//! [`AggregateFunctionBuilder::unary`].

use std::{
    any::Any,
    collections::HashMap,
    ops::{Index, IndexMut},
    panic::AssertUnwindSafe,
    sync::OnceLock,
};

use crate::{
    builder_helpers::{ArgCount, callback_trampoline},
    ffi,
    handles::AggregateFunctionBuilderHandle,
    logical_type::{LogicalType, LogicalTypeID},
    stats::Stats,
};

use crate::bind_arguments::ArgumentCounts;

use crate::{
    Error, Result,
    bind_arguments::BindArguments,
    builder_helpers::{OpaqueHandle, get_callback_data, into_opaque_eq, register_callback},
    check_api_call,
    connection::{Context, FunctionRegistrar, HasFactory},
    data_chunk::{RowCount, VectorCollection},
    enums::AggregateFunctionProperty,
    raw::{FromRaw, RawExt},
    signature::SignatureBuilder,
    vector::{Access, Unknown, Vector, vector_type_id},
};

/// Callback-scoped control over an aggregate function's resolved result type.
#[derive(Debug)]
pub struct ReturnTypeHandle<'a> {
    pub(crate) handle: &'a ffi::duckdb_v2_aggregate_function_bind_info_handle,
}

impl<'a> ReturnTypeHandle<'a> {
    /// Override the result type for the current bound call site.
    ///
    /// For example, a function declared to return `ANY` can derive a concrete
    /// type from its bound arguments. DuckDB copies the returned logical
    /// type, and the override is valid only during binding.
    pub fn override_return(&self, return_type: LogicalType) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_bind_set_return_type,
            *self.handle,
            return_type.raw()
        )
    }
}

/// [`States`] is a view over the aggregate states DuckDB passes to a callback.
///
/// The same state is shared by every row of a group, so the underlying pointers may repeat.
/// Mutable access is therefore only offered one element at a time through [`IndexMut`].
#[derive(Debug)]
pub struct States<'a, T> {
    states: &'a [*mut T],
}

impl<'a, T> States<'a, T> {
    /// # Safety
    /// Pointers must be live, aligned, initialized `T`s with no external references throughout `'a`.
    pub(crate) unsafe fn new(states: &'a [*mut T]) -> Self {
        States { states }
    }

    /// The number of states in the view. This matches the number of rows or groups DuckDB supplied.
    pub fn len(&self) -> usize {
        self.states.len()
    }

    /// Whether the view is empty.
    pub fn is_empty(&self) -> bool {
        self.states.is_empty()
    }

    /// The raw state pointers backing the view.
    pub fn as_ptrs(&self) -> &'a [*mut T] {
        self.states
    }

    /// Iterates over shared references to the aggregate states.
    pub fn iter(&self) -> StatesIter<'_, T> {
        StatesIter {
            states: self.states.iter(),
        }
    }
}

impl<'a, T> Index<usize> for States<'a, T> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        // SAFETY: States::new guarantees live, aligned, initialized pointers.
        unsafe { &*self.states[index] }
    }
}

impl<'a, T> IndexMut<usize> for States<'a, T> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        // SAFETY: the exclusive view borrow prevents access through repeated pointers.
        unsafe { &mut *self.states[index] }
    }
}

/// Iterates over aggregate state references.
#[derive(Debug)]
pub struct StatesIter<'a, T> {
    states: std::slice::Iter<'a, *mut T>,
}

impl<'a, T> Iterator for StatesIter<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        // SAFETY: States::new requires each pointer to remain live during iteration.
        self.states.next().map(|&state| unsafe { &*state })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.states.size_hint()
    }
}

impl<T> DoubleEndedIterator for StatesIter<'_, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        // SAFETY: States::new requires each pointer to remain live during iteration.
        self.states.next_back().map(|&state| unsafe { &*state })
    }
}

impl<T> ExactSizeIterator for StatesIter<'_, T> {}

impl<'s, T> IntoIterator for &'s States<'_, T> {
    type Item = &'s T;
    type IntoIter = StatesIter<'s, T>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// The bind data of one call site, with facts its callbacks would otherwise ask DuckDB on every call.
///
/// The argument and result types of a call site never change, so the first update and finalize
/// fetch their ids.
struct Bound<B> {
    data: B,
    arg_count: usize,
    arg_type_ids: OnceLock<Box<[LogicalTypeID]>>,
    result_type_id: OnceLock<LogicalTypeID>,
}

// DuckDB compares the bind data of two aggregates whose functions and arguments already match, to
// find duplicates. The rest of `Bound` follows from those, or is a cache that may be filled in one only.
impl<B: PartialEq> PartialEq for Bound<B> {
    fn eq(&self, other: &Self) -> bool {
        self.data == other.data
    }
}

impl<B> Bound<B> {
    fn arg_type_ids(&self, info: ffi::duckdb_v2_aggregate_function_update_info_handle) -> Result<&[LogicalTypeID]> {
        if let Some(type_ids) = self.arg_type_ids.get() {
            return Ok(type_ids);
        }
        let type_ids = (0..self.arg_count)
            .map(|index| vector_type_id(update_arg(info.cast(), index)?))
            .collect::<Result<Box<[_]>>>()?;
        Ok(self.arg_type_ids.get_or_init(|| type_ids))
    }

    fn result_type_id(&self, result: ffi::duckdb_v2_vector_handle) -> Result<LogicalTypeID> {
        if let Some(type_id) = self.result_type_id.get() {
            return Ok(*type_id);
        }
        let type_id = vector_type_id(result)?;
        Ok(*self.result_type_id.get_or_init(|| type_id))
    }
}

unsafe fn state_slice<'a, T>(ptr: *const T, count: usize) -> &'a [T] {
    if count == 0 || ptr.is_null() {
        &[]
    } else {
        // SAFETY: callers provide a valid state array for the callback's duration.
        unsafe { std::slice::from_raw_parts(ptr, count) }
    }
}

fn bind_callback<T: AggregateCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_function_bind_info_handle,
    result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
) -> Result<()> {
    let arguments = BindArguments::new(&info);
    let arg_count = arguments.len()?;

    let user_data = get_callback_data!(&T, ffi::duckdb_v2_function_bind_get_user_data, info)?;

    let data = T::bind(user_data, context, arguments, ReturnTypeHandle { handle: &result })?;
    let bound = Bound {
        data,
        arg_count,
        arg_type_ids: OnceLock::new(),
        result_type_id: OnceLock::new(),
    };

    check_api_call!(
        ffi::duckdb_v2_function_bind_set_bind_data,
        info,
        &mut into_opaque_eq(bound)
    )
}

fn size_callback<T: AggregateCallbacks>(info: ffi::duckdb_v2_aggregate_function_size_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_size_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_size_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let size = T::size(user_data, bind_data)?;

    // `init` writes a full `StateItem` into every state, so a smaller state would overflow.
    let min_size = size_of::<T::StateItem>();
    if size < min_size {
        return Err(Error::api_error(format!(
            "aggregate state size {size} is smaller than size_of::<StateItem>() ({min_size})"
        )));
    }

    // States are 8-byte aligned, so `init` and `States` would access a more
    // strictly aligned `StateItem` through a misaligned pointer.
    let align = align_of::<T::StateItem>();
    if align > 8 {
        return Err(Error::api_error(format!(
            "align_of::<StateItem>() ({align}) exceeds the 8-byte alignment of aggregate states"
        )));
    }

    // Window operators place states `size` bytes apart, so it must keep them aligned.
    let size = size.next_multiple_of(8);

    check_api_call!(ffi::duckdb_v2_aggregate_function_size_set_state_size, info, size as u64)
}

unsafe extern "C" fn init_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_init_info_handle,
    _err: *mut ffi::duckdb_v2_error_info_handle,
) {
    // DuckDB runs `destroy_callback` on every state even when init fails, and
    // that drops each state in place. Returning early would leave states
    // uninitialized, so any failure here (error or panic) aborts instead.
    let result = std::panic::catch_unwind(AssertUnwindSafe(|| -> Result<()> {
        let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_init_get_user_data, info)?;
        let bind_data = get_callback_data!(
            Option<&Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_init_get_bind_data,
            info
        )?
        .map(|bound| &bound.data);

        let state_count = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_state_count, info, RET)?;

        let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_states, info, RET)?;

        // SAFETY: DuckDB supplies state_count allocated state pointers for this callback.
        let states: &[*mut T::StateItem] =
            unsafe { state_slice(states_ptr as *const *mut T::StateItem, state_count as usize) };

        for &state_ptr in states {
            // SAFETY: size_callback checks size/alignment, and each fresh state is initialized once.
            unsafe {
                state_ptr.write(T::init(user_data, bind_data));
            }
        }

        Ok(())
    }));

    match result {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            eprintln!("aggregate state initialization failed: {}", e.message);
            std::process::abort();
        }
        Err(_) => {
            eprintln!("aggregate state initialization panicked");
            std::process::abort();
        }
    }
}

fn update_callback<T: AggregateCallbacks>(info: ffi::duckdb_v2_aggregate_function_update_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_update_get_user_data, info)?;

    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_update_get_bind_data,
        info
    )?;

    let row_count = check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_row_count, info, RET)? as usize;

    let update_arg_count = || {
        ArgCount::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_update_get_arg_count,
                info,
                pf,
                pv,
                nf,
                nv
            )
        })
        .map(|counts| counts.total())
    };
    let arg_count = match bound {
        Some(bound) => {
            debug_assert_eq!(update_arg_count().ok(), Some(bound.arg_count));
            bound.arg_count
        }
        None => update_arg_count()?,
    };
    let type_ids = bound.map(|bound| bound.arg_type_ids(info)).transpose()?;
    let bind_data = bound.map(|bound| &bound.data);

    // SAFETY: DuckDB keeps the update info and its arguments alive until this callback returns,
    // and the call site's bind data keeps its argument types.
    let mut vector_collection = unsafe {
        VectorCollection::arguments(
            info.cast(),
            arg_count,
            update_arg,
            type_ids,
            Access::Exclusive,
            RowCount::Fixed(row_count),
        )
    };

    let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_states, info, RET)?;

    // SAFETY: DuckDB supplies row_count state pointers valid for this callback.
    let states_slice: &[*mut T::StateItem] = unsafe { state_slice(states_ptr as *const *mut T::StateItem, row_count) };

    // SAFETY: init_callback initialized these states, which DuckDB exclusively lends here.
    let states: States<'_, T::StateItem> = unsafe { States::new(states_slice) };

    T::update(user_data, bind_data, &mut vector_collection, states)
}

fn update_arg(info: *mut std::ffi::c_void, index: usize) -> Result<ffi::duckdb_v2_vector_handle> {
    check_api_call!(
        ffi::duckdb_v2_aggregate_function_update_get_arg,
        info.cast(),
        index as u64,
        RET
    )
}

fn combine_callback<T: AggregateCallbacks>(info: ffi::duckdb_v2_aggregate_function_combine_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_combine_get_user_data, info)?;

    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_combine_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_state_count, info, RET)?;

    let source_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_sources, info, RET)?;

    let target_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_combine_get_targets, info, RET)?;

    // SAFETY: DuckDB supplies count source state pointers valid for this callback.
    let source_slice: &[*mut T::StateItem] =
        unsafe { state_slice(source_ptr as *const *mut T::StateItem, count as usize) };

    // SAFETY: initialized source states are lent exclusively and are disjoint from targets.
    let source: States<'_, T::StateItem> = unsafe { States::new(source_slice) };

    // SAFETY: DuckDB supplies count target state pointers valid for this callback.
    let target_slice: &[*mut T::StateItem] =
        unsafe { state_slice(target_ptr as *const *mut T::StateItem, count as usize) };

    // SAFETY: initialized target states are lent exclusively and are disjoint from sources.
    let target: States<'_, T::StateItem> = unsafe { States::new(target_slice) };

    T::combine(user_data, bind_data, &source, target)
}

fn finalize_callback<T: AggregateCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_finalize_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_finalize_get_user_data, info)?;

    let bound = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_finalize_get_bind_data,
        info
    )?;
    let bind_data = bound.map(|bound| &bound.data);

    let count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_state_count, info, RET)?;

    let states_ptr: *mut *mut std::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_states, info, RET)?;

    // SAFETY: DuckDB lends count initialized, aligned states for shared access during finalization.
    let states: &[&T::StateItem] = unsafe { state_slice(states_ptr as *const &T::StateItem, count as usize) };

    let result_vector_handle = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result, info, RET)?;

    let type_id = bound
        .map(|bound| bound.result_type_id(result_vector_handle))
        .transpose()?;
    // SAFETY: the result type of a call site never changes.
    let mut result_vector =
        unsafe { Vector::from_known_handle(&result_vector_handle, Access::Writable, None, type_id) }?;

    let result_offset =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result_offset, info, RET)? as usize;

    // Window operators finalize into a result vector whose size they set
    // only afterwards, so grow it to cover the rows written here.
    let required_len = result_offset + states.len();
    if result_vector.len() < required_len {
        result_vector.set_size(required_len)?;
    }

    T::finalize(user_data, bind_data, states, result_vector, result_offset)
}

fn drop_states<T>(states: &States<'_, T>) {
    for state in states.as_ptrs() {
        // SAFETY: DuckDB supplies each initialized state once, to its final destruction callback.
        unsafe {
            state.drop_in_place();
        }
    }
}

fn drop_callback<T: AggregateCallbacks>(info: ffi::duckdb_v2_aggregate_function_destroy_info_handle) -> Result<()> {
    let states_count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_state_count, info, RET)?;

    let states_ptr: *mut *mut std::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_states, info, RET)?;

    // SAFETY: DuckDB supplies states_count state pointers valid for this callback.
    let states: &[*mut T::StateItem] =
        unsafe { state_slice(states_ptr as *const *mut T::StateItem, states_count as usize) };

    // SAFETY: the initialized states are exclusively lent to their final destruction callback.
    drop_states(&unsafe { States::new(states) });

    Ok(())
}

fn destroy_callback<T: AggregateDestroyCallbacks>(
    info: ffi::duckdb_v2_aggregate_function_destroy_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_destroy_get_user_data, info)?;

    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_destroy_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let states_count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_state_count, info, RET)?;

    let states_ptr: *mut *mut std::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_states, info, RET)?;

    // SAFETY: DuckDB supplies states_count state pointers valid for this callback.
    let states: &[*mut T::StateItem] =
        unsafe { state_slice(states_ptr as *const *mut T::StateItem, states_count as usize) };

    // SAFETY: the initialized states are exclusively lent to their final destruction callback.
    let states: States<'_, <T as AggregateCallbacks>::StateItem> = unsafe { States::new(states) };

    let user_destroy = T::destroy(user_data, bind_data, &states);

    if !matches!(user_destroy, Ok(true)) {
        drop_states(&states);
    }

    user_destroy.map(|_| ())
}

fn stats_callback<T: AggregateStatsCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_aggregate_function_stats_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_stats_get_user_data, info)?;
    let bind_data = get_callback_data!(
        Option<&Bound<T::BindData>>,
        ffi::duckdb_v2_aggregate_function_stats_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let mut stats = check_api_call!(ffi::duckdb_v2_aggregate_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let arg_counts = ArgumentCounts::from_func(|pf, pv, nf, nv| {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_stats_get_arg_count,
            info,
            pf,
            pv,
            nf,
            nv
        )
    })?;

    let arg_col_stats_fn = |index: usize| {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_stats_get_arg_stats,
            info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns; `T::stats`'s generic lifetime keeps them from escaping.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    };

    T::stats(user_data, context, bind_data, &mut stats, arg_counts, arg_col_stats_fn)
}

/// Builds and registers a user-defined aggregate function.
#[derive(Debug)]
pub struct AggregateFunctionBuilder<T: AggregateCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    user_data: OpaqueHandle<T>,
    update_callback: ffi::duckdb_v2_aggregate_function_update_callback_fn,
    finalize_callback: ffi::duckdb_v2_aggregate_function_finalize_callback_fn,
    stats_callback: ffi::duckdb_v2_aggregate_function_stats_callback_fn,
    destroy_callback: ffi::duckdb_v2_aggregate_function_destroy_callback_fn,
}

impl<T: AggregateCallbacks> AggregateFunctionBuilder<T> {
    /// Create a builder from a name, signature, and callback implementation.
    ///
    /// States that need no drop register no destroy callback, which lets DuckDB stream running window aggregates.
    pub fn new(name: impl Into<String>, signature: SignatureBuilder, implementation: T) -> Self {
        let destroy_callback: ffi::duckdb_v2_aggregate_function_destroy_callback_fn =
            if std::mem::needs_drop::<T::StateItem>() {
                callback_trampoline! {
                    T = AggregateCallbacks,
                    context = none,
                    args = (info: ffi::duckdb_v2_aggregate_function_destroy_info_handle),
                    exec = drop_callback,
                }
            } else {
                None
            };

        Self {
            name: name.into(),
            signature,
            properties: HashMap::new(),
            user_data: OpaqueHandle::new(implementation),
            update_callback: callback_trampoline! {
                T = AggregateCallbacks,
                context = none,
                args = (info: ffi::duckdb_v2_aggregate_function_update_info_handle),
                exec = update_callback,
            },
            finalize_callback: callback_trampoline! {
                T = AggregateCallbacks,
                context = none,
                args = (info: ffi::duckdb_v2_aggregate_function_finalize_info_handle),
                exec = finalize_callback,
            },
            stats_callback: None,
            destroy_callback,
        }
    }

    /// Set a DuckDB function property.
    pub fn set_property(mut self, item: impl Into<AggregateFunctionProperty>) -> Self {
        let (key, value) = item.into().into();
        self.properties.insert(key, value);
        self
    }

    fn build(&mut self, handle: &AggregateFunctionBuilderHandle, link: &dyn HasFactory) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_name,
            handle.raw(),
            &mut (&self.name).into()
        )?;

        let signature = check_api_call!(ffi::duckdb_v2_aggregate_function_get_signature, handle.raw(), RET)?;

        let docs = check_api_call!(ffi::duckdb_v2_aggregate_function_get_docs, handle.raw(), RET)?;

        std::mem::take(&mut self.signature).build(link, &signature, &docs)?;

        for (key, value) in &self.properties {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_property,
                handle.raw(),
                *key,
                *value
            )?;
        }

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_bind_callback,
            handle = handle.raw(),
            args = (
                info: ffi::duckdb_v2_function_bind_info_handle,
                result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
            ),
            exec = bind_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_init_callback,
            handle.raw(),
            Some(init_callback::<T>)
        )?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_size_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_size_info_handle),
            exec = size_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_update_callback,
            handle.raw(),
            self.update_callback
        )?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_combine_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_combine_info_handle),
            exec = combine_callback,
        }?;

        check_api_call!(
            ffi::duckdb_v2_aggregate_function_set_finalize_callback,
            handle.raw(),
            self.finalize_callback
        )?;

        if self.destroy_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_destroy_callback,
                handle.raw(),
                self.destroy_callback
            )?;
        }

        if self.stats_callback.is_some() {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_set_stats_callback,
                handle.raw(),
                self.stats_callback
            )?;
        }

        Ok(())
    }

    /// Register through a connection or extension, consuming the builder.
    pub fn register<C: FunctionRegistrar>(mut self, link: &C) -> Result<()> {
        let handle = link.create_aggregate_function_handle()?;

        self.build(&handle, link)?;

        link.register_aggregate_function(handle)
    }
}

impl<T: AggregateStatsCallbacks> AggregateFunctionBuilder<T> {
    /// Enable [`AggregateStatsCallbacks::stats`] during query optimization.
    pub fn with_stats(mut self) -> Self {
        self.stats_callback = callback_trampoline! {
            T = AggregateStatsCallbacks,
            args = (info: ffi::duckdb_v2_aggregate_function_stats_info_handle),
            exec = stats_callback,
        };
        self
    }
}

impl<T: AggregateDestroyCallbacks> AggregateFunctionBuilder<T> {
    /// Enable [`AggregateDestroyCallbacks::destroy`] when DuckDB releases states.
    /// A destroy callback stops DuckDB from streaming running window aggregates.
    pub fn with_destroy(mut self) -> Self {
        self.destroy_callback = callback_trampoline! {
            T = AggregateDestroyCallbacks,
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_destroy_info_handle),
            exec = destroy_callback,
        };
        self
    }
}

/// Callback lifecycle for a user-defined aggregate function.
///
/// DuckDB binds each call site, creates one state per group, updates states
/// from input batches, combines partial states, and finalizes them into result
/// vectors. States are dropped when DuckDB releases them; implement
/// [`AggregateDestroyCallbacks`] to customize that.
pub trait AggregateCallbacks: Send + Sync + 'static {
    /// Data shared from binding through execution.
    type BindData: Any + Send + Sync + PartialEq;
    /// Mutable state stored for each aggregate group.
    type StateItem: Any + Send + Sync;

    /// **Bind:** validate a call site and create data shared by later phases.
    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        result_type_handle: ReturnTypeHandle<'_>,
    ) -> Result<Self::BindData>;

    /// **Size:** return the allocation size of one aggregate state.
    ///
    /// May be larger than `size_of::<StateItem>()` but never smaller; a smaller
    /// size fails the query. It is rounded up to a multiple of 8.
    fn size(&self, _bind_data: Option<&Self::BindData>) -> Result<usize> {
        Ok(size_of::<Self::StateItem>())
    }

    /// **Initialize:** create one empty aggregate state.
    ///
    /// Infallible: validate in [`Self::bind`] instead. A panic here aborts the
    /// process, because DuckDB destroys every state afterwards and a state left
    /// uninitialized cannot be dropped safely.
    fn init(&self, bind_data: Option<&Self::BindData>) -> Self::StateItem;

    /// **Update:** input row `i` belongs to `states[i]`; rows in one group share a state.
    /// Repeated states allow mutable access only one at a time through [`States`]' [`IndexMut`].
    fn update(
        &self,
        bind_data: Option<&Self::BindData>,
        data: &mut VectorCollection,
        states: States<'_, Self::StateItem>,
    ) -> Result<()>;

    /// **Combine:** merge partial source states into target states.
    ///
    /// The source view is read-only; the target view offers mutable access one
    /// state at a time through [`States`]' [`IndexMut`]
    /// implementation.
    fn combine(
        &self,
        bind_data: Option<&Self::BindData>,
        source: &States<'_, Self::StateItem>,
        target: States<'_, Self::StateItem>,
    ) -> Result<()>;

    /// **Finalize:** write aggregate states to the result vector.
    ///
    /// State `i` belongs in row `result_offset + i`; the result vector always
    /// covers `result_offset + states.len()` rows.
    fn finalize(
        &self,
        bind_data: Option<&Self::BindData>,
        states: &[&Self::StateItem],
        result: Vector<'_, Unknown>,
        result_offset: usize,
    ) -> Result<()>;
}

/// Customizes how DuckDB releases an aggregate function's states.
///
/// Enable the callback with [`AggregateFunctionBuilder::with_destroy`]; it is ignored,
/// and never registered, without it. Without it, states are still dropped in place.
pub trait AggregateDestroyCallbacks: AggregateCallbacks {
    /// **Destroy:** return `Ok(true)` only after destroying every state to skip automatic cleanup.
    /// An `Err` is ignored but still cleans up; a panic skips cleanup and leaks the states.
    fn destroy(&self, bind_data: Option<&Self::BindData>, states: &States<'_, Self::StateItem>) -> Result<bool>;
}

/// Narrows the statistics of an aggregate function's result during query optimization.
///
/// Enable the callback with [`AggregateFunctionBuilder::with_stats`]; it is ignored,
/// and never registered, without it. DuckDB calls it for each bound call site.
///
/// The result statistics start out unknown and describe the result of every group,
/// including a group without input rows, such as an ungrouped aggregate over an
/// empty table. Narrowing them is a guarantee DuckDB uses to simplify the query:
/// a result that breaks it produces wrong query results.
pub trait AggregateStatsCallbacks: AggregateCallbacks {
    /// **Stats:** narrow `stats` using `column_stats(i)` for argument `i < arguments.total()`.
    /// Argument statistics are read-only.
    fn stats<'a>(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        stats: &mut Stats<'a>,
        arguments: ArgCount,
        column_stats: impl Fn(usize) -> Result<Stats<'a>>,
    ) -> Result<()>;
}

mod unary;
pub use unary::{AggregateTarget, InputRef, Unary, UnaryAggregate};

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
