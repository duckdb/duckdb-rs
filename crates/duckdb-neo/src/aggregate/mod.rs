//! User-defined aggregate functions and their execution state.
//!
//! Implement [`AggregateCallbacks`] to define binding, state initialization,
//! update, combine, and finalization, and [`AggregateDestroyCallbacks`] for
//! custom destruction. Register the implementation with
//! [`AggregateFunctionBuilder`]. During execution,
//! [`States`] provides borrowed access to DuckDB's per-group state pointers.

use std::{
    any::Any,
    cell::OnceCell,
    collections::HashMap,
    marker::PhantomData,
    ops::{Index, IndexMut},
    panic::AssertUnwindSafe,
};

use crate::{
    bound::Bound,
    builder_helpers::{ArgCount, callback_trampoline},
    ffi,
    handles::AggregateFunctionBuilderHandle,
    logical_type::LogicalType,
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
    vector::{Access, Unknown, Vector},
};

/// What [`AggregateCallbacks::bind`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateBindInput<'a> {
    arguments: BindArguments<'a>,
    result: ffi::duckdb_v2_aggregate_function_bind_info_handle,
}

impl<'a> AggregateBindInput<'a> {
    /// The arguments, cast to the parameter types.
    pub fn arguments(&self) -> &BindArguments<'a> {
        &self.arguments
    }

    /// Override the result type for the current bound call site.
    ///
    /// For example, a function declared to return `ANY` can derive a concrete
    /// type from its bound arguments. DuckDB copies the returned logical
    /// type, and the override is valid only during binding.
    pub fn override_return(&self, return_type: LogicalType) -> Result<()> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_bind_set_return_type,
            self.result,
            return_type.raw()
        )
    }
}

/// What [`AggregateCallbacks::size`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateSizeInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_size_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateSizeInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_size_get_bind_data,
            self.info
        ))
    }
}

/// What [`AggregateCallbacks::init`] works with, shared by every state of one callback.
#[derive(Debug)]
pub struct AggregateInitInput<'a, T: AggregateCallbacks + ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_init_info_handle,
    bind_data: OnceCell<Option<&'a T::BindData>>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateInitInput<'a, T> {
    /// The call site's bind data, fetched once for all states.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        if let Some(bind_data) = self.bind_data.get() {
            return Ok(*bind_data);
        }
        let bind_data = bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_init_get_bind_data,
            self.info
        ))?;
        Ok(*self.bind_data.get_or_init(|| bind_data))
    }
}

/// What [`AggregateCallbacks::update`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateUpdateInput<'a, T: AggregateCallbacks + ?Sized> {
    bound: Option<&'a Bound<T::BindData>>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateUpdateInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }
}

/// What [`AggregateCallbacks::combine`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateCombineInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_combine_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateCombineInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_combine_get_bind_data,
            self.info
        ))
    }
}

/// What [`AggregateCallbacks::finalize`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateFinalizeInput<'a, T: AggregateCallbacks + ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_finalize_info_handle,
    bound: Option<&'a Bound<T::BindData>>,
    state_count: usize,
    result_offset: OnceCell<usize>,
    output: Option<Vector<'a, Unknown>>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateFinalizeInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        Ok(self.bound.map(|bound| &bound.data))
    }

    /// The row of [`Self::output`] that state 0 belongs in; state `i` goes to row `result_offset + i`.
    pub fn result_offset(&self) -> Result<usize> {
        if let Some(offset) = self.result_offset.get() {
            return Ok(*offset);
        }
        let offset = check_api_call!(
            ffi::duckdb_v2_aggregate_function_finalize_get_result_offset,
            self.info,
            RET
        )? as usize;
        Ok(*self.result_offset.get_or_init(|| offset))
    }

    /// The result vector, covering at least `result_offset + states.len()` rows.
    pub fn output(&mut self) -> Result<&mut Vector<'a, Unknown>> {
        let output = match self.output.take() {
            Some(output) => output,
            None => self.fetch_output()?,
        };
        Ok(self.output.insert(output))
    }

    /// The result vector by value, for operations that consume it such as [`Vector::cast`].
    pub fn into_output(mut self) -> Result<Vector<'a, Unknown>> {
        match self.output.take() {
            Some(output) => Ok(output),
            None => self.fetch_output(),
        }
    }

    fn fetch_output(&self) -> Result<Vector<'a, Unknown>> {
        let handle = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result, self.info, RET)?;
        let type_id = self.bound.map(|bound| bound.result_type_id(handle)).transpose()?;
        // SAFETY: the result type of a call site never changes.
        let mut output = unsafe { Vector::from_known_handle(&handle, Access::Writable, None, type_id) }?;

        // Window operators finalize into a result vector whose size they set
        // only afterwards, so grow it to cover the rows written here.
        let required_len = self.result_offset()? + self.state_count;
        if output.len() < required_len {
            output.set_size(required_len)?;
        }
        Ok(output)
    }
}

/// What [`AggregateDestroyCallbacks::destroy`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateDestroyInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_destroy_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateDestroyInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_destroy_get_bind_data,
            self.info
        ))
    }
}

/// What [`AggregateStatsCallbacks::stats`] works with, valid for the callback.
#[derive(Debug)]
pub struct AggregateStatsInput<'a, T: ?Sized> {
    info: ffi::duckdb_v2_aggregate_function_stats_info_handle,
    lifetime: PhantomData<&'a ()>,
    callbacks: PhantomData<fn(&T)>,
}

impl<'a, T: AggregateCallbacks + ?Sized> AggregateStatsInput<'a, T> {
    /// The call site's bind data.
    pub fn bind_data(&self) -> Result<Option<&'a T::BindData>> {
        bound_data::<T>(get_callback_data!(
            Option<&'a Bound<T::BindData>>,
            ffi::duckdb_v2_aggregate_function_stats_get_bind_data,
            self.info
        ))
    }

    /// The sizes of the four parts of the argument list.
    pub fn argument_counts(&self) -> Result<ArgumentCounts> {
        ArgumentCounts::from_func(|pf, pv, nf, nv| {
            check_api_call!(
                ffi::duckdb_v2_aggregate_function_stats_get_arg_count,
                self.info,
                pf,
                pv,
                nf,
                nv
            )
        })
    }

    /// The read-only statistics of the argument at `index < argument_counts()?.total()`.
    pub fn argument_stats(&self, index: usize) -> Result<Stats<'a>> {
        check_api_call!(
            ffi::duckdb_v2_aggregate_function_stats_get_arg_stats,
            self.info,
            index as u64,
            RET
        )
        // SAFETY: valid until the callback returns, which `'a` cannot outlive.
        .map(|handle| unsafe { Stats::from_raw(handle) })
    }
}

fn bound_data<T: AggregateCallbacks + ?Sized>(
    bound: Result<Option<&Bound<T::BindData>>>,
) -> Result<Option<&T::BindData>> {
    bound.map(|bound| bound.map(|bound| &bound.data))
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

#[inline]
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

    let data = T::bind(user_data, context, AggregateBindInput { arguments, result })?;

    check_api_call!(
        ffi::duckdb_v2_function_bind_set_bind_data,
        info,
        &mut into_opaque_eq(Bound::new(data, arg_count))
    )
}

fn size_callback<T: AggregateCallbacks>(info: ffi::duckdb_v2_aggregate_function_size_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&T, ffi::duckdb_v2_aggregate_function_size_get_user_data, info)?;
    let input = AggregateSizeInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let size = T::size(user_data, input)?;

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
        let input = AggregateInitInput::<T> {
            info,
            bind_data: OnceCell::new(),
        };

        let state_count = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_state_count, info, RET)?;

        let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_init_get_states, info, RET)?;

        // SAFETY: DuckDB supplies state_count allocated state pointers for this callback.
        let states: &[*mut T::StateItem] =
            unsafe { state_slice(states_ptr as *const *mut T::StateItem, state_count as usize) };

        for &state_ptr in states {
            // SAFETY: size_callback checks size/alignment, and each fresh state is initialized once.
            unsafe {
                state_ptr.write(T::init(user_data, &input));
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

    let arg_count = Bound::arg_count(bound, || {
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
    })?;
    let type_ids = bound
        .map(|bound| bound.arg_type_ids(info.cast(), update_arg))
        .transpose()?;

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

    T::update(
        user_data,
        AggregateUpdateInput { bound },
        &mut vector_collection,
        states,
    )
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

    let input = AggregateCombineInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::combine(user_data, input, &source, target)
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

    let count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_state_count, info, RET)?;

    let states_ptr: *mut *mut std::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_states, info, RET)?;

    // SAFETY: DuckDB lends count initialized, aligned states for shared access during finalization.
    let states: &[&T::StateItem] = unsafe { state_slice(states_ptr as *const &T::StateItem, count as usize) };

    let input = AggregateFinalizeInput::<T> {
        info,
        bound,
        state_count: states.len(),
        result_offset: OnceCell::new(),
        output: None,
    };
    T::finalize(user_data, input, states)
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

    let states_count: u64 = check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_state_count, info, RET)?;

    let states_ptr: *mut *mut std::ffi::c_void =
        check_api_call!(ffi::duckdb_v2_aggregate_function_destroy_get_states, info, RET)?;

    // SAFETY: DuckDB supplies states_count state pointers valid for this callback.
    let states: &[*mut T::StateItem] =
        unsafe { state_slice(states_ptr as *const *mut T::StateItem, states_count as usize) };

    // SAFETY: the initialized states are exclusively lent to their final destruction callback.
    let states: States<'_, <T as AggregateCallbacks>::StateItem> = unsafe { States::new(states) };

    let input = AggregateDestroyInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    let user_destroy = T::destroy(user_data, input, &states);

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

    let mut stats = check_api_call!(ffi::duckdb_v2_aggregate_function_stats_get_result_stats, info, RET)
        // SAFETY: DuckDB keeps the result statistics alive until this callback returns.
        .map(|handle| unsafe { Stats::from_raw(handle) })?;

    let input = AggregateStatsInput {
        info,
        lifetime: PhantomData,
        callbacks: PhantomData,
    };
    T::stats(user_data, context, input, &mut stats)
}

/// Builds and registers a user-defined aggregate function.
#[derive(Debug)]
pub struct AggregateFunctionBuilder<T: AggregateCallbacks> {
    name: String,
    signature: SignatureBuilder,
    properties: HashMap<ffi::DUCKDB_V2_FUNCTION_PROPERTY_KEY, ffi::DUCKDB_V2_FUNCTION_PROPERTY_VALUE>,
    user_data: OpaqueHandle<T>,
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

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_update_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_update_info_handle),
            exec = update_callback,
        }?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_combine_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_combine_info_handle),
            exec = combine_callback,
        }?;

        register_callback! {
            T = AggregateCallbacks,
            cb = ffi::duckdb_v2_aggregate_function_set_finalize_callback,
            handle = handle.raw(),
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_finalize_info_handle),
            exec = finalize_callback,
        }?;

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
    fn bind(&self, context: &Context, input: AggregateBindInput<'_>) -> Result<Self::BindData>;

    /// **Size:** return the allocation size of one aggregate state.
    ///
    /// May be larger than `size_of::<StateItem>()` but never smaller; a smaller
    /// size fails the query. It is rounded up to a multiple of 8.
    fn size(&self, _input: AggregateSizeInput<'_, Self>) -> Result<usize> {
        Ok(size_of::<Self::StateItem>())
    }

    /// **Initialize:** create one empty aggregate state.
    ///
    /// Infallible: validate in [`Self::bind`] instead. A panic here aborts the
    /// process, because DuckDB destroys every state afterwards and a state left
    /// uninitialized cannot be dropped safely.
    fn init(&self, input: &AggregateInitInput<'_, Self>) -> Self::StateItem;

    /// **Update:** input row `i` belongs to `states[i]`; rows in one group share a state.
    /// Repeated states allow mutable access only one at a time through [`States`]' [`IndexMut`].
    fn update(
        &self,
        input: AggregateUpdateInput<'_, Self>,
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
        input: AggregateCombineInput<'_, Self>,
        source: &States<'_, Self::StateItem>,
        target: States<'_, Self::StateItem>,
    ) -> Result<()>;

    /// **Finalize:** write aggregate states to [`AggregateFinalizeInput::output`].
    ///
    /// State `i` belongs in row [`AggregateFinalizeInput::result_offset`] `+ i`.
    fn finalize(&self, input: AggregateFinalizeInput<'_, Self>, states: &[&Self::StateItem]) -> Result<()>;
}

/// Customizes how DuckDB releases an aggregate function's states.
///
/// Enable the callback with [`AggregateFunctionBuilder::with_destroy`]; it is ignored,
/// and never registered, without it. Without it, states are still dropped in place.
pub trait AggregateDestroyCallbacks: AggregateCallbacks {
    /// **Destroy:** return `Ok(true)` only after destroying every state to skip automatic cleanup.
    /// An `Err` is ignored but still cleans up; a panic skips cleanup and leaks the states.
    fn destroy(&self, input: AggregateDestroyInput<'_, Self>, states: &States<'_, Self::StateItem>) -> Result<bool>;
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
    /// **Stats:** narrow the result `stats` using [`AggregateStatsInput::argument_stats`].
    fn stats(&self, context: &Context, input: AggregateStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
