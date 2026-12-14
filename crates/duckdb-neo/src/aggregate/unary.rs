//! Aggregates over one argument, updated and finalized one row at a time.
//!
//! The wrapper owns the loops over DuckDB's vectors, so [`UnaryAggregate`] callbacks see rows and
//! states instead of vectors. Because every row index and state pointer comes from DuckDB, the
//! loops skip the checks a vector callback must make: rows and states are not bounds-checked, runs
//! of 64 valid or NULL rows skip per-row validity checks, an update whose rows all share one state
//! keeps it in registers, and the result vector is not zero-filled before every row is written.

use std::{any::Any, ptr::NonNull};

use super::{
    AggregateBindInput, AggregateCallbacks, AggregateCombineInput, AggregateFinalizeInput, AggregateFunctionBuilder,
    AggregateInitInput, AggregateUpdateInput, States, states::state_slice, update::update_arg,
};
use crate::{
    DuckDBType, Result,
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    data_chunk::VectorCollection,
    error::Error,
    ffi,
    signature::{FunctionParameter, SignatureBuilder, TypeDeclaration},
    unary::{read_argument, with_reader, write_result},
    vector::{RowReader, RowTarget, RowWriter, Unknown, Vector, WithReader, WithWriter},
};

/// The value of one non-NULL input row of a [`UnaryAggregate`], to name in [`UnaryAggregate::update`].
///
/// It is the item of the input's [`WithReader::Reader`]: e.g. `&i64` for `i64`, `&str` for `String`, and
/// [`Elements`](crate::vector::Elements) for a `LIST`.
pub type InputRef<'a, U> = <<<U as UnaryAggregate>::Input as WithReader>::Reader<'a> as RowReader>::Item<'a>;

/// The result row of one group, written by [`UnaryAggregate::finalize`].
pub type AggregateTarget<'a, 'w, T> = RowTarget<'a, 'w, T>;

/// Adapts a [`UnaryAggregate`] to [`AggregateCallbacks`]; created by [`AggregateFunctionBuilder::unary`].
#[derive(Debug)]
pub struct Unary<U>(U);

mod checked {
    /// The bind data of a call site, and what earlier calls learned about it.
    #[derive(Debug)]
    pub struct Checked<B> {
        pub(super) data: B,
        pub(super) site: crate::unary::CallSite,
    }

    impl<B: PartialEq> PartialEq for Checked<B> {
        fn eq(&self, other: &Self) -> bool {
            self.data == other.data
        }
    }
}
use checked::Checked;

fn data<B>(bound: Option<&Checked<B>>) -> Option<&B> {
    bound.map(|bound| &bound.data)
}

/// Return the state every row updates, if they share one, as in ungrouped aggregates.
/// DuckDB's C API passes one pointer per row, so only this scan can tell.
#[inline(always)]
fn single_state<S>(states: &[*mut S]) -> Option<*mut S> {
    let (&first, rest) = states.split_first()?;
    // Compared in blocks without early exit inside, so the scan vectorizes.
    rest.chunks(16)
        .all(|block| block.iter().fold(true, |same, &state| same & (state == first)))
        .then_some(first)
}

/// A state moved into a local for a loop, so the compiler can keep it in registers, and moved back
/// when dropped, also on errors and panics.
struct MovedState<S> {
    home: *mut S,
    local: std::mem::ManuallyDrop<S>,
}

impl<S> MovedState<S> {
    /// # Safety
    /// `home` must hold an initialized state that nothing else accesses until this is dropped.
    #[inline(always)]
    unsafe fn new(home: *mut S) -> Self {
        // SAFETY: the caller guarantees exclusive access, and `drop` moves the state back.
        let local = std::mem::ManuallyDrop::new(unsafe { home.read() });
        Self { home, local }
    }

    #[inline(always)]
    fn get(&mut self) -> &mut S {
        &mut self.local
    }
}

impl<S> Drop for MovedState<S> {
    #[inline(always)]
    fn drop(&mut self) {
        // SAFETY: `home` was moved out in `new`, and `local` is not used again.
        unsafe { self.home.write(std::mem::ManuallyDrop::take(&mut self.local)) };
    }
}

/// # Safety
/// `states` must hold one initialized state per row of `input`, lent exclusively for the call.
#[inline(always)]
unsafe fn update_rows<'r, 'a, U: UnaryAggregate>(
    aggregate: &U,
    bind_data: Option<&U::BindData>,
    input: &'r <U::Input as WithReader>::Reader<'a>,
    states: &[*mut U::State],
) -> Result<()> {
    debug_assert_eq!(input.len(), states.len());
    // When every row shares one state, move it into a local so the loop keeps it in registers instead of
    // storing and reloading it every row; that store-to-load chain makes ungrouped updates 3x slower.
    if let Some(state) = single_state(states) {
        // SAFETY: every row shares this state, which DuckDB lends exclusively for the call.
        let mut moved = unsafe { MovedState::new(state) };
        let state = moved.get();
        input.try_for_each_row(|_, value| match value {
            Some(value) => aggregate.update(bind_data, state, value),
            None => aggregate.update_null(bind_data, state),
        })
    } else {
        input.try_for_each_row(|row, value| {
            // SAFETY: the row has a state, and states repeated across rows are borrowed one at a time.
            let state = unsafe { &mut **states.get_unchecked(row) };
            match value {
                Some(value) => aggregate.update(bind_data, state, value),
                None => aggregate.update_null(bind_data, state),
            }
        })
    }
}

/// Write the result of `states[i]` to row `offset + i`, which `writer` must cover.
#[inline(always)]
fn finalize_rows<'w, U: UnaryAggregate>(
    aggregate: &U,
    bind_data: Option<&U::BindData>,
    states: &[&U::State],
    writer: &mut <U::Output as WithWriter>::Writer<'w>,
    offset: usize,
) -> Result<()> {
    let end = offset + states.len();
    if end > writer.len() {
        return Err(Error::invalid_parameter(format!(
            "finalize writes rows up to {end}, past the result's {}",
            writer.len()
        )));
    }
    for (row, state) in (offset..end).zip(states) {
        // SAFETY: the rows were checked against the writer above.
        let mut target = unsafe { AggregateTarget::<U::Output>::new(&mut *writer, row) };
        aggregate.finalize(bind_data, state, &mut target)?;
        if !target.written() {
            // SAFETY: as above.
            unsafe { writer.set_null_unchecked(row)? };
        }
    }
    Ok(())
}

fn update_callback<U: UnaryAggregate>(info: ffi::duckdb_v2_aggregate_function_update_info_handle) -> Result<()> {
    let user_data = get_callback_data!(&Unary<U>, ffi::duckdb_v2_aggregate_function_update_get_user_data, info)?;
    let bound = get_callback_data!(
        Option<&Bound<Checked<U::BindData>>>,
        ffi::duckdb_v2_aggregate_function_update_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let rows =
        check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_row_count, info, RET).map(|x| x as usize)?;
    let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_update_get_states, info, RET)?;
    // SAFETY: DuckDB supplies a state pointer per row, valid for this callback.
    let states: &[*mut U::State] = unsafe { state_slice(states_ptr as *const *mut U::State, rows) };
    if states.is_empty() {
        return Ok(());
    }

    // Binding checked there is one argument, which DuckDB lends for this callback with a row per state.
    let handle = update_arg(info.cast(), 0)?;
    let (aggregate, bind_data) = (&user_data.0, data(bound));
    // SAFETY: as above; the bind data belongs to this call site.
    unsafe {
        read_argument::<U::Input>(handle, 0, rows, bound.map(|bound| &bound.site), |reader| {
            // SAFETY: init_callback initialized these states, which DuckDB exclusively lends here.
            update_rows(aggregate, bind_data, reader, states)
        })
    }
}

fn finalize_callback<U: UnaryAggregate>(info: ffi::duckdb_v2_aggregate_function_finalize_info_handle) -> Result<()> {
    let user_data = get_callback_data!(
        &Unary<U>,
        ffi::duckdb_v2_aggregate_function_finalize_get_user_data,
        info
    )?;
    let bound = get_callback_data!(
        Option<&Bound<Checked<U::BindData>>>,
        ffi::duckdb_v2_aggregate_function_finalize_get_bind_data,
        info
    )?
    .map(|bound| &bound.data);

    let count =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_state_count, info, RET).map(|x| x as usize)?;
    let states_ptr = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_states, info, RET)?;
    // SAFETY: DuckDB lends count initialized, aligned states for shared access during finalization.
    let states: &[&U::State] = unsafe { state_slice(states_ptr as *const &U::State, count) };

    let handle = check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result, info, RET)?;
    let offset =
        check_api_call!(ffi::duckdb_v2_aggregate_function_finalize_get_result_offset, info, RET).map(|x| x as usize)?;
    // SAFETY: DuckDB allocates every row it finalizes, and the bind data belongs to this call site.
    unsafe {
        write_result::<U::Output>(handle, offset + count, bound.map(|bound| &bound.site), |mut writer| {
            finalize_rows(&user_data.0, data(bound), states, &mut writer, offset)
        })
    }
}

impl<U: UnaryAggregate> AggregateFunctionBuilder<Unary<U>> {
    /// Create a builder for `implementation`, declaring one `Input` parameter and an `Output` result.
    pub fn unary(name: impl Into<String>, implementation: U) -> Self
    where
        U::Input: DuckDBType,
        U::Output: DuckDBType,
    {
        let mut signature = SignatureBuilder::new().param(FunctionParameter::new::<U::Input>("input"));
        signature.return_type = Some(TypeDeclaration::rust_type::<U::Output>());
        Self::unary_with_signature(name, signature, implementation)
    }

    /// Create a builder for `implementation` with an explicit signature of exactly one parameter.
    ///
    /// The bound argument and result must have logical types that `Input` and `Output` accept.
    pub fn unary_with_signature(name: impl Into<String>, signature: SignatureBuilder, implementation: U) -> Self {
        let mut builder = Self::new(name, signature, Unary(implementation));
        builder.update_callback = callback_trampoline! {
            U = UnaryAggregate,
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_update_info_handle),
            exec = update_callback,
        };
        builder.finalize_callback = callback_trampoline! {
            U = UnaryAggregate,
            context = none,
            args = (info: ffi::duckdb_v2_aggregate_function_finalize_info_handle),
            exec = finalize_callback,
        };
        builder
    }
}

// The builder registers `update_callback` and `finalize_callback` instead of the vector callbacks
// below, which share their row loops and serve as their reference in tests.
impl<U: UnaryAggregate> AggregateCallbacks for Unary<U> {
    type BindData = Checked<U::BindData>;
    type StateItem = U::State;

    fn bind(&self, context: &Context, input: AggregateBindInput<'_>) -> Result<Self::BindData> {
        let count = input.arguments().len()?;
        if count != 1 {
            return Err(Error::invalid_input(format!(
                "a unary aggregate takes exactly one argument, got {count}"
            )));
        }
        Ok(Checked {
            data: self.0.bind(context, input)?,
            site: Default::default(),
        })
    }

    fn init(&self, input: &AggregateInitInput<'_, Self>) -> Self::StateItem {
        // A panic aborts, as DuckDB would destroy the uninitialized states.
        let bind_data = input.bind_data().expect("the bind data must be readable");
        self.0.init(data(bind_data))
    }

    fn update(
        &self,
        input: AggregateUpdateInput<'_, Self>,
        vectors: &mut VectorCollection,
        states: States<'_, Self::StateItem>,
    ) -> Result<()> {
        let bind_data = data(input.bind_data()?);
        let vector = vectors.get_vector_at_mut::<U::Input>(0)?;
        // SAFETY: init_callback initialized these states, which DuckDB exclusively lends here.
        with_reader(vector, states.len(), |reader| unsafe {
            update_rows(&self.0, bind_data, reader, states.as_ptrs())
        })
    }

    fn combine(
        &self,
        input: AggregateCombineInput<'_, Self>,
        source: &States<'_, Self::StateItem>,
        target: States<'_, Self::StateItem>,
    ) -> Result<()> {
        let bind_data = data(input.bind_data()?);
        for (&source, &target) in source.as_ptrs().iter().zip(target.as_ptrs()) {
            // SAFETY: sources are disjoint from targets, and repeated targets are borrowed one at a time.
            self.0
                .combine(bind_data, unsafe { &*source }, unsafe { &mut *target })?;
        }
        Ok(())
    }

    fn finalize(
        &self,
        input: AggregateFinalizeInput<'_, Self>,
        states: &[&Self::StateItem],
        result: Vector<'_, Unknown>,
    ) -> Result<()> {
        let mut result = result.cast::<U::Output>()?;
        if !result.is_writable() {
            return Err(Error::invalid_input("aggregate result vector is not writable"));
        }
        // SAFETY: `result` is exclusively borrowed writable output, validated as `U::Output`.
        let mut writer = unsafe { U::Output::row_writer_appending(NonNull::from(&mut result))? };
        let bind_data = data(input.bind_data()?);
        finalize_rows(&self.0, bind_data, states, &mut writer, input.result_offset())
    }
}

/// An aggregate function over one argument, defined row by row.
///
/// DuckDB creates one state per group with [`Self::init`], feeds it the group's input rows through
/// [`Self::update`] and [`Self::update_null`], merges partial states with [`Self::combine`], and
/// writes each state's result with [`Self::finalize`]. Register it with
/// [`AggregateFunctionBuilder::unary`] or [`AggregateFunctionBuilder::unary_with_signature`].
///
/// `Input` and `Output` may be nested, e.g. a `LIST`, `MAP` or derived struct: rows are read through the
/// input's [`WithReader::Reader`] and written through the output's [`WithWriter::Writer`].
///
/// ```
/// use duckdb_neo::{
///     Parameters, Result,
///     aggregate::{AggregateBindInput, AggregateFunctionBuilder, AggregateTarget, UnaryAggregate},
///     connection::Context,
///     environment::{Environment, StorageLocation},
/// };
///
/// struct Total;
///
/// impl UnaryAggregate for Total {
///     type Input = i32;
///     type Output = i64;
///     type BindData = ();
///     type State = Option<i64>;
///
///     fn bind(&self, _: &Context, _: AggregateBindInput<'_>) -> Result<()> {
///         Ok(())
///     }
///
///     fn init(&self, _: Option<&()>) -> Option<i64> {
///         None
///     }
///
///     fn update(&self, _: Option<&()>, state: &mut Option<i64>, value: &i32) -> Result<()> {
///         *state = Some(state.unwrap_or(0) + i64::from(*value));
///         Ok(())
///     }
///
///     fn combine(&self, _: Option<&()>, source: &Option<i64>, target: &mut Option<i64>) -> Result<()> {
///         if let Some(source) = source {
///             *target = Some(target.unwrap_or(0) + source);
///         }
///         Ok(())
///     }
///
///     fn finalize(&self, _: Option<&()>, state: &Option<i64>, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
///         target.set_option(state.as_ref())
///     }
/// }
///
/// # fn main() -> Result<()> {
/// let env = Environment::new()?;
/// let conn = env.open(StorageLocation::InMemory)?.connect()?;
/// AggregateFunctionBuilder::unary("total", Total).register(&conn)?;
///
/// let chunk = conn.query("SELECT total(i::INTEGER) FROM range(5) t(i)", Parameters::None)?
///     .next_chunk()?.unwrap();
/// assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&10));
/// # Ok(())
/// # }
/// ```
pub trait UnaryAggregate: Sized + Send + Sync + 'static {
    /// The argument's element type, e.g. `i64`, [`UncheckedString`](crate::types::UncheckedString) or
    /// [`List<i64>`](crate::types::List).
    type Input: WithReader + 'static;
    /// The result's element type.
    type Output: WithWriter + 'static;
    /// Data shared from binding through execution.
    type BindData: Any + Send + Sync + PartialEq;
    /// The state of one group. States that need no drop let DuckDB stream running window aggregates.
    type State: Any + Send + Sync;

    /// **Bind:** validate a call site and create data shared by later phases.
    fn bind(&self, context: &Context, input: AggregateBindInput<'_>) -> Result<Self::BindData>;

    /// **Initialize:** create the state of an empty group. A panic aborts the process,
    /// as for [`AggregateCallbacks::init`].
    fn init(&self, bind_data: Option<&Self::BindData>) -> Self::State;

    /// **Update:** add one non-NULL input row to its group's state.
    /// Implementations name the value [`InputRef<'_, Self>`](InputRef), or its type, e.g. `&i64`.
    fn update(
        &self,
        bind_data: Option<&Self::BindData>,
        state: &mut Self::State,
        value: <<Self::Input as WithReader>::Reader<'_> as RowReader>::Item<'_>,
    ) -> Result<()>;

    /// **Update:** add one NULL input row to its group's state. NULL rows are skipped by default.
    #[inline(always)]
    fn update_null(&self, bind_data: Option<&Self::BindData>, state: &mut Self::State) -> Result<()> {
        let _ = (bind_data, state);
        Ok(())
    }

    /// **Combine:** merge a partial state into another state of the same group.
    fn combine(&self, bind_data: Option<&Self::BindData>, source: &Self::State, target: &mut Self::State)
    -> Result<()>;

    /// **Finalize:** write a group's result to `target`; a result left unwritten is NULL.
    fn finalize(
        &self,
        bind_data: Option<&Self::BindData>,
        state: &Self::State,
        target: &mut AggregateTarget<'_, '_, Self::Output>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
