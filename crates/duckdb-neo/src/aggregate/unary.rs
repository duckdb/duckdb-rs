//! Aggregates over one argument, updated and finalized one row at a time.
//!
//! The wrapper owns the loops over DuckDB's vectors, so [`UnaryAggregate`] callbacks see rows and
//! states instead of vectors. Because every row index and state pointer comes from DuckDB, the
//! loops skip the checks a vector callback must make: rows and states are not bounds-checked, runs
//! of 64 valid or NULL rows skip per-row validity checks, an update whose rows all share one state
//! keeps it in registers, and the result vector is not zero-filled before every row is written.

use std::{
    any::Any,
    borrow::Borrow,
    ptr::NonNull,
    sync::atomic::{AtomicBool, Ordering},
};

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
    types::{List, Map},
    vector::{
        Access, CONSTANT_SELECTION_LEN, NativeElement, RowReader, RowWriter, StorageKind, Unknown, Vector, WithReader,
        WithWriter, storage_kind, vector_len,
    },
};

/// The value of one non-NULL input row of a [`UnaryAggregate`], to name in [`UnaryAggregate::update`].
///
/// It is the item of the input's [`WithReader::Reader`]: e.g. `&i64` for `i64`, `&str` for `String`, and
/// [`Elements`](crate::vector::Elements) for a `LIST`.
pub type InputRef<'a, U> = <<<U as UnaryAggregate>::Input as WithReader>::Reader<'a> as RowReader>::Item<'a>;

/// The result row of one group, written by [`UnaryAggregate::finalize`].
pub struct AggregateTarget<'a, 'w, T: WithWriter + 'w> {
    writer: &'a mut T::Writer<'w>,
    row: usize,
    written: bool,
}

impl<'w, T: WithWriter + 'w> AggregateTarget<'_, 'w, T> {
    /// Write the group's result.
    #[inline(always)]
    pub fn set(&mut self, value: &<T::Writer<'w> as RowWriter>::Value) -> Result<()> {
        self.writer.set(self.row, value)?;
        self.written = true;
        Ok(())
    }

    /// Make the group's result NULL.
    #[inline(always)]
    pub fn set_null(&mut self) -> Result<()> {
        self.writer.set_null(self.row)?;
        self.written = true;
        Ok(())
    }

    /// Write the group's result; `None` writes NULL.
    #[inline(always)]
    pub fn set_option(&mut self, value: Option<&<T::Writer<'w> as RowWriter>::Value>) -> Result<()> {
        match value {
            Some(value) => self.set(value),
            None => self.set_null(),
        }
    }
}

impl<'w, T> AggregateTarget<'_, 'w, List<T>>
where
    T: WithWriter + for<'x> Borrow<<T::Writer<'x> as RowWriter>::Value> + 'w,
{
    /// Write the group's result as a `LIST` of `values`, without collecting them first; `None` is a NULL element.
    #[inline]
    pub fn set_elements<'v, I>(&mut self, values: I) -> Result<()>
    where
        I: IntoIterator<Item = Option<&'v <T::Writer<'w> as RowWriter>::Value>>,
        <T::Writer<'w> as RowWriter>::Value: 'v,
    {
        self.writer.set_elements(self.row, values)?;
        self.written = true;
        Ok(())
    }
}

impl<'w, K, V> AggregateTarget<'_, 'w, Map<K, V>>
where
    K: WithWriter + for<'x> Borrow<<K::Writer<'x> as RowWriter>::Value> + 'w,
    V: WithWriter + for<'x> Borrow<<V::Writer<'x> as RowWriter>::Value> + 'w,
{
    /// Write the group's result as a `MAP` of `entries`, without collecting them first; `None` is a NULL value.
    #[inline]
    pub fn set_entries<'v, I>(&mut self, entries: I) -> Result<()>
    where
        I: IntoIterator<
            Item = (
                &'v <K::Writer<'w> as RowWriter>::Value,
                Option<&'v <V::Writer<'w> as RowWriter>::Value>,
            ),
        >,
        <K::Writer<'w> as RowWriter>::Value: 'v,
        <V::Writer<'w> as RowWriter>::Value: 'v,
    {
        self.writer.set_entries(self.row, entries)?;
        self.written = true;
        Ok(())
    }
}

impl<'w, T: WithWriter + 'w> std::fmt::Debug for AggregateTarget<'_, 'w, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AggregateTarget").field("row", &self.row).finish()
    }
}

/// Adapts a [`UnaryAggregate`] to [`AggregateCallbacks`]; created by [`AggregateFunctionBuilder::unary`].
#[derive(Debug)]
pub struct Unary<U>(U);

mod checked {
    use std::sync::atomic::AtomicBool;

    /// The bind data of a call site, whether a callback validated its argument and result types,
    /// which never change, and whether an argument needed flattening.
    #[derive(Debug)]
    pub struct Checked<B> {
        pub(super) data: B,
        pub(super) input: AtomicBool,
        pub(super) output: AtomicBool,
        pub(super) flattens: AtomicBool,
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

/// Flatten storage that readers cannot read, keeping the argument's `rows` rows.
#[inline(always)]
fn readable<T: NativeElement>(mut input: Vector<'_, T>, rows: usize) -> Result<Vector<'_, T>> {
    if input.storage_kind() == StorageKind::Other {
        input.flatten()?;
        // SAFETY: flattening keeps the argument's rows.
        input = unsafe { input.with_len_unchecked(rows) };
    }
    Ok(input)
}

/// Read `input` through its row reader, flattening descendants it cannot read, such as an FSST child.
#[inline(always)]
fn with_reader<T: WithReader>(
    mut input: Vector<'_, T>,
    rows: usize,
    f: impl FnOnce(&T::Reader<'_>) -> Result<()>,
) -> Result<()> {
    input = readable(input, rows)?;
    if T::HAS_CHILDREN {
        if let Ok(reader) = T::row_reader(&input) {
            return f(&reader);
        }
        flatten_descendants(&mut input)?;
    }
    f(&T::row_reader(&input)?)
}

#[cold]
#[inline(never)]
fn flatten_descendants<T: NativeElement>(vector: &mut Vector<'_, T>) -> Result<()> {
    if let Some(children) = vector.children_collection_mut() {
        for child in children.cached_iter_mut()? {
            child.flatten()?;
            flatten_descendants(child)?;
        }
    }
    Ok(())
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
        let mut target = AggregateTarget::<U::Output> {
            writer: &mut *writer,
            row,
            written: false,
        };
        aggregate.finalize(bind_data, state, &mut target)?;
        if !target.written {
            writer.set_null(row)?;
        }
    }
    Ok(())
}

/// Return the view of a result vector, flattened first if needed, as DuckDB's own aggregates do.
#[inline(always)]
fn flat_view(handle: ffi::duckdb_v2_vector_handle) -> Result<ffi::duckdb_v2_vector_view> {
    match check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET) {
        Ok(view) if view.sel.is_null() => Ok(view),
        _ => flatten_view(handle),
    }
}

#[cold]
#[inline(never)]
fn flatten_view(handle: ffi::duckdb_v2_vector_handle) -> Result<ffi::duckdb_v2_vector_view> {
    check_api_call!(ffi::duckdb_v2_vector_flatten, handle)?;
    let view = check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET)?;
    debug_assert!(view.sel.is_null());
    Ok(view)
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
    let checked = bound.filter(|bound| bound.input.load(Ordering::Relaxed));
    if let Some(bound) = checked.filter(|bound| !U::Input::HAS_CHILDREN && !bound.flattens.load(Ordering::Relaxed)) {
        // Leaf arguments that never need flattening are read without asking for their storage kind.
        match check_api_call!(ffi::duckdb_v2_vector_get_view, handle, RET) {
            Ok(view) => {
                let kind = match view.sel.is_null() {
                    true => StorageKind::Flat,
                    // A constant reads through DuckDB's zero selection like a dictionary, as far as it reaches.
                    false if rows <= CONSTANT_SELECTION_LEN => StorageKind::Dictionary,
                    false => storage_kind(handle)?,
                };
                // SAFETY: an earlier update validated the argument of this call site, whose type never changes.
                let input = unsafe { Vector::<U::Input>::from_validated_handle(handle, Access::Exclusive, kind, rows) };
                // SAFETY: the view is current, and `kind` reads it like its own storage kind.
                let reader = unsafe { U::Input::row_reader_from_view(&input, view)? };
                // SAFETY: init_callback initialized these states, which DuckDB exclusively lends here.
                return unsafe { update_rows(aggregate, bind_data, &reader, states) };
            }
            Err(error) if storage_kind(handle)? != StorageKind::Other => return Err(error),
            Err(_) => bound.flattens.store(true, Ordering::Relaxed),
        }
    }

    let input = match checked {
        // SAFETY: as above.
        Some(_) => unsafe {
            Vector::<U::Input>::from_validated_handle(handle, Access::Exclusive, storage_kind(handle)?, rows)
        },
        None => {
            // SAFETY: the argument holds a row per state.
            let input = unsafe { Vector::from_known_handle(&handle, Access::Exclusive, Some(rows), None)? };
            if let Some(bound) = bound {
                bound.input.store(true, Ordering::Relaxed);
            }
            input
        }
    };
    // SAFETY: as above.
    with_reader(input, rows, |reader| unsafe {
        update_rows(aggregate, bind_data, reader, states)
    })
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
    let view = flat_view(handle)?;
    let end = offset + count;
    let checked = bound.is_some_and(|bound| bound.output.load(Ordering::Relaxed));

    if !U::Output::HAS_CHILDREN {
        // Like DuckDB's own aggregates, write rows `offset..end` regardless of the result's size: window
        // operators set it only after finalizing, and DuckDB allocates every row it finalizes.
        let mut result = match checked {
            // SAFETY: an earlier finalize validated the result of this call site, whose type never changes.
            true => unsafe {
                Vector::<U::Output>::from_validated_handle(handle, Access::Writable, StorageKind::Flat, end)
            },
            // SAFETY: as above, the result's storage covers every finalized row.
            false => {
                let result = unsafe { Vector::from_known_handle(&handle, Access::Writable, Some(end), None)? };
                bound.inspect(|bound| bound.output.store(true, Ordering::Relaxed));
                result
            }
        };
        // SAFETY: `result` is flat writable output, and nothing changed it since `view` was taken.
        let mut writer = unsafe { U::Output::row_writer_from_view(NonNull::from(&mut result), view)? };
        return finalize_rows(&user_data.0, data(bound), states, &mut writer, offset);
    }

    // Nested writers check rows against their children's sizes, so the result must cover every row.
    let mut result = match checked {
        // SAFETY: as above; the result is flat since `flat_view`.
        true => unsafe {
            Vector::<U::Output>::from_validated_handle(handle, Access::Writable, StorageKind::Flat, vector_len(handle)?)
        },
        // SAFETY: the result is a live vector of this callback.
        false => {
            let result = unsafe { Vector::from_known_handle(&handle, Access::Writable, None, None)? };
            bound.inspect(|bound| bound.output.store(true, Ordering::Relaxed));
            result
        }
    };
    if result.len() < end {
        result.set_size(end)?;
    }
    // SAFETY: `result` is exclusively borrowed writable output, validated as `U::Output`. Earlier finalize
    // calls may have filled `LIST` and `MAP` children, so this writer appends after their elements.
    let mut writer = unsafe { U::Output::row_writer_appending(NonNull::from(&mut result))? };
    finalize_rows(&user_data.0, data(bound), states, &mut writer, offset)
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
            input: AtomicBool::new(false),
            output: AtomicBool::new(false),
            flattens: AtomicBool::new(false),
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
