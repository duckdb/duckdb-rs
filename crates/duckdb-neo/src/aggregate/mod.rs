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

mod bind;
mod builder;
mod combine;
mod destroy;
mod finalize;
mod init;
mod size;
mod states;
mod stats;
mod unary;
mod update;

use std::any::Any;

pub use bind::AggregateBindInput;
pub use builder::AggregateFunctionBuilder;
pub use combine::AggregateCombineInput;
pub use destroy::{AggregateDestroyCallbacks, AggregateDestroyInput};
pub use finalize::AggregateFinalizeInput;
pub use init::AggregateInitInput;
pub use size::AggregateSizeInput;
pub use states::{States, StatesIter};
pub use stats::{AggregateStatsCallbacks, AggregateStatsInput};
pub use unary::{AggregateTarget, InputRef, Unary, UnaryAggregate};
pub use update::AggregateUpdateInput;

use crate::{
    Result,
    bound::Bound,
    connection::Context,
    data_chunk::VectorCollection,
    vector::{Unknown, Vector},
};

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
    /// Repeated states allow mutable access only one at a time through
    /// [`States`]' [`IndexMut`](std::ops::IndexMut).
    fn update(
        &self,
        input: AggregateUpdateInput<'_, Self>,
        data: &mut VectorCollection,
        states: States<'_, Self::StateItem>,
    ) -> Result<()>;

    /// **Combine:** merge partial source states into target states.
    ///
    /// The source view is read-only; the target view offers mutable access one
    /// state at a time through [`States`]' [`IndexMut`](std::ops::IndexMut)
    /// implementation.
    fn combine(
        &self,
        input: AggregateCombineInput<'_, Self>,
        source: &States<'_, Self::StateItem>,
        target: States<'_, Self::StateItem>,
    ) -> Result<()>;

    /// **Finalize:** write aggregate states to the result vector.
    ///
    /// State `i` belongs in row [`AggregateFinalizeInput::result_offset`] `+ i`; the result
    /// vector always covers `result_offset + states.len()` rows.
    fn finalize(
        &self,
        input: AggregateFinalizeInput<'_, Self>,
        states: &[&Self::StateItem],
        result: Vector<'_, Unknown>,
    ) -> Result<()>;
}

fn bound_data<T: AggregateCallbacks + ?Sized>(
    bound: Result<Option<&Bound<T::BindData>>>,
) -> Result<Option<&T::BindData>> {
    bound.map(|bound| bound.map(|bound| &bound.data))
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
