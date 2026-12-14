//! User-defined scalar functions.
//!
//! Implement [`UnaryScalar`] for functions of one argument evaluated row by row, registered with
//! [`ScalarFunctionBuilder::unary`], or [`ScalarCallbacks`] to evaluate input chunks into an output vector.
//! Register with [`ScalarFunctionBuilder`]; opt into binding and worker-local
//! state with [`ScalarBindCallbacks`] and [`ScalarInitCallbacks`]. Functions whose concrete
//! result type depends on the arguments implement [`ScalarResolveTypesCallbacks`]
//! on top.

mod bind;
mod builder;
mod exec;
mod init;
mod resolve_types;
mod stats;
#[cfg(test)]
mod test_support;
mod unary;

use std::any::Any;

pub use bind::{ScalarBindCallbacks, ScalarBindInput};
pub use builder::ScalarFunctionBuilder;
pub use exec::ScalarExecInput;
pub use init::{ScalarInitCallbacks, ScalarInitInput};
pub use resolve_types::{ScalarResolveTypesCallbacks, ScalarResolveTypesInput};
pub use stats::{ScalarStatsCallbacks, ScalarStatsInput};
#[cfg(test)]
pub(crate) use test_support::TestScalar;
pub use unary::{InputRef, ScalarTarget, Unary, UnaryScalar};

use crate::{
    Result,
    connection::Context,
    data_chunk::VectorCollection,
    vector::{Unknown, Vector},
};

/// Callback lifecycle for a user-defined scalar function.
///
/// Binding and worker initialization are opt-in through the builder.
pub trait ScalarCallbacks: Send + Sync + 'static {
    /// Immutable binding data; `PartialEq` determines bound call-site equality.
    type BindData: Any + Send + Sync + PartialEq;
    /// Worker-local data shared across execution batches.
    type InitData: Any + Send;

    /// Write exactly `vectors.row_count()?` rows, possibly one for all-constant inputs.
    /// `init_data` is `None` without [`ScalarFunctionBuilder::with_init`].
    fn exec(
        &self,
        context: &Context,
        input: ScalarExecInput<'_, Self>,
        init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
