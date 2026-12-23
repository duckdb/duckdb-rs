//! User-defined casts between logical types.
//!
//! DuckDB executes a cast through two scalar functions of one parameter, one for
//! `CAST` and one for `TRY_CAST`. [`CastFunctionBuilder`] creates both from one
//! [`CastFunctionCallbacks`] implementation.

mod builder;
mod exec;

pub use builder::CastFunctionBuilder;
pub use exec::{CastExecInput, CastMode};

use crate::{
    Result,
    connection::Context,
    vector::{NativeElement, Vector},
};

/// Execution callback for a user-defined cast.
pub trait CastFunctionCallbacks: Send + Sync + 'static {
    /// The typed input-vector element.
    type InputType: NativeElement;
    /// The typed output-vector element.
    type OutputType: NativeElement;

    /// **Execute:** convert the `source` batch into the output vector.
    ///
    /// `output` arrives sized to `source.len()` rows, each of which must be written.
    /// Normal casts should return conversion errors. In try casts, rows left
    /// unwritten read as `NULL`, also when the callback fails.
    fn exec(
        &self,
        context: &Context,
        input: CastExecInput<'_>,
        source: Vector<'_, Self::InputType>,
        output: Vector<'_, Self::OutputType>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
