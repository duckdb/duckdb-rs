use alloc::sync::Arc;
use core::marker::PhantomData;

use super::CastFunctionCallbacks;
use crate::{
    Result,
    builder_helpers::ffi_enum_redeclaration,
    connection::Context,
    data_chunk::VectorCollection,
    ffi,
    scalar::{ScalarCallbacks, ScalarExecInput},
    vector::{Unknown, Vector},
};

ffi_enum_redeclaration! {
    /// How a cast callback should handle per-row conversion failures.
    pub enum CastMode <- ffi::DUCKDB_V2_CAST_MODE {
        /// Abort the query by returning a conversion error.
        Normal = DUCKDB_V2_CAST_MODE_NORMAL,
        /// Write `NULL` for values that cannot be converted.
        Try = DUCKDB_V2_CAST_MODE_TRY
    }
}

/// What [`CastFunctionCallbacks::exec`] works with, valid for the callback.
#[derive(Debug)]
pub struct CastExecInput<'a> {
    mode: CastMode,
    lifetime: PhantomData<&'a ()>,
}

impl CastExecInput<'_> {
    /// How the cast handles rows that do not convert.
    pub fn mode(&self) -> CastMode {
        self.mode
    }
}

/// Runs one mode of a cast as the exec callback of its scalar function.
pub(super) struct CastExec<T> {
    pub(super) implementation: Arc<T>,
    pub(super) mode: CastMode,
}

impl<T: CastFunctionCallbacks> ScalarCallbacks for CastExec<T> {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        context: &Context,
        _input: ScalarExecInput<'_, Self>,
        _init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let row_count = vectors.row_count()?;
        let source = vectors.get_vector_at_mut::<T::InputType>(0)?;
        let mut output = output.cast::<T::OutputType>()?;
        if output.is_writable() {
            if output.len() != row_count {
                output.set_size(row_count)?;
            }
            // DuckDB keeps the output of a failed try cast, so rows the callback skips must read as NULL.
            if self.mode == CastMode::Try {
                output.writer()?.fill_null()?;
            }
        }

        let input = CastExecInput {
            mode: self.mode,
            lifetime: PhantomData,
        };
        self.implementation.exec(context, input, source, output)
    }
}
