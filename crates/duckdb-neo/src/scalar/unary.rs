//! Scalar functions of one argument, evaluated one row at a time.
//!
//! The wrapper owns the loop over DuckDB's vectors, so [`UnaryScalar`] implementations see values
//! instead of vectors. Because every row comes from DuckDB, the loop skips the checks a vector callback
//! must make: rows are not bounds-checked, runs of 64 valid or NULL rows skip per-row validity checks,
//! and leaf results are written in place, without being resized or zero-filled first.

use std::ptr::NonNull;

use super::{
    ScalarBindCallbacks, ScalarBindInput, ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder, exec::exec_arg,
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
    unary::{CallSite, read_argument, with_reader, write_result},
    vector::{RowReader, RowTarget, RowWriter, Unknown, Vector, WithReader, WithWriter},
};

/// The value of one non-NULL input row of a [`UnaryScalar`], to name in [`UnaryScalar::invoke`].
///
/// It is the item of the input's [`WithReader::Reader`]: e.g. `&i64` for `i64`, `&str` for `String`, and
/// [`Elements`](crate::vector::Elements) for a `LIST`.
pub type InputRef<'a, S> = <<<S as UnaryScalar>::Input as WithReader>::Reader<'a> as RowReader>::Item<'a>;

/// The result row of one input row, written by [`UnaryScalar::invoke`].
pub type ScalarTarget<'a, 'w, T> = RowTarget<'a, 'w, T>;

/// Adapts a [`UnaryScalar`] to [`ScalarCallbacks`]; created by [`ScalarFunctionBuilder::unary`].
#[derive(Debug)]
pub struct Unary<S>(S);

mod checked {
    /// What earlier calls learned about a call site; every call site of a function compares equal.
    #[derive(Debug, Default)]
    pub struct Checked(pub(super) crate::unary::CallSite);

    impl PartialEq for Checked {
        fn eq(&self, _: &Self) -> bool {
            true
        }
    }
}
use checked::Checked;

/// Invoke `scalar` on every row of `input`, writing row `i`'s result to row `i` of `writer`.
#[inline(always)]
fn invoke_rows<S: UnaryScalar>(
    scalar: &S,
    context: &Context,
    input: &<S::Input as WithReader>::Reader<'_>,
    writer: &mut <S::Output as WithWriter>::Writer<'_>,
) -> Result<()> {
    if input.len() > writer.len() {
        return Err(Error::invalid_parameter(format!(
            "{} input rows do not fit the result's {}",
            input.len(),
            writer.len()
        )));
    }
    input.try_for_each_row(|row, value| {
        // SAFETY: the input's rows were checked against the writer above.
        let mut target = unsafe { ScalarTarget::<S::Output>::new(&mut *writer, row) };
        scalar.invoke(context, value, &mut target)?;
        if !target.written() {
            // SAFETY: as above.
            unsafe { writer.set_null_unchecked(row)? };
        }
        Ok(())
    })
}

fn exec_callback<S: UnaryScalar>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Unary<S>, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
    let site = get_callback_data!(
        Option<&Bound<Checked>>,
        ffi::duckdb_v2_scalar_function_exec_get_bind_data,
        info
    )?
    .map(|bound| &bound.data.0);
    let rows = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;
    // Binding checked there is one argument.
    let input = exec_arg(info.cast(), 0)?;
    let result = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
    // SAFETY: DuckDB lends the argument and result for this callback with `rows` rows, and the bind
    // data belongs to this call site.
    unsafe {
        write_result::<S::Output>(result, rows, site, |mut writer| {
            read_argument::<S::Input>(input, rows, site, |reader| {
                invoke_rows(&user_data.0, context, reader, &mut writer)
            })
        })
    }
}

impl<S: UnaryScalar> ScalarFunctionBuilder<Unary<S>> {
    /// Create a builder for `implementation`, declaring one `Input` parameter and an `Output` result.
    pub fn unary(name: impl Into<String>, implementation: S) -> Self
    where
        S::Input: DuckDBType,
        S::Output: DuckDBType,
    {
        let mut signature = SignatureBuilder::new().param(FunctionParameter::new::<S::Input>("input"));
        signature.return_type = Some(TypeDeclaration::rust_type::<S::Output>());
        Self::unary_with_signature(name, signature, implementation)
    }

    /// Create a builder for `implementation` with an explicit signature of exactly one parameter.
    ///
    /// The bound argument and result must have logical types that `Input` and `Output` accept.
    pub fn unary_with_signature(name: impl Into<String>, signature: SignatureBuilder, implementation: S) -> Self {
        let mut builder = Self::new(name, signature, Unary(implementation)).with_bind();
        builder.exec_callback = callback_trampoline! {
            S = UnaryScalar,
            args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
            exec = exec_callback,
        };
        builder
    }
}

// The builder registers `exec_callback` instead of the vector callback below, which shares its row
// loop and serves as its reference in tests.
impl<S: UnaryScalar> ScalarCallbacks for Unary<S> {
    type BindData = Checked;
    type InitData = ();

    fn exec(
        &self,
        context: &Context,
        _input: ScalarExecInput<'_, Self>,
        _init_data: Option<&mut ()>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let rows = vectors.row_count()?;
        let mut output = output.cast::<S::Output>()?;
        output.set_size(rows)?;
        // SAFETY: `output` is exclusively borrowed writable output, validated as `S::Output`.
        let mut writer = unsafe { S::Output::row_writer_appending(NonNull::from(&mut output))? };
        with_reader(vectors.get_vector_at_mut::<S::Input>(0)?, rows, |reader| {
            invoke_rows(&self.0, context, reader, &mut writer)
        })
    }
}

impl<S: UnaryScalar> ScalarBindCallbacks for Unary<S> {
    fn bind(&self, _context: &Context, input: ScalarBindInput<'_>) -> Result<Checked> {
        let count = input.arguments().len()?;
        if count != 1 {
            return Err(Error::invalid_input(format!(
                "a unary scalar function takes exactly one argument, got {count}"
            )));
        }
        Ok(Checked(CallSite::default()))
    }
}

/// A scalar function of one argument, defined row by row.
///
/// DuckDB calls [`Self::invoke`] for every input row, including NULL rows as `None`, and its result is
/// the row's result. Register it with [`ScalarFunctionBuilder::unary`] or
/// [`ScalarFunctionBuilder::unary_with_signature`]; functions of several arguments implement
/// [`ScalarCallbacks`].
///
/// `Input` and `Output` may be nested, e.g. a `LIST`, `MAP` or derived struct: rows are read through the
/// input's [`WithReader::Reader`] and written through the output's [`WithWriter::Writer`].
///
/// ```
/// use duckdb_neo::{
///     Parameters, Result,
///     connection::Context,
///     environment::{Environment, StorageLocation},
///     scalar::{ScalarFunctionBuilder, ScalarTarget, UnaryScalar},
/// };
///
/// struct PlusOne;
///
/// impl UnaryScalar for PlusOne {
///     type Input = i32;
///     type Output = i64;
///
///     fn invoke(&self, _: &Context, value: Option<&i32>, target: &mut ScalarTarget<'_, '_, i64>) -> Result<()> {
///         target.set_option(value.map(|value| i64::from(*value) + 1).as_ref())
///     }
/// }
///
/// # fn main() -> Result<()> {
/// let env = Environment::new()?;
/// let conn = env.open(StorageLocation::InMemory)?.connect()?;
/// ScalarFunctionBuilder::unary("plus_one", PlusOne).register(&conn)?;
///
/// let chunk = conn.query("SELECT plus_one(41)", Parameters::None)?.next_chunk()?.unwrap();
/// assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&42));
/// # Ok(())
/// # }
/// ```
pub trait UnaryScalar: Sized + Send + Sync + 'static {
    /// The argument's element type, e.g. `i64`, [`UncheckedString`](crate::types::UncheckedString) or
    /// [`List<i64>`](crate::types::List).
    type Input: WithReader + 'static;
    /// The result's element type.
    type Output: WithWriter + 'static;

    /// **Invoke:** write the result of one input row, `None` for NULL, to `target`; a result left
    /// unwritten is NULL. Implementations name the value [`Option<InputRef<'_, Self>>`](InputRef), or its
    /// type, e.g. `Option<&i64>`.
    fn invoke(
        &self,
        context: &Context,
        value: Option<<<Self::Input as WithReader>::Reader<'_> as RowReader>::Item<'_>>,
        target: &mut ScalarTarget<'_, '_, Self::Output>,
    ) -> Result<()>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
