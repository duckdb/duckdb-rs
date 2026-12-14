//! Scalar functions of one to five arguments, evaluated one row at a time.
//!
//! The wrapper owns the loop over DuckDB's vectors, so implementations see values instead of vectors.
//! Because every row comes from DuckDB, the loop skips the checks a vector callback must make: rows are
//! not bounds-checked, single-argument functions skip per-row validity checks for runs of 64 valid or
//! NULL rows, and leaf results are written in place, without being resized or zero-filled first.

use std::{any::Any, ptr::NonNull};

use super::{
    ScalarBindCallbacks, ScalarBindInput, ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder, ScalarInitCallbacks,
    ScalarInitInput, ScalarResolveTypesCallbacks, ScalarResolveTypesInput, ScalarStatsCallbacks, ScalarStatsInput,
    exec::exec_arg,
};
use crate::{
    DuckDBType, Result,
    bind_arguments::{ArgumentCounts, BindArguments},
    bound::Bound,
    builder_helpers::{callback_trampoline, get_callback_data},
    check_api_call,
    connection::Context,
    data_chunk::VectorCollection,
    error::Error,
    ffi,
    logical_type::LogicalType,
    signature::{FunctionParameter, SignatureBuilder, TypeDeclaration},
    stats::Stats,
    unary::{CallSite, read_argument, with_reader, write_result},
    vector::{RowReader, RowTarget, RowWriter, Unknown, Vector, WithReader, WithWriter},
};

/// The value of one non-NULL row of an argument of element type `T`, e.g. `&i64` for `i64`, `&str` for
/// `String`, and [`Elements`](crate::vector::Elements) for a `LIST`.
pub type ArgRef<'a, T> = <<T as WithReader>::Reader<'a> as RowReader>::Item<'a>;

/// The result row of one input row, written by a row-wise scalar function; a row left unwritten is NULL.
pub type ScalarTarget<'a, 'w, T> = RowTarget<'a, 'w, T>;

/// The items every row-wise scalar trait shares: its result and data types, and its optional hooks.
macro_rules! shared_items {
    () => {
        /// The result's element type.
        type Output: WithWriter + 'static;
        /// Data of one call site, shared by its rows; `PartialEq` determines bound call-site equality.
        type BindData: Any + Send + Sync + PartialEq + Default;
        /// Worker-local data, which every row of a worker may change.
        type InitData: Any + Send + Default;

        /// **Bind:** validate a call site and create its data; `BindData::default()` unless overridden.
        fn bind(&self, context: &Context, input: ScalarBindInput<'_>) -> Result<Self::BindData> {
            let _ = (context, input);
            Ok(Self::BindData::default())
        }

        /// **Initialize:** create a worker's data; `InitData::default()` unless overridden.
        fn init(&self, context: &Context, bind_data: &Self::BindData) -> Result<Self::InitData> {
            let _ = (context, bind_data);
            Ok(Self::InitData::default())
        }

        /// **Stats:** as [`ScalarStatsCallbacks::stats`], once enabled with
        /// [`ScalarFunctionBuilder::with_stats`]; leaves the statistics unknown unless overridden.
        fn stats<'a>(
            &self,
            context: &Context,
            bind_data: &Self::BindData,
            stats: &mut Stats<'_>,
            arguments: ArgumentCounts,
            column_stats: impl Fn(usize) -> Result<Stats<'a>>,
        ) -> Result<()> {
            let _ = (context, bind_data, stats, arguments, column_stats);
            Ok(())
        }

        /// **Resolve types:** as [`ScalarResolveTypesCallbacks::resolve_types`], once enabled with
        /// [`ScalarFunctionBuilder::with_resolve_types`]; fails unless overridden.
        fn resolve_types(&self, context: &Context, input: ScalarResolveTypesInput<'_>) -> Result<LogicalType> {
            let _ = (context, input);
            Err(Error::invalid_input(
                "this scalar function does not resolve its return type",
            ))
        }
    };
}

/// A scalar function of one argument, defined row by row.
///
/// DuckDB calls [`Self::invoke`] for every input row, including NULL rows as `None`. Register it with
/// [`ScalarFunctionBuilder::unary`] or [`ScalarFunctionBuilder::unary_with_signature`].
///
/// Bind and worker data, statistics and return-type resolution are optional: their methods have defaults.
///
/// ```
/// use duckdb_neo::{
///     Parameters, Result,
///     connection::Context,
///     environment::{Environment, StorageLocation},
///     scalar::{ScalarFunctionBuilder, ScalarTarget, UnaryScalarCallbacks},
/// };
///
/// struct PlusOne;
///
/// impl UnaryScalarCallbacks for PlusOne {
///     type Input = i32;
///     type Output = i64;
///     type BindData = ();
///     type InitData = ();
///
///     fn invoke(
///         &self,
///         _: &Context,
///         _: &(),
///         _: &mut (),
///         value: Option<&i32>,
///         target: &mut ScalarTarget<'_, '_, i64>,
///     ) -> Result<()> {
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
pub trait UnaryScalarCallbacks: Sized + Send + Sync + 'static {
    shared_items!();

    /// The argument's element type, e.g. `i64`, [`UncheckedString`](crate::types::UncheckedString) or
    /// [`List<i64>`](crate::types::List).
    type Input: WithReader + 'static;

    /// **Invoke:** write the result of one input row, `None` for NULL, to `target`.
    /// Implementations name the value [`Option<ArgRef<'_, T>>`](ArgRef), or its type, e.g. `Option<&i64>`.
    fn invoke(
        &self,
        context: &Context,
        bind_data: &Self::BindData,
        init_data: &mut Self::InitData,
        value: Option<<<Self::Input as WithReader>::Reader<'_> as RowReader>::Item<'_>>,
        target: &mut ScalarTarget<'_, '_, Self::Output>,
    ) -> Result<()>;
}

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

/// The bind and worker data of one exec call, or defaults when DuckDB supplies none.
struct ExecData<'a, B, I> {
    site: Option<&'a CallSite>,
    bind: Option<&'a B>,
    init: Option<&'a mut I>,
}

impl<'a, B: Any + Default, I: Any + Default> ExecData<'a, B, I> {
    #[inline(always)]
    fn fetch(info: ffi::duckdb_v2_scalar_function_exec_info_handle) -> Result<Self> {
        let checked = get_callback_data!(
            Option<&Bound<Checked<B>>>,
            ffi::duckdb_v2_scalar_function_exec_get_bind_data,
            info
        )?
        .map(|bound| &bound.data);
        let init = match size_of::<I>() {
            0 => None,
            _ => get_callback_data!(Option<&mut I>, ffi::duckdb_v2_scalar_function_exec_get_init_data, info)?,
        };
        Ok(Self {
            site: checked.map(|checked| &checked.site),
            bind: checked.map(|checked| &checked.data),
            init,
        })
    }

    /// Run `f` with the bind and worker data, defaulting missing ones.
    #[inline(always)]
    fn with<R>(self, f: impl FnOnce(&B, &mut I) -> R) -> R {
        let (mut bind, mut init) = (None, None);
        let bind = self.bind.unwrap_or_else(|| bind.insert(B::default()));
        let init = match self.init {
            Some(init) => init,
            None => init.insert(I::default()),
        };
        f(bind, init)
    }
}

/// Check that a call site passes `count` arguments.
fn check_arguments(arguments: &BindArguments<'_>, count: usize) -> Result<()> {
    let passed = arguments.len()?;
    if passed != count {
        let plural = if count == 1 { "" } else { "s" };
        return Err(Error::invalid_input(format!(
            "this scalar function takes {count} argument{plural}, got {passed}"
        )));
    }
    Ok(())
}

/// Implement the optional hooks of an adapter by delegating to the row-wise trait it adapts.
macro_rules! hooks {
    ($adapter:ident, $trait:ident, $count:literal) => {
        impl<S: $trait> ScalarBindCallbacks for $adapter<S> {
            fn bind(&self, context: &Context, input: ScalarBindInput<'_>) -> Result<Self::BindData> {
                check_arguments(input.arguments(), $count)?;
                Ok(Checked {
                    data: self.0.bind(context, input)?,
                    site: CallSite::default(),
                })
            }
        }

        impl<S: $trait> ScalarInitCallbacks for $adapter<S> {
            fn init(&self, context: &Context, input: ScalarInitInput<'_, Self>) -> Result<Self::InitData> {
                match input.bind_data()? {
                    Some(bind_data) => self.0.init(context, &bind_data.data),
                    None => self.0.init(context, &S::BindData::default()),
                }
            }
        }

        impl<S: $trait> ScalarStatsCallbacks for $adapter<S> {
            fn stats(&self, context: &Context, input: ScalarStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()> {
                let arguments = input.argument_counts()?;
                let column_stats = |index: usize| input.argument_stats(index);
                match input.bind_data()? {
                    Some(bind_data) => self
                        .0
                        .stats(context, &bind_data.data, stats, arguments, column_stats),
                    None => self
                        .0
                        .stats(context, &S::BindData::default(), stats, arguments, column_stats),
                }
            }
        }

        impl<S: $trait> ScalarResolveTypesCallbacks for $adapter<S> {
            fn resolve_types(&self, context: &Context, input: ScalarResolveTypesInput<'_>) -> Result<LogicalType> {
                self.0.resolve_types(context, input)
            }
        }
    };
}

/// Adapts a [`UnaryScalarCallbacks`] to [`ScalarCallbacks`]; created by [`ScalarFunctionBuilder::unary`].
#[derive(Debug)]
pub struct Unary<S>(S);

hooks!(Unary, UnaryScalarCallbacks, 1);

/// Invoke `scalar` on every row of `input`, writing row `i`'s result to row `i` of `writer`.
#[inline(always)]
fn invoke_unary<S: UnaryScalarCallbacks>(
    scalar: &S,
    context: &Context,
    (bind_data, init_data): (&S::BindData, &mut S::InitData),
    input: &<S::Input as WithReader>::Reader<'_>,
    writer: &mut <S::Output as WithWriter>::Writer<'_>,
) -> Result<()> {
    check_rows(input.len(), writer.len())?;
    input.try_for_each_row(|row, value| {
        // SAFETY: the input's rows were checked against the writer above.
        let mut target = unsafe { ScalarTarget::<S::Output>::new(&mut *writer, row) };
        scalar.invoke(context, bind_data, init_data, value, &mut target)?;
        if !target.written() {
            // SAFETY: as above.
            unsafe { writer.set_null_unchecked(row)? };
        }
        Ok(())
    })
}

#[inline(always)]
fn check_rows(rows: usize, capacity: usize) -> Result<()> {
    if rows > capacity {
        return Err(Error::invalid_parameter(format!(
            "{rows} input rows do not fit the result's {capacity}"
        )));
    }
    Ok(())
}

fn unary_exec<S: UnaryScalarCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_scalar_function_exec_info_handle,
) -> Result<()> {
    let user_data = get_callback_data!(&Unary<S>, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
    let data = ExecData::<S::BindData, S::InitData>::fetch(info)?;
    let site = data.site;
    let rows = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;
    // Binding checked there is one argument.
    let input = exec_arg(info.cast(), 0)?;
    let result = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
    data.with(|bind_data, init_data| {
        // SAFETY: DuckDB lends the argument and result for this callback with `rows` rows, and the bind
        // data belongs to this call site.
        unsafe {
            write_result::<S::Output>(result, rows, site, |mut writer| {
                read_argument::<S::Input>(input, 0, rows, site, |reader| {
                    invoke_unary(&user_data.0, context, (bind_data, init_data), reader, &mut writer)
                })
            })
        }
    })
}

// The builder registers `unary_exec` instead of the vector callback below, which shares its row loop
// and serves as its reference in tests.
impl<S: UnaryScalarCallbacks> ScalarCallbacks for Unary<S> {
    type BindData = Checked<S::BindData>;
    type InitData = S::InitData;

    fn exec(
        &self,
        context: &Context,
        input: ScalarExecInput<'_, Self>,
        init_data: Option<&mut S::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let rows = vectors.row_count()?;
        let mut output = output.cast::<S::Output>()?;
        output.set_size(rows)?;
        // SAFETY: `output` is exclusively borrowed writable output, validated as `S::Output`.
        let mut writer = unsafe { S::Output::row_writer_appending(NonNull::from(&mut output))? };
        let data = ExecData::<S::BindData, S::InitData> {
            site: None,
            bind: input.bind_data()?.map(|checked| &checked.data),
            init: init_data,
        };
        data.with(|bind_data, init_data| {
            with_reader(vectors.get_vector_at_mut::<S::Input>(0)?, rows, |reader| {
                invoke_unary(&self.0, context, (bind_data, init_data), reader, &mut writer)
            })
        })
    }
}

impl<S: UnaryScalarCallbacks> ScalarFunctionBuilder<Unary<S>> {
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
        let mut builder = Self::new(name, signature, Unary(implementation))
            .with_bind()
            .with_init();
        builder.exec_callback = callback_trampoline! {
            S = UnaryScalarCallbacks,
            args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
            exec = unary_exec,
        };
        builder
    }
}

/// Read each argument through its row reader, nesting the readers' scopes, then evaluate `$body`.
macro_rules! read_arguments {
    ($site:expr, $rows:expr; [] => $body:expr) => {
        $body
    };
    ($site:expr, $rows:expr; [($type:ty, $handle:expr, $index:expr, $reader:ident) $(, $rest:tt)*] => $body:expr) => {
        read_argument::<$type>($handle, $index, $rows, $site, |$reader| {
            read_arguments!($site, $rows; [$($rest),*] => $body)
        })
    };
}

/// As [`read_arguments`], for the vectors of a [`VectorCollection`].
macro_rules! with_readers {
    ($rows:expr; [] => $body:expr) => {
        $body
    };
    ($rows:expr; [($type:ty, $vector:expr, $reader:ident) $(, $rest:tt)*] => $body:expr) => {
        with_reader($vector.cast::<$type>()?, $rows, |$reader| with_readers!($rows; [$($rest),*] => $body))
    };
}

/// Declare the trait, argument tuple, adapter and builders of one arity above one.
macro_rules! scalar_arity {
    (
        $module:ident, $trait:ident, $args:ident, $adapter:ident, $builder:ident, $builder_with:ident,
        $count:literal, $what:literal;
        $(($type:ident, $arg:ident, $reader:ident, $index:literal)),+
    ) => {
        #[doc = concat!("The element types of the arguments of a [`", stringify!($trait), "`], as a tuple.")]
        pub trait $args: sealed::Sealed {
            $(
                #[doc = concat!("The element type of the ", stringify!($arg), " argument.")]
                type $type: WithReader + 'static;
            )+
        }

        impl<$($type: WithReader + 'static),+> sealed::Sealed for ($($type,)+) {}

        impl<$($type: WithReader + 'static),+> $args for ($($type,)+) {
            $(type $type = $type;)+
        }

        #[doc = concat!("A scalar function of ", $what, " arguments, defined row by row.")]
        ///
        /// DuckDB calls `invoke` for every input row, with `None` for each NULL argument. `Args` is the
        /// tuple of the arguments' element types, e.g. `(i32, UncheckedString)`. Register it with the
        /// builder of its arity.
        pub trait $trait: Sized + Send + Sync + 'static {
            shared_items!();

            /// The arguments' element types, as a tuple.
            type Args: $args;

            /// **Invoke:** write the result of one input row to `target`. Implementations name each value
            /// [`Option<ArgRef<'_, T>>`](ArgRef), or its type, e.g. `Option<&i64>`.
            #[allow(clippy::too_many_arguments)]
            fn invoke(
                &self,
                context: &Context,
                bind_data: &Self::BindData,
                init_data: &mut Self::InitData,
                $($arg: Option<<<<Self::Args as $args>::$type as WithReader>::Reader<'_> as RowReader>::Item<'_>>,)+
                target: &mut ScalarTarget<'_, '_, Self::Output>,
            ) -> Result<()>;
        }

        #[doc = concat!("Adapts a [`", stringify!($trait), "`] to [`ScalarCallbacks`]; created by [`ScalarFunctionBuilder::", stringify!($builder), "`].")]
        #[derive(Debug)]
        pub struct $adapter<S>(S);

        hooks!($adapter, $trait, $count);

        mod $module {
            use super::*;

            /// Invoke `scalar` on every row of the arguments, writing row `i`'s result to row `i` of `writer`.
            #[inline(always)]
            #[allow(clippy::too_many_arguments)]
            pub(super) fn invoke_rows<S: $trait>(
                scalar: &S,
                context: &Context,
                (bind_data, init_data): (&S::BindData, &mut S::InitData),
                $($reader: &<<S::Args as $args>::$type as WithReader>::Reader<'_>,)+
                writer: &mut <S::Output as WithWriter>::Writer<'_>,
            ) -> Result<()> {
                // Local copies, which writes through `writer` cannot alias, keep leaf readers in registers.
                if let ($(Some($reader),)+) = ($($reader.duplicate(),)+) {
                    return invoke_loop(scalar, context, (bind_data, init_data), $(&$reader,)+ writer);
                }
                invoke_loop(scalar, context, (bind_data, init_data), $($reader,)+ writer)
            }

            #[inline(always)]
            #[allow(clippy::too_many_arguments)]
            fn invoke_loop<S: $trait>(
                scalar: &S,
                context: &Context,
                (bind_data, init_data): (&S::BindData, &mut S::InitData),
                $($reader: &<<S::Args as $args>::$type as WithReader>::Reader<'_>,)+
                writer: &mut <S::Output as WithWriter>::Writer<'_>,
            ) -> Result<()> {
                let rows = [$($reader.len()),+][0];
                check_rows(rows, writer.len())?;
                $(check_rows(rows, $reader.len())?;)+
                let mut invoke = |row: usize, values| {
                    let ($($arg,)+) = values;
                    // SAFETY: every argument holds `rows` rows, which the writer covers.
                    unsafe {
                        let mut target = ScalarTarget::<S::Output>::new(&mut *writer, row);
                        scalar.invoke(context, bind_data, init_data, $($arg,)+ &mut target)?;
                        if !target.written() {
                            writer.set_null_unchecked(row)?;
                        }
                    }
                    Ok::<_, Error>(())
                };
                // SAFETY: every row is below `rows`, which every argument holds.
                unsafe {
                    let ($(Some($arg),)+) = ($($reader.flat_validity(),)+) else {
                        for row in 0..rows {
                            invoke(row, ($($reader.get_unchecked(row),)+))?;
                        }
                        return Ok(());
                    };
                    // Flat arguments are checked 64 rows at a time, so rows valid in every argument skip
                    // the per-row checks.
                    for word in 0..rows.div_ceil(64) {
                        let (start, end) = (word * 64, rows.min(word * 64 + 64));
                        let mask = u64::MAX >> (64 - (end - start));
                        let words = [$(if $arg.is_null() { u64::MAX } else { *$arg.add(word) }),+];
                        if words.iter().fold(mask, |bits, word| bits & word) == mask {
                            for row in start..end {
                                invoke(row, ($(Some($reader.get_valid_unchecked(row)),)+))?;
                            }
                        } else {
                            for row in start..end {
                                let bit = row - start;
                                invoke(row, ($(
                                    (words[$index] >> bit & 1 != 0).then(|| $reader.get_valid_unchecked(row)),
                                )+))?;
                            }
                        }
                    }
                }
                Ok(())
            }

            pub(super) fn exec<S: $trait>(
                context: &Context,
                info: ffi::duckdb_v2_scalar_function_exec_info_handle,
            ) -> Result<()> {
                let user_data = get_callback_data!(&$adapter<S>, ffi::duckdb_v2_scalar_function_exec_get_user_data, info)?;
                let data = ExecData::<S::BindData, S::InitData>::fetch(info)?;
                let site = data.site;
                let rows = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_row_count, info, RET)? as usize;
                // Binding checked the number of arguments.
                let handles = [$(exec_arg(info.cast(), $index)?),+];
                let result = check_api_call!(ffi::duckdb_v2_scalar_function_exec_get_result, info, RET)?;
                data.with(|bind_data, init_data| {
                    // SAFETY: DuckDB lends the arguments and result for this callback with `rows` rows, and the
                    // bind data belongs to this call site.
                    unsafe {
                        write_result::<S::Output>(result, rows, site, |mut writer| {
                            read_arguments!(site, rows; [$((<S::Args as $args>::$type, handles[$index], $index, $reader)),+] =>
                                invoke_rows(&user_data.0, context, (bind_data, init_data), $($reader,)+ &mut writer))
                        })
                    }
                })
            }
        }

        // The builder registers the row callback instead of the vector callback below, which shares its
        // row loop and serves as its reference in tests.
        impl<S: $trait> ScalarCallbacks for $adapter<S> {
            type BindData = Checked<S::BindData>;
            type InitData = S::InitData;

            fn exec(
                &self,
                context: &Context,
                input: ScalarExecInput<'_, Self>,
                init_data: Option<&mut S::InitData>,
                vectors: &mut VectorCollection,
                output: Vector<'_, Unknown>,
            ) -> Result<()> {
                let rows = vectors.row_count()?;
                let mut output = output.cast::<S::Output>()?;
                output.set_size(rows)?;
                // SAFETY: `output` is exclusively borrowed writable output, validated as `S::Output`.
                let mut writer = unsafe { S::Output::row_writer_appending(NonNull::from(&mut output))? };
                let data = ExecData::<S::BindData, S::InitData> {
                    site: None,
                    bind: input.bind_data()?.map(|checked| &checked.data),
                    init: init_data,
                };
                let [$($reader),+] = vectors.get_vector_array_mut([$($index),+])?;
                data.with(|bind_data, init_data| {
                    with_readers!(rows; [$((<S::Args as $args>::$type, $reader, $reader)),+] =>
                        $module::invoke_rows(&self.0, context, (bind_data, init_data), $($reader,)+ &mut writer))
                })
            }
        }

        impl<S: $trait> ScalarFunctionBuilder<$adapter<S>> {
            #[doc = concat!("Create a builder for `implementation`, declaring ", $what, " parameters and an `Output` result.")]
            pub fn $builder(name: impl Into<String>, implementation: S) -> Self
            where
                $(<S::Args as $args>::$type: DuckDBType,)+
                S::Output: DuckDBType,
            {
                let mut signature = SignatureBuilder::new()
                    $(.param(FunctionParameter::new::<<S::Args as $args>::$type>(stringify!($arg))))+;
                signature.return_type = Some(TypeDeclaration::rust_type::<S::Output>());
                Self::$builder_with(name, signature, implementation)
            }

            #[doc = concat!("Create a builder for `implementation` with an explicit signature of exactly ", $what, " parameters.")]
            ///
            /// The bound arguments and result must have logical types that `Args` and `Output` accept.
            pub fn $builder_with(name: impl Into<String>, signature: SignatureBuilder, implementation: S) -> Self {
                use $module::exec;
                let mut builder = Self::new(name, signature, $adapter(implementation)).with_bind().with_init();
                builder.exec_callback = callback_trampoline! {
                    S = $trait,
                    args = (info: ffi::duckdb_v2_scalar_function_exec_info_handle),
                    exec = exec,
                };
                builder
            }
        }
    };
}

mod sealed {
    pub trait Sealed {}
}

scalar_arity!(binary, BinaryScalarCallbacks, BinaryArgs, Binary, binary, binary_with_signature, 2, "two";
    (First, first, first_reader, 0), (Second, second, second_reader, 1));
scalar_arity!(ternary, TernaryScalarCallbacks, TernaryArgs, Ternary, ternary, ternary_with_signature, 3, "three";
    (First, first, first_reader, 0), (Second, second, second_reader, 1), (Third, third, third_reader, 2));
scalar_arity!(quaternary, QuaternaryScalarCallbacks, QuaternaryArgs, Quaternary, quaternary,
    quaternary_with_signature, 4, "four";
    (First, first, first_reader, 0), (Second, second, second_reader, 1), (Third, third, third_reader, 2),
    (Fourth, fourth, fourth_reader, 3));
scalar_arity!(quinary, QuinaryScalarCallbacks, QuinaryArgs, Quinary, quinary, quinary_with_signature, 5, "five";
    (First, first, first_reader, 0), (Second, second, second_reader, 1), (Third, third, third_reader, 2),
    (Fourth, fourth, fourth_reader, 3), (Fifth, fifth, fifth_reader, 4));

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
