//! User-defined casts between logical types.
//!
//! DuckDB executes a cast through two scalar functions of one parameter, one for
//! `CAST` and one for `TRY_CAST`. [`CastFunctionBuilder`] creates both from one
//! [`CastFunctionCallbacks`] implementation, which is the user data of both.
//! Opt into binding and worker-local state with [`CastBindCallbacks`] and
//! [`CastInitCallbacks`]; each of the two functions gets its own data.

use std::any::Any;
use std::sync::Arc;

use crate::ffi;

use crate::{
    Error, Result,
    bind_arguments::BindArguments,
    builder_helpers::ffi_enum_redeclaration,
    check_api_call,
    connection::{Context, FunctionRegistrar},
    data_chunk::VectorCollection,
    handles::ScalarFunctionBuilderHandle,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    scalar::{ScalarBindCallbacks, ScalarBindHandle, ScalarCallbacks, ScalarFunctionBuilder, ScalarInitCallbacks},
    signature::{FunctionParameter, SignatureBuilder},
    vector::{NativeElement, Unknown, Vector},
};

ffi_enum_redeclaration! {
    /// How a cast handles per-row conversion failures.
    pub enum CastMode <- ffi::DUCKDB_V2_CAST_MODE {
        /// Abort the query on a conversion error.
        Normal = DUCKDB_V2_CAST_MODE_NORMAL,
        /// Write `NULL` for values that cannot be converted.
        Try = DUCKDB_V2_CAST_MODE_TRY
    }
}

/// Runs one mode of a cast as the exec callback of its scalar function.
struct CastExec<T> {
    implementation: Arc<T>,
    mode: CastMode,
}

impl<T: CastFunctionCallbacks> ScalarCallbacks for CastExec<T> {
    type BindData = T::BindData;
    type InitData = T::InitData;

    fn exec(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let row_count = vectors.row_count()?;
        let mut input = vectors.get_vector_at_mut::<T::InputType>(0)?;
        if input.len() != row_count {
            // Vectors of nested casts, e.g. a LIST child, do not carry their row count.
            // SAFETY: DuckDB hands the cast an input holding `row_count` rows.
            input = unsafe { input.with_len_unchecked(row_count) };
        }
        let mut output = output.cast::<T::OutputType>()?;
        if output.len() != row_count {
            output.set_size(row_count)?;
        }

        match self.mode {
            CastMode::Normal => self.implementation.cast(context, bind_data, init_data, input, output),
            CastMode::Try => {
                // DuckDB keeps the output of a failed try cast, so rows the callback skips must read as NULL.
                output.writer()?.fill_null()?;
                self.implementation
                    .try_cast(context, bind_data, init_data, input, output)
            }
        }
    }
}

impl<T: CastBindCallbacks> ScalarBindCallbacks for CastExec<T> {
    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        _handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData> {
        self.implementation.bind(context, arguments)
    }
}

impl<T: CastInitCallbacks> ScalarInitCallbacks for CastExec<T> {
    fn init(&self, context: &Context, bind_data: Option<&Self::BindData>) -> Result<Self::InitData> {
        self.implementation.init(context, bind_data)
    }
}

type Configure<T> = fn(ScalarFunctionBuilder<CastExec<T>>) -> ScalarFunctionBuilder<CastExec<T>>;

fn validate_cast_type<T: NativeElement>(logical_type: &LogicalType) -> Result<()> {
    // Nested layouts need child vectors, which are only available during execution.
    if !matches!(
        T::TYPE_ID,
        LogicalTypeID::List
            | LogicalTypeID::Array
            | LogicalTypeID::Map
            | LogicalTypeID::Union
            | LogicalTypeID::Struct
            | LogicalTypeID::Tuple
    ) && !T::validate(logical_type, None)?
    {
        return Err(Error::invalid_input(format!(
            "Cast vector type {:?} does not match {:?}",
            T::TYPE_ID,
            logical_type.id()?
        )));
    }
    Ok(())
}

/// Builds and registers a user-defined cast, explicit-only by default.
#[derive(Debug)]
pub struct CastFunctionBuilder<T: CastFunctionCallbacks> {
    name: String,
    source_type: LogicalType,
    target_type: LogicalType,
    implicit_cast_cost: i64,
    implementation: Arc<T>,
    bind: Option<Configure<T>>,
    init: Option<Configure<T>>,
}

impl<T: CastBindCallbacks> CastFunctionBuilder<T> {
    /// Enable [`CastBindCallbacks::bind`] for each bound cast.
    pub fn with_bind(mut self) -> Self {
        self.bind = Some(ScalarFunctionBuilder::with_bind);
        self
    }
}

impl<T: CastInitCallbacks> CastFunctionBuilder<T> {
    /// Enable [`CastInitCallbacks::init`] for each executing worker.
    pub fn with_init(mut self) -> Self {
        self.init = Some(ScalarFunctionBuilder::with_init);
        self
    }
}

impl<T: CastFunctionCallbacks> CastFunctionBuilder<T> {
    /// Create an explicit-only cast builder; `name` names its scalar functions in error messages.
    pub fn new(name: impl Into<String>, source_type: LogicalType, target_type: LogicalType, implementation: T) -> Self {
        Self {
            name: name.into(),
            source_type,
            target_type,
            implicit_cast_cost: -1,
            implementation: Arc::new(implementation),
            bind: None,
            init: None,
        }
    }

    /// Set the implicit conversion cost; negative costs keep the cast explicit-only.
    /// Lower non-negative costs are preferred during implicit cast selection.
    pub fn implicit_cast_cost(mut self, cost: i64) -> Self {
        self.implicit_cast_cost = cost;
        self
    }

    fn scalar_function<C: FunctionRegistrar>(&self, link: &C, mode: CastMode) -> Result<ScalarFunctionBuilderHandle> {
        let signature = SignatureBuilder::new()
            .param(FunctionParameter::with_type("input", self.source_type.clone()))
            .return_type(self.target_type.clone());
        let callbacks = CastExec {
            implementation: Arc::clone(&self.implementation),
            mode,
        };

        let mut builder = ScalarFunctionBuilder::new(self.name.clone(), signature, callbacks);
        for configure in [self.bind, self.init].into_iter().flatten() {
            builder = configure(builder);
        }

        let handle = link.create_scalar_function_handle()?;
        builder.build(&handle, link)?;
        Ok(handle)
    }

    /// Register through a connection or extension, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        validate_cast_type::<T::InputType>(&self.source_type)?;
        validate_cast_type::<T::OutputType>(&self.target_type)?;

        let handle = link.create_cast_function_handle()?;

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_source_type,
            handle.raw(),
            self.source_type.handle
        )?;

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_target_type,
            handle.raw(),
            self.target_type.handle
        )?;

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_implicit_cast_cost,
            handle.raw(),
            self.implicit_cast_cost
        )?;

        let cast = self.scalar_function(link, CastMode::Normal)?;
        check_api_call!(ffi::duckdb_v2_cast_function_set_function, handle.raw(), cast.raw())?;

        let try_cast = self.scalar_function(link, CastMode::Try)?;
        check_api_call!(
            ffi::duckdb_v2_cast_function_set_try_function,
            handle.raw(),
            try_cast.raw()
        )?;

        link.register_cast_function_handle(handle)
    }
}

/// Conversion callbacks for a user-defined cast.
///
/// DuckDB runs [`cast`](Self::cast) for `CAST`, and [`try_cast`](Self::try_cast) for
/// `TRY_CAST` and for implicit casts it probes speculatively, e.g. while sniffing a CSV.
/// Both receive an `output` sized to `input.len()` rows and run once per batch.
/// Bind and init data are `None` when their callback was not enabled.
pub trait CastFunctionCallbacks: Send + Sync + 'static {
    /// The typed input-vector element.
    type InputType: NativeElement;
    /// The typed output-vector element.
    type OutputType: NativeElement;
    /// Immutable binding data; `PartialEq` determines bound cast equality.
    type BindData: Any + Send + Sync + PartialEq;
    /// Worker-local data shared across execution batches.
    type InitData: Any + Send;

    /// **Cast:** convert every input row into `output`.
    /// A returned error aborts the query.
    fn cast(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,
        input: Vector<'_, Self::InputType>,
        output: Vector<'_, Self::OutputType>,
    ) -> Result<()>;

    /// **Try cast:** convert the rows that can be, and report any failure once the batch is written.
    /// The error is swallowed; rows left unwritten, also by a failing callback, read as `NULL`.
    fn try_cast(
        &self,
        context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,
        input: Vector<'_, Self::InputType>,
        output: Vector<'_, Self::OutputType>,
    ) -> Result<()>;
}

/// Creates per-cast data when enabled with [`CastFunctionBuilder::with_bind`].
pub trait CastBindCallbacks: CastFunctionCallbacks {
    /// **Bind:** runs whenever a query binds the cast, once for `CAST` and once for `TRY_CAST`.
    fn bind(&self, context: &Context, arguments: BindArguments<'_>) -> Result<Self::BindData>;
}

/// Creates worker-local data when enabled with [`CastFunctionBuilder::with_init`].
pub trait CastInitCallbacks: CastFunctionCallbacks {
    /// **Initialize:** runs before a worker's first batch of the mode it executes.
    /// Bind data is `None` without `with_bind`.
    fn init(&self, context: &Context, bind_data: Option<&Self::BindData>) -> Result<Self::InitData>;
}

#[cfg(test)]
#[cfg_attr(coverage_nightly, coverage(off))]
mod tests;
