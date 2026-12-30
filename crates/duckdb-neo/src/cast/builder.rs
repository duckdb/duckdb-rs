use alloc::{format, sync::Arc};

use super::{CastFunctionCallbacks, CastMode, exec::CastExec};
use crate::{
    Error, Result, check_api_call,
    connection::FunctionRegistrar,
    ffi,
    handles::ScalarFunctionBuilderHandle,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    scalar::ScalarFunctionBuilder,
    signature::{FunctionParameter, SignatureBuilder},
    vector::NativeElement,
};

/// Builds and registers a user-defined cast, explicit-only by default.
#[derive(Debug)]
pub struct CastFunctionBuilder<T: CastFunctionCallbacks> {
    source_type: LogicalType,
    target_type: LogicalType,
    implicit_cast_cost: i64,
    implementation: Arc<T>,
}

impl<T: CastFunctionCallbacks> CastFunctionBuilder<T> {
    /// Create an explicit-only cast builder for a source and target type.
    pub fn new(source_type: LogicalType, target_type: LogicalType, implementation: T) -> Self {
        Self {
            source_type,
            target_type,
            implicit_cast_cost: -1,
            implementation: Arc::new(implementation),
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
        let name = match mode {
            CastMode::Normal => "cast",
            CastMode::Try => "try_cast",
        };

        let handle = link.create_scalar_function_handle()?;
        ScalarFunctionBuilder::new(name, signature, callbacks).build(&handle, link)?;
        Ok(handle)
    }

    /// Register through a connection, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        validate_cast_type::<T::InputType>(&self.source_type)?;
        validate_cast_type::<T::OutputType>(&self.target_type)?;

        let handle = link.create_cast_function_handle()?;

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_source_type,
            handle.raw(),
            self.source_type.raw()
        )?;

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_target_type,
            handle.raw(),
            self.target_type.raw()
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

pub(super) fn validate_cast_type<T: NativeElement>(logical_type: &LogicalType) -> Result<()> {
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
