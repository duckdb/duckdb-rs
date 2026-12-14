//! User-defined casts between logical types.

use std::marker::PhantomData;

use crate::ffi;

use crate::{
    Error, Result,
    builder_helpers::{OpaqueHandle, ffi_enum_redeclaration, get_callback_data, register_callback},
    check_api_call,
    connection::{Context, FunctionRegistrar},
    handles::CastFunctionHandle,
    logical_type::{LogicalType, LogicalTypeID},
    raw::RawExt,
    vector::{Access, NativeElement, Vector},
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

fn exec_callback<T: CastFunctionCallbacks>(
    context: &Context,
    info: ffi::duckdb_v2_cast_function_exec_info_handle,
) -> Result<()> {
    let cast = get_callback_data!(&Cast<T>, ffi::duckdb_v2_cast_function_exec_get_user_data, info)?;
    // Vectors of nested casts, e.g. a LIST child, do not carry their row count.
    let row_count = check_api_call!(ffi::duckdb_v2_cast_function_exec_get_row_count, info, RET)? as usize;

    let source_handle = check_api_call!(ffi::duckdb_v2_cast_function_exec_get_input, info, RET)?;
    // SAFETY: DuckDB hands the cast an input holding `row_count` rows, and only runs a cast on
    // vectors of the type ids it was registered for.
    let source = unsafe {
        Vector::<T::InputType>::from_known_handle(
            &source_handle,
            Access::Exclusive,
            Some(row_count),
            cast.input_type_id,
        )
    }?;

    let mode = check_api_call!(ffi::duckdb_v2_cast_function_exec_get_mode, info, RET)?.try_into()?;
    let output_handle = check_api_call!(ffi::duckdb_v2_cast_function_exec_get_output, info, RET)?;
    // SAFETY: likewise for the output.
    let mut output = unsafe {
        Vector::<T::OutputType>::from_known_handle(&output_handle, Access::Writable, None, cast.output_type_id)
    }?;
    if output.is_writable() {
        if output.len() != row_count {
            output.set_size(row_count)?;
        }
        // DuckDB keeps the output of a failed try cast, so rows the callback skips must read as NULL.
        if mode == CastMode::Try {
            output.writer()?.fill_null()?;
        }
    }

    let input = CastExecInput {
        mode,
        lifetime: PhantomData,
    };
    T::exec(&cast.implementation, context, input, source, output)
}

/// A cast implementation with the type ids of the vectors DuckDB runs it on.
#[derive(Debug)]
struct Cast<T> {
    implementation: T,
    input_type_id: Option<LogicalTypeID>,
    output_type_id: Option<LogicalTypeID>,
}

/// The type id of every vector a cast registered for `logical_type` runs on, if DuckDB guarantees one.
///
/// DuckDB looks up a cast by the type id of its source and target, falling back to casts registered for `ANY`.
fn cast_type_id(logical_type: &LogicalType) -> Option<LogicalTypeID> {
    logical_type.id().ok().filter(|type_id| *type_id != LogicalTypeID::Any)
}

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
    source_type: LogicalType,
    target_type: LogicalType,
    implicit_cast_cost: i64,
    user_data: OpaqueHandle<Cast<T>>,
}

impl<T: CastFunctionCallbacks> CastFunctionBuilder<T> {
    /// Create an explicit-only cast builder for a source and target type.
    pub fn new(source_type: LogicalType, target_type: LogicalType, implementation: T) -> Self {
        let cast = Cast {
            implementation,
            input_type_id: cast_type_id(&source_type),
            output_type_id: cast_type_id(&target_type),
        };
        Self {
            source_type,
            target_type,
            implicit_cast_cost: -1,
            user_data: OpaqueHandle::new(cast),
        }
    }

    /// Set the implicit conversion cost; negative costs keep the cast explicit-only.
    /// Lower non-negative costs are preferred during implicit cast selection.
    pub fn implicit_cast_cost(mut self, cost: i64) -> Self {
        self.implicit_cast_cost = cost;
        self
    }

    fn build(&self, handle: CastFunctionHandle) -> Result<CastFunctionHandle> {
        validate_cast_type::<T::InputType>(&self.source_type)?;
        validate_cast_type::<T::OutputType>(&self.target_type)?;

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

        check_api_call!(
            ffi::duckdb_v2_cast_function_set_user_data,
            handle.raw(),
            &mut self.user_data.to_handle()
        )?;

        register_callback! {
            T = CastFunctionCallbacks,
            cb = ffi::duckdb_v2_cast_function_set_exec_callback,
            handle = handle.raw(),
            args = (info: ffi::duckdb_v2_cast_function_exec_info_handle),
            exec = exec_callback,
        }?;

        Ok(handle)
    }

    /// Register through a connection, consuming the builder.
    pub fn register<C: FunctionRegistrar>(self, link: &C) -> Result<()> {
        let handle = link.create_cast_function_handle()?;
        let handle = self.build(handle)?;

        link.register_cast_function_handle(handle)
    }
}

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
mod tests {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    use crate::{
        DuckDBType, Parameters,
        cast::{CastExecInput, CastFunctionBuilder, CastFunctionCallbacks, CastMode},
        custom_type,
        environment::Environment,
        environment::StorageLocation,
    };

    struct CastToFloat {
        offset: i32,
    }

    impl CastFunctionCallbacks for CastToFloat {
        type InputType = String;
        type OutputType = f32;

        fn exec(
            &self,
            _context: &crate::connection::Context,
            _input: CastExecInput<'_>,
            source: crate::vector::Vector<'_, Self::InputType>,
            mut output: crate::vector::Vector<'_, Self::OutputType>,
        ) -> crate::Result<()> {
            println!(
                "EXEC CALLBACK: source len = {}, output len = {}",
                source.len(),
                output.len()
            );

            output.set_size(source.len())?;
            let reader = source.reader()?;
            let mut writer = output.writer()?;

            for i in 0..reader.len() {
                let input_value = reader.get(i)?;
                if input_value.is_none() {
                    writer.set_null(i)?;
                    continue;
                }
                let input_value = input_value.unwrap();
                let output_value = input_value.parse::<f32>().unwrap() + self.offset as f32;

                writer.set(i, &output_value)?;
            }
            Ok(())
        }
    }

    #[test]
    fn test_cast_accepts_derived_struct_layout() -> crate::Result<()> {
        #[derive(Debug, crate::AsDuckDB)]
        #[duckdb(reader)]
        struct Derived {
            value: Option<i32>,
        }

        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        super::validate_cast_type::<Derived>(&Derived::logical_type(&conn)?)?;
        Ok(())
    }

    #[test]
    fn test_cast_rejects_mismatched_types() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        let error = CastFunctionBuilder::new(
            i32::logical_type(&conn)?,
            f32::logical_type(&conn)?,
            CastToFloat { offset: 0 },
        )
        .register(&conn)
        .unwrap_err();
        assert!(error.message.contains("Cast vector type"), "{error}");
        let error = CastFunctionBuilder::new(
            String::logical_type(&conn)?,
            i32::logical_type(&conn)?,
            CastToFloat { offset: 0 },
        )
        .register(&conn)
        .unwrap_err();
        assert!(error.message.contains("Cast vector type"), "{error}");
        Ok(())
    }

    #[test]
    fn test_cast_implicit_cost() -> crate::Result<()> {
        let env = Environment::new()?;
        for cost in [None, Some(0)] {
            let conn = env.open(StorageLocation::InMemory)?.connect()?;
            custom_type::CustomType::new("TEMPERATURE", f32::logical_type(&conn)?).register(&conn)?;
            let builder = CastFunctionBuilder::new(
                String::logical_type(&conn)?,
                f32::logical_type(&conn)?.with_alias(&conn, "TEMPERATURE")?,
                CastToFloat { offset: 0 },
            );
            let builder = match cost {
                Some(cost) => builder.implicit_cast_cost(cost),
                None => builder,
            };
            builder.register(&conn)?;
            let mut result = conn.query(
                "SELECT can_cast_implicitly(NULL::VARCHAR, NULL::TEMPERATURE)",
                Parameters::None,
            )?;
            let chunk = result.next_chunk()?.expect("implicit cast query returns one row");
            assert_eq!(chunk.get_vector_at::<bool>(0)?.reader()?.get(0)?, Some(&cost.is_some()));
        }
        Ok(())
    }

    #[test]
    fn test_cast_function() -> crate::Result<()> {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;

        let custom_type = custom_type::CustomType::new("TEMPERATURE", f32::logical_type(&conn)?);
        custom_type.register(&conn)?;
        let logical_type = f32::logical_type(&conn)?;
        let temperature_type = logical_type.with_alias(&conn, "TEMPERATURE")?;

        CastFunctionBuilder::new(
            String::logical_type(&conn)?,
            temperature_type,
            CastToFloat { offset: 10 },
        )
        .register(&conn)?;

        let mut result = conn.query(
            "SELECT CAST(x as TEMPERATURE) FROM VALUES ('32'), (NULL)  as t(x)",
            Parameters::None,
        )?;

        let chunk = result.next_chunk()?.expect("one result chunk");
        let vector = chunk.get_vector_at::<f32>(0)?;
        let vector_reader = vector.reader()?;

        assert_eq!(vector_reader.get(0)?, Some(&42.0));
        assert_eq!(vector_reader.get(1)?, None);
        assert!(result.next_chunk()?.is_none());

        Ok(())
    }

    struct Shout;

    impl CastFunctionCallbacks for Shout {
        type InputType = String;
        type OutputType = String;

        fn exec(
            &self,
            _context: &crate::connection::Context,
            _input: CastExecInput<'_>,
            source: crate::vector::Vector<'_, Self::InputType>,
            mut output: crate::vector::Vector<'_, Self::OutputType>,
        ) -> crate::Result<()> {
            assert_eq!(source.len(), output.len());
            let reader = source.reader()?;
            let mut writer = output.writer()?;
            for i in 0..reader.len() {
                match reader.get(i)? {
                    Some(value) => writer.set(i, &value.to_uppercase())?,
                    None => writer.set_null(i)?,
                }
            }
            Ok(())
        }
    }

    fn query_strings(conn: &crate::connection::Connection, sql: &str) -> crate::Result<Vec<Option<String>>> {
        let mut result = conn.query(sql, Parameters::None)?;
        let mut rows = Vec::new();
        while let Some(chunk) = result.next_chunk()? {
            let vector = chunk.get_vector_at::<String>(0)?;
            let reader = vector.reader()?;
            for i in 0..reader.len() {
                rows.push(reader.get(i)?.map(str::to_string));
            }
        }
        Ok(rows)
    }

    #[test]
    fn test_cast_function_nested() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;

        custom_type::CustomType::new("TEMPERATURE", f32::logical_type(&conn)?).register(&conn)?;
        CastFunctionBuilder::new(
            String::logical_type(&conn)?,
            f32::logical_type(&conn)?.with_alias(&conn, "TEMPERATURE")?,
            CastToFloat { offset: 10 },
        )
        .register(&conn)?;
        custom_type::CustomType::new("SHOUT", String::logical_type(&conn)?).register(&conn)?;
        CastFunctionBuilder::new(
            String::logical_type(&conn)?,
            String::logical_type(&conn)?.with_alias(&conn, "SHOUT")?,
            Shout,
        )
        .register(&conn)?;

        for (sql, expected) in [
            ("SELECT '[32,33]'::TEMPERATURE[]", "[42.0, 43.0]"),
            ("SELECT ['32', NULL]::TEMPERATURE[]", "[42.0, NULL]"),
            ("SELECT '{a: 32}'::STRUCT(a TEMPERATURE)", "{'a': 42.0}"),
            ("SELECT '[32,33]'::TEMPERATURE[2]", "[42.0, 43.0]"),
            ("SELECT '{1=32}'::MAP(INTEGER, TEMPERATURE)", "{1=42.0}"),
            ("SELECT '[ab,cd]'::SHOUT[]", "[AB, CD]"),
            ("SELECT '{a: ab}'::STRUCT(a SHOUT)", "{'a': AB}"),
            ("SELECT '[ab,cd]'::SHOUT[2]", "[AB, CD]"),
            ("SELECT '{ab=cd}'::MAP(VARCHAR, SHOUT)", "{ab=CD}"),
        ] {
            let sql = format!("SELECT ({sql})::VARCHAR");
            assert_eq!(query_strings(&conn, &sql)?, [Some(expected.to_string())], "{sql}");
        }

        let rows = query_strings(
            &conn,
            "SELECT x::SHOUT[]::VARCHAR FROM VALUES ('[a,b]'), (NULL), ('[]'), ('[c]') t(x)",
        )?;
        let expected = [Some("[A, B]"), None, Some("[]"), Some("[C]")].map(|row| row.map(str::to_string));
        assert_eq!(rows, expected);
        Ok(())
    }

    struct SkipInvalid {
        panic: bool,
    }

    impl CastFunctionCallbacks for SkipInvalid {
        type InputType = String;
        type OutputType = f32;

        fn exec(
            &self,
            _context: &crate::connection::Context,
            input: CastExecInput<'_>,
            source: crate::vector::Vector<'_, Self::InputType>,
            mut output: crate::vector::Vector<'_, Self::OutputType>,
        ) -> crate::Result<()> {
            let reader = source.reader()?;
            let mut writer = output.writer()?;
            let mut failed = false;
            for i in 0..reader.len() {
                match reader.get(i)?.map(str::parse::<f32>) {
                    Some(Ok(value)) => writer.set(i, &value)?,
                    Some(Err(_)) if self.panic => panic!("invalid temperature"),
                    Some(Err(_)) => failed = true,
                    None => writer.set_null(i)?,
                }
            }
            if failed {
                return Err(crate::Error::invalid_input(format!(
                    "invalid temperature in {:?} mode",
                    input.mode()
                )));
            }
            Ok(())
        }
    }

    /// Parses temperatures without a typed signature, failing when a vector is cast to another type.
    struct UntypedCast {
        calls: Arc<AtomicUsize>,
    }

    impl CastFunctionCallbacks for UntypedCast {
        type InputType = crate::vector::Unknown;
        type OutputType = crate::vector::Unknown;

        fn exec(
            &self,
            _context: &crate::connection::Context,
            _input: CastExecInput<'_>,
            source: crate::vector::Vector<'_, Self::InputType>,
            output: crate::vector::Vector<'_, Self::OutputType>,
        ) -> crate::Result<()> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if source.cast_ref::<i32>().is_ok() || output.cast_ref::<f64>().is_ok() || output.cast_ref::<i32>().is_ok()
            {
                return Err(crate::Error::invalid_input("a vector was cast to another type"));
            }
            let reader = source.cast_ref::<String>()?.reader()?;
            let mut output = output.cast::<f32>()?;
            let mut writer = output.writer()?;
            for i in 0..reader.len() {
                match reader.get(i)? {
                    Some(value) => writer.set(i, &value.parse::<f32>().unwrap())?,
                    None => writer.set_null(i)?,
                }
            }
            Ok(())
        }
    }

    #[test]
    fn test_cast_cached_types_reject_other_casts() -> crate::Result<()> {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        custom_type::CustomType::new("TEMPERATURE", f32::logical_type(&conn)?).register(&conn)?;
        let calls = Arc::new(AtomicUsize::new(0));
        CastFunctionBuilder::new(
            String::logical_type(&conn)?,
            f32::logical_type(&conn)?.with_alias(&conn, "TEMPERATURE")?,
            UntypedCast { calls: calls.clone() },
        )
        .register(&conn)?;

        // Several chunks, and LIST children, so the cast runs on many vectors.
        let rows = query_strings(
            &conn,
            "SELECT sum(i::VARCHAR::TEMPERATURE::FLOAT)::VARCHAR FROM range(5000) t(i)",
        )?;
        assert_eq!(rows, [Some("12497500.0".to_string())]);
        let rows = query_strings(&conn, "SELECT ['1', NULL, '2']::TEMPERATURE[]::VARCHAR")?;
        assert_eq!(rows, [Some("[1.0, NULL, 2.0]".to_string())]);
        assert!(calls.load(Ordering::Relaxed) > 2);
        Ok(())
    }

    #[test]
    fn test_try_cast_failed_rows_are_null() -> crate::Result<()> {
        let env = Environment::new()?;
        for panic in [false, true] {
            let conn = env.open(StorageLocation::InMemory)?.connect()?;
            custom_type::CustomType::new("TEMPERATURE", f32::logical_type(&conn)?).register(&conn)?;
            CastFunctionBuilder::new(
                String::logical_type(&conn)?,
                f32::logical_type(&conn)?.with_alias(&conn, "TEMPERATURE")?,
                SkipInvalid { panic },
            )
            .register(&conn)?;

            let rows = query_strings(
                &conn,
                "SELECT TRY_CAST(x AS TEMPERATURE)::VARCHAR FROM VALUES ('32'), ('bad'), (NULL), ('33') t(x)",
            )?;
            let expected = if panic {
                [Some("32.0"), None, None, None]
            } else {
                [Some("32.0"), None, None, Some("33.0")]
            };
            assert_eq!(rows, expected.map(|row| row.map(str::to_string)), "panic: {panic}");

            let rows = query_strings(&conn, "SELECT TRY_CAST('[32,bad]' AS TEMPERATURE[])::VARCHAR")?;
            assert_eq!(rows, [Some("[32.0, NULL]".to_string())], "panic: {panic}");

            if !panic {
                let error = query_strings(&conn, "SELECT CAST(x AS TEMPERATURE) FROM VALUES ('bad') t(x)").unwrap_err();
                assert!(error.message.contains("invalid temperature in Normal mode"), "{error}");
            }
        }
        Ok(())
    }
}
