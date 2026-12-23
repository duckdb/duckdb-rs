use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use crate::{
    DuckDBType, Parameters,
    cast::{CastExecInput, CastFunctionBuilder, CastFunctionCallbacks},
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
    super::builder::validate_cast_type::<Derived>(&Derived::logical_type(&conn)?)?;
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
        if source.cast_ref::<i32>().is_ok() || output.cast_ref::<f64>().is_ok() || output.cast_ref::<i32>().is_ok() {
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
