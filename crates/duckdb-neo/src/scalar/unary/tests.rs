use std::sync::Arc;

use duckdb_loadable_macros::AsDuckDB;

use super::{InputRef, ScalarTarget, Unary, UnaryScalar};
use crate::{
    DuckDBType, Error, Parameters, Result,
    connection::{Connection, Context},
    enums::FunctionProperty,
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    scalar::ScalarFunctionBuilder,
    signature::{FunctionParameter, SignatureBuilder},
    types::{List, UncheckedString},
};

/// Adds a captured offset; NULL stays NULL.
struct AddOffset(Arc<i64>);

impl UnaryScalar for AddOffset {
    type Input = i32;
    type Output = i64;

    fn invoke(&self, ctx: &Context, value: Option<&i32>, target: &mut ScalarTarget<'_, '_, i64>) -> Result<()> {
        assert_eq!(i64::logical_type(ctx)?.to_text()?, "BIGINT");
        target.set_option(value.map(|value| i64::from(*value) + *self.0).as_ref())
    }
}

/// Flips the lowest bit, like `xor(value, 1)`.
struct FlipBit;

impl UnaryScalar for FlipBit {
    type Input = i64;
    type Output = i64;

    fn invoke(&self, _: &Context, value: Option<&i64>, target: &mut ScalarTarget<'_, '_, i64>) -> Result<()> {
        if let Some(value) = value {
            target.set(&(value ^ 1))?;
        }
        Ok(())
    }
}

/// Describes a `LIST` row's length as text.
struct ListLength;

impl UnaryScalar for ListLength {
    type Input = List<i32>;
    type Output = String;

    fn invoke(
        &self,
        _: &Context,
        value: Option<InputRef<'_, Self>>,
        target: &mut ScalarTarget<'_, '_, String>,
    ) -> Result<()> {
        let text = value.map(|list| format!("length: {} with {} set", list.len(), list.iter().flatten().count()));
        target.set_option(text.as_deref())
    }
}

/// Returns `[0, n)`, like `range(n)`.
struct Range;

impl UnaryScalar for Range {
    type Input = i64;
    type Output = List<i64>;

    fn invoke(&self, _: &Context, value: Option<&i64>, target: &mut ScalarTarget<'_, '_, List<i64>>) -> Result<()> {
        match value {
            Some(n) => target.set_elements((0..*n).collect::<Vec<_>>().iter().map(Some)),
            None => Ok(()),
        }
    }
}

#[derive(AsDuckDB)]
#[duckdb(writer)]
struct Pair {
    x: Option<i64>,
    y: Option<String>,
}

/// Pairs a value with its text, as a `STRUCT`.
struct ToPair;

impl UnaryScalar for ToPair {
    type Input = i64;
    type Output = Pair;

    fn invoke(&self, _: &Context, value: Option<&i64>, target: &mut ScalarTarget<'_, '_, Pair>) -> Result<()> {
        let pair = value.map(|value| Pair {
            x: Some(*value),
            y: Some(format!("value number {value}")),
        });
        target.set_option(pair.as_ref())
    }
}

/// Uses 42 for NULL; only reached with special NULL handling.
struct OrDefault;

impl UnaryScalar for OrDefault {
    type Input = i32;
    type Output = i32;

    fn invoke(&self, _: &Context, value: Option<&i32>, target: &mut ScalarTarget<'_, '_, i32>) -> Result<()> {
        target.set(value.unwrap_or(&42))
    }
}

/// Fails on 13.
struct FailOn13;

impl UnaryScalar for FailOn13 {
    type Input = i32;
    type Output = i32;

    fn invoke(&self, _: &Context, value: Option<&i32>, target: &mut ScalarTarget<'_, '_, i32>) -> Result<()> {
        if value == Some(&13) {
            return Err(Error::invalid_input("unary scalar failed"));
        }
        target.set_option(value)
    }
}

fn connection() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    Ok((env, conn))
}

/// Run `sql`, whose rows hold a result and its reference, and return the row count.
fn assert_matches(conn: &Connection, sql: &str) -> Result<usize> {
    let checked = format!("SELECT count(*) FILTER (actual IS DISTINCT FROM expected), count(*) FROM ({sql})");
    let chunk = conn
        .query(checked.as_str(), Parameters::None)?
        .next_chunk()?
        .expect("one row");
    let mismatches = *chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.unwrap();
    let rows = *chunk.get_vector_at::<i64>(1)?.reader()?.get(0)?.unwrap();
    assert_eq!(mismatches, 0, "{sql}");
    assert!(rows > 0, "{sql}");
    Ok(rows as usize)
}

#[test]
fn unary_scalar_matches_builtin_functions() -> Result<()> {
    let offset = Arc::new(7_i64);
    let weak = Arc::downgrade(&offset);
    {
        let (_env, conn) = connection()?;
        ScalarFunctionBuilder::unary("add_offset", AddOffset(offset)).register(&conn)?;
        ScalarFunctionBuilder::unary("flip_bit", FlipBit).register(&conn)?;
        // The vector callback of the same function, as a reference for the row callback.
        let signature = SignatureBuilder::new()
            .param(FunctionParameter::new::<i64>("input"))
            .return_type(i64::logical_type(&conn)?);
        ScalarFunctionBuilder::new("vector_flip_bit", signature, Unary(FlipBit))
            .with_bind()
            .register(&conn)?;
        assert!(weak.upgrade().is_some());

        let chunk = conn
            .query("SELECT add_offset(input := 35)", Parameters::None)?
            .next_chunk()?
            .unwrap();
        assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&42));
        // Filters slice the input into dictionary vectors.
        assert_matches(
            &conn,
            "SELECT add_offset(CASE WHEN i % 5 = 0 THEN NULL ELSE i::INTEGER END) AS actual,
                    CASE WHEN i % 5 = 0 THEN NULL ELSE i + 7 END AS expected
             FROM range(10000) t(i) WHERE i % 3 <> 0",
        )?;
        for function in ["flip_bit", "vector_flip_bit"] {
            // Every storage kind, including sequences that must be flattened.
            for all_flat in [false, true] {
                assert_matches(
                    &conn,
                    &format!(
                        "SELECT {function}(test_vector) AS actual, xor(test_vector, 1) AS expected
                         FROM test_vector_types(NULL::BIGINT, all_flat := {all_flat})"
                    ),
                )?;
            }
            let rows = assert_matches(
                &conn,
                &format!("SELECT {function}(i) AS actual, xor(i, 1) AS expected FROM range(30000) t(i)"),
            )?;
            assert_eq!(rows, 30000);
            assert_matches(
                &conn,
                &format!("SELECT {function}(5) AS actual, 4 AS expected FROM range(3000)"),
            )?;
        }
    }
    assert!(weak.upgrade().is_none());
    Ok(())
}

#[test]
fn unary_scalar_reads_and_writes_nested_values() -> Result<()> {
    let (_env, conn) = connection()?;
    ScalarFunctionBuilder::unary("list_length", ListLength).register(&conn)?;
    ScalarFunctionBuilder::unary("unary_range", Range).register(&conn)?;
    ScalarFunctionBuilder::unary("to_pair", ToPair).register(&conn)?;

    let chunk = conn
        .query(
            "SELECT list_length(v) FROM (VALUES ([1, NULL, 3]), ([]::INTEGER[]), (NULL::INTEGER[])) t(v)",
            Parameters::None,
        )?
        .next_chunk()?
        .unwrap();
    assert_eq!(
        chunk.get_vector_at::<String>(0)?.reader()?.iter().collect::<Vec<_>>(),
        [Some("length: 3 with 2 set"), Some("length: 0 with 0 set"), None]
    );
    for all_flat in [false, true] {
        assert_matches(
            &conn,
            &format!(
                "SELECT list_length(test_vector) AS actual,
                        'length: ' || len(test_vector) || ' with ' || list_count(test_vector) || ' set' AS expected
                 FROM test_vector_types(NULL::INTEGER[], all_flat := {all_flat})"
            ),
        )?;
    }
    let source = "FROM range(5000) t(i) WHERE i % 7 <> 0";
    assert_matches(
        &conn,
        &format!(
            "SELECT unary_range(CASE WHEN i % 11 = 0 THEN NULL ELSE i % 40 END) AS actual,
                    CASE WHEN i % 11 = 0 THEN NULL ELSE range(i % 40) END AS expected {source}"
        ),
    )?;
    assert_matches(
        &conn,
        &format!(
            "SELECT to_pair(CASE WHEN i % 11 = 0 THEN NULL ELSE i END) AS actual,
                    CASE WHEN i % 11 = 0 THEN NULL ELSE {{'x': i, 'y': 'value number ' || i}} END AS expected {source}"
        ),
    )?;
    Ok(())
}

#[test]
fn unary_scalar_null_handling_follows_properties() -> Result<()> {
    let (_env, conn) = connection()?;
    let cases = [
        ("unset_nulls", None),
        ("default_nulls", Some(false)),
        ("special_nulls", Some(true)),
    ];
    for (name, special) in cases {
        let function = ScalarFunctionBuilder::unary(name, OrDefault);
        match special {
            Some(special) => function.set_property(FunctionProperty::HasSpecialNullHandling(special)),
            None => function,
        }
        .register(&conn)?;
    }
    let mut result = conn.query(
        "SELECT unset_nulls(NULL::INTEGER), default_nulls(NULL::INTEGER), special_nulls(NULL::INTEGER),
                unset_nulls(7)",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.unwrap();
    for (column, expected) in [None, None, Some(&42), Some(&7)].into_iter().enumerate() {
        assert_eq!(
            chunk.get_vector_at::<i32>(column)?.reader()?.get(0)?,
            expected,
            "column {column}"
        );
    }
    Ok(())
}

#[test]
fn unary_scalar_reports_errors() -> Result<()> {
    let (_env, conn) = connection()?;
    let error = |sql: &str| {
        conn.query(sql, Parameters::None)
            .and_then(|mut result| result.drain())
            .unwrap_err()
    };
    ScalarFunctionBuilder::unary("fail_on_13", FailOn13).register(&conn)?;
    let failed = error("SELECT fail_on_13(i::INTEGER) FROM range(100) t(i)");
    assert_eq!(failed.code, DuckDBError::InputInvalid);
    assert!(failed.message.contains("unary scalar failed"), "{failed}");
    conn.query("SELECT 42", Parameters::None)?.drain()?;

    let two = SignatureBuilder::new()
        .param(FunctionParameter::new::<i32>("a"))
        .param(FunctionParameter::new::<i32>("b"))
        .return_type(i32::logical_type(&conn)?);
    ScalarFunctionBuilder::unary_with_signature("two_args", two, FailOn13).register(&conn)?;
    let arguments = error("SELECT two_args(i::INTEGER, 1) FROM range(3) t(i)");
    assert!(arguments.message.contains("exactly one argument"), "{arguments}");

    for (name, param, result) in [
        ("bigint_input", i64::logical_type(&conn)?, i32::logical_type(&conn)?),
        (
            "varchar_result",
            i32::logical_type(&conn)?,
            String::logical_type(&conn)?,
        ),
    ] {
        let signature = SignatureBuilder::new()
            .param(FunctionParameter::with_type("input", param))
            .return_type(result);
        ScalarFunctionBuilder::unary_with_signature(name, signature, FailOn13).register(&conn)?;
        let mismatch = error(&format!("SELECT {name}(i::INTEGER) FROM range(3) t(i)"));
        assert!(mismatch.message.contains("mismatch"), "{mismatch}");
    }

    let captured = Arc::new(42_i64);
    let weak = Arc::downgrade(&captured);
    let empty = ScalarFunctionBuilder::unary("", AddOffset(captured))
        .register(&conn)
        .unwrap_err();
    assert!(empty.message.contains("Function name cannot be empty"), "{empty}");
    assert!(weak.upgrade().is_none());
    Ok(())
}

/// Reads strings without validating them again.
struct ByteLength;

impl UnaryScalar for ByteLength {
    type Input = UncheckedString;
    type Output = i64;

    fn invoke(&self, _: &Context, value: Option<&str>, target: &mut ScalarTarget<'_, '_, i64>) -> Result<()> {
        target.set_option(value.map(|value| value.len() as i64).as_ref())
    }
}

#[test]
fn unary_scalar_reads_strings() -> Result<()> {
    let (_env, conn) = connection()?;
    ScalarFunctionBuilder::unary("byte_length", ByteLength).register(&conn)?;
    assert_matches(
        &conn,
        "SELECT byte_length(s) AS actual, strlen(s) AS expected
         FROM (SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE repeat('ab', i % 30) END AS s FROM range(5000) t(i))",
    )?;
    Ok(())
}
