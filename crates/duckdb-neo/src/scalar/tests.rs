use crate::{
    DuckDBType, Parameters, ToValue,
    connection::{Connection, Context},
    environment::{Environment, StorageLocation},
    instance::{AttachBuilder, InstanceBuilder},
    logical_type::LogicalTypeID,
    signature::{FunctionParameter, FunctionParameterKind, SignatureBuilder},
    types::FromValue,
    value::Value,
};

use super::*;

struct ScalarWithData {
    base_data: Vec<i32>,
}

impl ScalarBindCallbacks for ScalarWithData {
    fn bind(
        &self,
        context: &Context,
        arguments: BindArguments<'_>,
        _handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData> {
        assert_eq!(
            arguments.arg(0)?.logical_type()?,
            LogicalType::from_text(context, "INTEGER")?
        );
        assert!(
            arguments
                .arg(0)?
                .value()?
                .is_some_and(|v| i32::from_value(&v).unwrap() == Some(2))
        );

        Ok(vec![10, 20])
    }
}

impl ScalarInitCallbacks for ScalarWithData {
    fn init(&self, _context: &Context, bind_data: Option<&Self::BindData>) -> Result<Self::InitData> {
        let bind_data = bind_data.expect("bind callback must provide data");
        assert_eq!(self.base_data, [1, 2, 3]);
        assert_eq!(bind_data, &[10, 20]);
        Ok(bind_data.iter().sum())
    }
}

impl ScalarCallbacks for ScalarWithData {
    type BindData = Vec<i32>;
    type InitData = i32;

    fn exec(
        &self,
        _context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,

        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let mut output: Vector<'_, i32> = output.cast::<i32>()?;

        let in_vector = input.get_vector_at::<i32>(0)?;
        let in_data = in_vector
            .reader()?
            .iter()
            .next()
            .expect("Expected at least one value in input vector")
            .expect("Expected input value to be non-null");

        let bind_data = bind_data.expect("bind callback must provide data");
        let init_data = init_data.expect("init callback must provide data");
        assert_eq!(bind_data, &[10, 20]);
        assert_eq!(*init_data, 30);
        output.set_size(1)?;
        output.writer()?.set(
            0,
            &(self.base_data.iter().map(|x| x * in_data).sum::<i32>() + bind_data.iter().sum::<i32>() - *init_data),
        )?;

        Ok(())
    }
}

struct BasicScalarFunction;

impl ScalarCallbacks for BasicScalarFunction {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        _input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let mut output: Vector<'_, i32> = output.cast::<i32>()?;

        output.set_size(1)?;
        output.writer()?.set(0, &42)?;
        Ok(())
    }
}

struct BasicScalarPanicFunction;

impl ScalarCallbacks for BasicScalarPanicFunction {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        _input: &mut VectorCollection,
        _output: Vector<'_, Unknown>,
    ) -> Result<()> {
        panic!("This function panics");
    }
}

#[test]
fn test_scalar_bind_init_user_data() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "custom_scalar",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("multiplier"))
            .return_type(i32::logical_type(&conn)?),
        ScalarWithData {
            base_data: vec![1, 2, 3],
        },
    )
    .with_bind()
    .with_init()
    .register(&conn)?;

    let mut result = conn.query("SELECT custom_scalar(2)", Parameters::None)?;

    let chunk = result.next_chunk()?.expect("expected a result chunk");
    assert_eq!(chunk.row_count()?, 1);
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&12));
    assert!(result.next_chunk()?.is_none());

    Ok(())
}

#[test]
fn test_scalar_panic() -> crate::Result<()> {
    let env = Environment::new()?;
    // A client-thread panic invalidates the instance, not just the worker transaction.
    let instance = InstanceBuilder::new().option("threads", "1").build(&env)?;
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).make_default())?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "panic_func",
        SignatureBuilder::new().return_type(i32::logical_type(&conn)?),
        BasicScalarPanicFunction,
    )
    .register(&conn)?;

    let error = conn
        .query("SELECT panic_func()", Parameters::None)
        .and_then(|mut result| result.drain())
        .expect_err("expected a panic error");
    assert!(error.message.contains("This function panics"), "{error}");

    let error = conn
        .query("SELECT 42", Parameters::None)
        .and_then(|mut result| result.drain())
        .expect_err("expected database invalidation");
    assert!(error.message.to_lowercase().contains("invalidated"), "{error}");

    Ok(())
}

#[test]
fn test_invalid_scalar_function_registration() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    let error = ScalarFunctionBuilder::new(
        "basic",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("x"))
            .param(FunctionParameter::new::<i32>("x"))
            .return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .register(&conn)
    .expect_err("duplicate parameter names must be rejected");
    assert!(error.message.contains("Duplicate parameter name"), "{error}");

    let error = ScalarFunctionBuilder::new(
        "",
        SignatureBuilder::new().return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .register(&conn)
    .expect_err("empty function names must be rejected");
    assert!(error.message.contains("Function name cannot be empty"), "{error}");

    let error = ScalarFunctionBuilder::new("missing_return", SignatureBuilder::new(), BasicScalarFunction)
        .register(&conn)
        .expect_err("missing return types must be rejected");
    assert!(error.message.contains("Return type must be set"), "{error}");

    Ok(())
}

#[test]
fn test_scalar_building() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "basic",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("input"))
            .return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .register(&conn)?;

    let mut result = conn.query("SELECT basic(10)", Parameters::None)?;

    let chunk = result.next_chunk()?.expect("expected a result chunk");
    assert_eq!(chunk.row_count()?, 1);
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    assert!(result.next_chunk()?.is_none());

    Ok(())
}

#[test]
fn test_scalar_property() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "basic",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("input"))
            .return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .set_property(ScalarFunctionProperty::HasSpecialNullHandling(true))
    .register(&conn)?;

    ScalarFunctionBuilder::new(
        "default_nulls",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("input"))
            .return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .register(&conn)?;

    let mut result = conn.query(
        "SELECT basic(NULL::INTEGER), default_nulls(NULL::INTEGER)",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.expect("expected a result chunk");
    assert_eq!(chunk.row_count()?, 1);
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    assert_eq!(chunk.get_vector_at::<i32>(1)?.reader()?.get(0)?, None);
    assert!(result.next_chunk()?.is_none());

    Ok(())
}

fn register_lower_collation(conn: &Connection, name: &str, combinable: Option<Value>) -> Result<()> {
    let mut builder = MicroScalar::create(
        name,
        |_ctx, input: Vector<'_, String>, mut output: Vector<'_, String>| {
            let mut writer = output.writer()?;
            for (row, value) in input.reader()?.iter().enumerate() {
                writer.set_option(row, value.map(str::to_lowercase).as_deref())?;
            }
            Ok(())
        },
    );
    if let Some(combinable) = combinable {
        builder = builder.set_generic_property("duckdb.collation.combinable", combinable);
    }

    builder = builder.set_schema("collations");

    builder.register(conn)
}

#[test]
fn test_scalar_generic_property() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    register_lower_collation(&conn, "neo_combinable", Some(true.value(&conn)?))?;
    register_lower_collation(&conn, "neo_plain", None)?;
    register_lower_collation(&conn, "neo_text", Some("true".value(&conn)?))?;

    let compare = |collation: &str| -> Result<Option<bool>> {
        let sql = format!("SELECT 'A' COLLATE {collation} = 'a'");
        let chunk = conn
            .query(&sql, Parameters::None)?
            .next_chunk()?
            .expect("expected a result chunk");
        Ok(chunk.get_vector_at::<bool>(0)?.reader()?.get(0)?.copied())
    };

    assert_eq!(compare("neo_plain")?, Some(true));
    // `nfc` is not combinable, so it only applies together with a combinable collation.
    assert_eq!(compare("nfc.neo_combinable")?, Some(true));
    // Only a BOOLEAN value marks a collation as combinable.
    for collation in ["nfc.neo_plain", "nfc.neo_text"] {
        let err = compare(collation).expect_err("collation is not combinable");
        assert_eq!(err.code, crate::error::DuckDBError::QueryBinder, "{err}");
    }

    let result = ScalarFunctionBuilder::new(
        "empty_property_name",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("input"))
            .return_type(i32::logical_type(&conn)?),
        BasicScalarFunction,
    )
    .set_generic_property("", true.value(&conn)?)
    .register(&conn);
    assert!(result.is_err());

    Ok(())
}

/// Records, per bind, whether the first argument was folded to a constant.
struct FoldProbe {
    folded: std::sync::Arc<std::sync::Mutex<Vec<bool>>>,
}

impl ScalarBindCallbacks for FoldProbe {
    fn bind(
        &self,
        _context: &Context,
        arguments: BindArguments<'_>,
        _handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData> {
        self.folded.lock().unwrap().push(arguments.arg(0)?.value()?.is_some());
        Ok(())
    }
}

impl ScalarCallbacks for FoldProbe {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let input = input.get_vector_at::<i32>(0)?;
        let mut output = output.cast::<i32>()?;
        output.set_size(input.len())?;
        for (i, value) in input.reader()?.iter().enumerate() {
            output.writer()?.set_option(i, value)?;
        }
        Ok(())
    }
}

#[test]
fn test_scalar_bind_unresolved_parameter() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    let folded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    ScalarFunctionBuilder::new(
        "fold_probe",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("x"))
            .return_type(i32::logical_type(&conn)?),
        FoldProbe { folded: folded.clone() },
    )
    .with_bind()
    .register(&conn)?;

    // An unbound prepared parameter is not a constant, so binding must not fail.
    let statement = conn.parse("SELECT fold_probe(?::INTEGER)")?.next().unwrap()?;
    let prepared = statement.prepare(&conn, true)?;
    assert_eq!(folded.lock().unwrap().first(), Some(&false));

    let chunk = prepared
        .execute(Parameters::positional(&[&5_i32]))?
        .next_chunk()?
        .expect("expected a result chunk");
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&5));

    // A literal argument still folds.
    folded.lock().unwrap().clear();
    conn.query("SELECT fold_probe(3)", Parameters::None)?
        .next_chunk()?
        .unwrap();
    assert_eq!(folded.lock().unwrap().first(), Some(&true));

    Ok(())
}

// With no bind callback registered, argument expressions are not evaluated.
struct Identity;

impl ScalarCallbacks for Identity {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let input = input.get_vector_at::<i32>(0)?;
        let mut output = output.cast::<i32>()?;
        output.set_size(input.len())?;
        for (i, value) in input.reader()?.iter().enumerate() {
            output.writer()?.set_option(i, value)?;
        }
        Ok(())
    }
}

#[test]
fn test_scalar_bind_does_not_fold_arguments() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "identity",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("x"))
            .return_type(i32::logical_type(&conn)?),
        Identity,
    )
    .register(&conn)?;

    // The failing cast is never executed, so the query succeeds, as with a native function.
    let mut result = conn.query(
        "SELECT CASE WHEN i > 10 THEN identity('abc'::INTEGER) ELSE i::INTEGER END FROM range(3) t(i)",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.expect("expected a result chunk");
    let values: Vec<_> = chunk
        .get_vector_at::<i32>(0)?
        .reader()?
        .iter()
        .map(|v| v.copied())
        .collect();
    assert_eq!(values, vec![Some(0), Some(1), Some(2)]);
    Ok(())
}

struct DynamicResolve;

impl ScalarResolveTypesCallbacks for DynamicResolve {
    fn resolve_types(&self, _context: &Context, arguments: BindArguments<'_>) -> Result<LogicalType> {
        arguments.arg(0)?.logical_type()
    }
}

impl ScalarCallbacks for DynamicResolve {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let vec = vectors.get_untyped_vector_at(0)?;

        // SAFETY: the resolver selects the input type, and DuckDB retains both vectors for this batch.
        unsafe {
            output.reference(vec)?;
        }

        Ok(())
    }
}

#[test]
fn test_scalar_any_resolves_input_type_and_value() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    ScalarFunctionBuilder::new(
        "dynamic_resolve",
        SignatureBuilder::new()
            .param(FunctionParameter::with_type(
                "input",
                LogicalType::create_from_id(&conn, LogicalTypeID::Any, Parameters::None)?,
            ))
            .return_type(LogicalType::create_from_id(
                &conn,
                LogicalTypeID::Any,
                Parameters::None,
            )?),
        DynamicResolve,
    )
    .with_resolve_types()
    .register(&conn)?;

    let mut query = conn.query(
        "SELECT dynamic_resolve(10::INTEGER), dynamic_resolve('duck'::VARCHAR)",
        Parameters::None,
    )?;
    let chunk = query.next_chunk()?.expect("expected a result chunk");
    assert_eq!(chunk.row_count()?, 1);
    let integer = chunk.get_vector_at::<i32>(0)?;
    let text = chunk.get_vector_at::<String>(1)?;
    assert_eq!(integer.logical_type(), &i32::logical_type(&conn)?);
    assert_eq!(text.logical_type(), &String::logical_type(&conn)?);
    assert_eq!(integer.reader()?.get(0)?, Some(&10));
    assert_eq!(text.reader()?.get(0)?, Some("duck"));
    assert!(query.next_chunk()?.is_none());

    Ok(())
}

#[test]
fn test_scalar_any_requires_resolver() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    let any = LogicalType::create_from_id(&conn, LogicalTypeID::Any, Parameters::None)?;
    let error = ScalarFunctionBuilder::new(
        "missing_resolver",
        SignatureBuilder::new()
            .param(FunctionParameter::with_type("input", any.clone()))
            .return_type(any),
        DynamicResolve,
    )
    .register(&conn)
    .expect_err("ANY return must require a resolver");
    assert!(
        error
            .message
            .contains("ANY return type requires a resolve types callback"),
        "{error}"
    );
    Ok(())
}

#[derive(PartialEq)]
struct NonDefaultState(i32);

struct OptionalLifecycle {
    bind: bool,
    init: bool,
}

impl ScalarBindCallbacks for OptionalLifecycle {
    fn bind(
        &self,
        _context: &Context,
        _arguments: BindArguments<'_>,
        _handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData> {
        assert!(self.bind);
        Ok(NonDefaultState(10))
    }
}

impl ScalarInitCallbacks for OptionalLifecycle {
    fn init(&self, _context: &Context, bind_data: Option<&Self::BindData>) -> Result<Self::InitData> {
        assert!(self.init);
        assert_eq!(bind_data.map(|data| data.0), self.bind.then_some(10));
        Ok(NonDefaultState(20))
    }
}

impl ScalarCallbacks for OptionalLifecycle {
    type BindData = NonDefaultState;
    type InitData = NonDefaultState;

    fn exec(
        &self,
        _context: &Context,
        bind_data: Option<&Self::BindData>,
        init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        assert_eq!(bind_data.map(|data| data.0), self.bind.then_some(10));
        assert_eq!(init_data.map(|data| data.0), self.init.then_some(20));
        let mut output = output.cast::<i32>()?;
        output.set_size(input.row_count()?)?;
        for i in 0..input.row_count()? {
            output.writer()?.set(i, &42)?;
        }
        Ok(())
    }
}

#[test]
fn test_scalar_optional_bind_and_init() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    for (name, bind, init) in [
        ("neither", false, false),
        ("bind_only", true, false),
        ("init_only", false, true),
        ("both_callbacks", true, true),
    ] {
        let mut builder = ScalarFunctionBuilder::new(
            name,
            SignatureBuilder::new().return_type(i32::logical_type(&conn)?),
            OptionalLifecycle { bind, init },
        );
        if bind {
            builder = builder.with_bind();
        }
        if init {
            builder = builder.with_init();
        }
        builder.register(&conn)?;
        let sql = format!("SELECT {name}()");
        let chunk = conn
            .query(sql.as_str(), Parameters::None)?
            .next_chunk()?
            .expect("expected a result chunk");
        assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    }
    Ok(())
}

struct ScalarStatsCheck {
    bind: bool,
    calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

impl ScalarBindCallbacks for ScalarStatsCheck {
    fn bind(
        &self,
        _context: &Context,
        _arguments: BindArguments<'_>,
        _handle: ScalarBindHandle<'_>,
    ) -> Result<Self::BindData> {
        Ok(7)
    }
}

impl ScalarCallbacks for ScalarStatsCheck {
    type BindData = i64;
    type InitData = ();

    fn exec(
        &self,
        context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        vectors: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        output.make_constant(
            Value::null(context, &i64::logical_type(context)?)?,
            vectors.row_count()?,
        )?;
        Ok(())
    }
}

impl ScalarStatsCallbacks for ScalarStatsCheck {
    fn stats<'a>(
        &self,
        _context: &Context,
        bind_data: Option<&Self::BindData>,
        stats: &mut Stats<'a>,
        handle: ScalarStatsHandle<'a>,
    ) -> Result<()> {
        assert_eq!(bind_data.copied(), self.bind.then_some(7));
        assert_eq!(handle.argument_counts()?.total(), 3);
        let column = handle.arg_stats(0)?;
        assert!(!column.can_have_null()?);
        assert!(column.can_have_valid()?);
        stats.set_can_have_null(true)?;
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn test_scalar_stats_callback() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    conn.query(
        "CREATE TABLE stats_input AS SELECT range AS i FROM range(10)",
        Parameters::None,
    )?
    .drain()?;

    for (name, bind) in [("stats_unbound", false), ("stats_bound", true)] {
        let calls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut builder = ScalarFunctionBuilder::new(
            name,
            SignatureBuilder::new()
                .param(FunctionParameter::new::<i64>("param_1").kind(FunctionParameterKind::PositionalOnly))
                .param(FunctionParameter::new::<i64>("param_2").kind(FunctionParameterKind::Named))
                .param(FunctionParameter::new::<i64>("param_3").kind(FunctionParameterKind::NamedVariadic))
                .return_type(i64::logical_type(&conn)?),
            ScalarStatsCheck {
                bind,
                calls: calls.clone(),
            },
        )
        .with_stats();
        if bind {
            builder = builder.with_bind();
        }
        builder.register(&conn)?;

        // A column argument keeps DuckDB from folding the call into a constant before stats propagation.
        let sql = format!("SELECT {name}(i, param_2 := 2, param_3 := 3) FROM stats_input");
        conn.query(sql.as_str(), Parameters::None)?.drain()?;
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }
    Ok(())
}

struct GrowVariant;

impl ScalarCallbacks for GrowVariant {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let rows = input.row_count()?;
        let mut output = output.cast::<crate::types::Variant>()?;
        output.set_size(rows)?;
        let mut writer = output.writer()?;
        for row in (0..rows).step_by(2) {
            writer.set(
                row,
                &crate::types::ToValue::value(&crate::types::VariantValue(row as i64), context)?,
            )?;
        }
        Ok(())
    }
}

#[test]
fn test_scalar_grown_variant_rows_are_null() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    ScalarFunctionBuilder::new(
        "grow_variant",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i64>("x"))
            .return_type(crate::types::Variant::logical_type(&conn)?),
        GrowVariant,
    )
    .register(&conn)?;

    // Rows left unwritten must be NULL down to VARIANT's hidden children, which the sort reads.
    for _ in 0..5 {
        let mut result = conn.query(
            "SELECT count(*), count(v) FROM (SELECT grow_variant(i) v FROM range(5000) t(i) ORDER BY v)",
            Parameters::None,
        )?;
        let chunk = result.next_chunk()?.expect("one row");
        assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&5000));
        assert_eq!(chunk.get_vector_at::<i64>(1)?.reader()?.get(0)?, Some(&2500));
    }
    Ok(())
}

/// Passes its BIGINT argument through, reporting result statistics according to `mode`.
struct ReportedStats {
    mode: ReportMode,
}

#[derive(Clone, Copy)]
enum ReportMode {
    /// Assign statistics built with `Stats::new`: the range [0, 100] without NULLs.
    AssignBuilt,
    /// Assign the argument's statistics.
    AssignArgument,
    /// Swap an owned `Stats` into the result slot, which must neither crash nor change the result.
    Swap,
}

impl ScalarCallbacks for ReportedStats {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let rows = input.row_count()?;
        let input = input.get_vector_at::<i64>(0)?;
        let reader = input.reader()?;
        let mut output = output.cast::<i64>()?;
        output.set_size(rows)?;
        let mut writer = output.writer()?;
        for row in 0..rows {
            if let Some(value) = reader.get(row)? {
                writer.set(row, value)?;
            }
        }
        Ok(())
    }
}

impl ScalarStatsCallbacks for ReportedStats {
    fn stats<'a>(
        &self,
        context: &Context,
        _bind_data: Option<&Self::BindData>,
        stats: &mut Stats<'a>,
        handle: ScalarStatsHandle<'a>,
    ) -> Result<()> {
        let mut argument = handle.arg_stats(0)?;
        assert_eq!(
            argument.set_can_have_null(true).unwrap_err().code,
            crate::error::DuckDBError::InputInvalid
        );
        match self.mode {
            ReportMode::AssignBuilt => {
                let mut built = Stats::new(context, &i64::logical_type(context)?)?;
                let bounds = crate::value::Value::create(
                    context,
                    crate::value::ValueInput::Struct {
                        names: &["min", "max", "has_null"],
                        children: &[0_i64.value(context)?, 100_i64.value(context)?, false.value(context)?],
                    },
                )?;
                built.set_value(&bounds)?;
                stats.assign(&built)
            }
            ReportMode::AssignArgument => stats.assign(&argument),
            ReportMode::Swap => {
                let mut owned = Stats::new(context, &i64::logical_type(context)?)?;
                owned.set_can_have_null(false)?;
                std::mem::swap(stats, &mut owned);
                Ok(())
            }
        }
    }
}

fn register_reported_stats(conn: &Connection, name: &str, mode: ReportMode) -> Result<()> {
    ScalarFunctionBuilder::new(
        name,
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i64>("x"))
            .return_type(i64::logical_type(conn)?),
        ReportedStats { mode },
    )
    .with_stats()
    .register(conn)
}

/// The result statistics DuckDB propagates for `name(i)`, as the SQL function `stats()` shows them.
fn result_stats(conn: &Connection, name: &str) -> Result<String> {
    // A column argument keeps DuckDB from folding the call into a constant before stats propagation.
    let sql = format!("SELECT stats({name}(i))::VARCHAR FROM stats_range LIMIT 1");
    let mut result = conn.query(sql.as_str(), Parameters::None)?;
    let chunk = result.next_chunk()?.expect("a result chunk");
    Ok(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?.unwrap().to_owned())
}

#[test]
fn test_scalar_stats_assign_and_swap() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.execute(
        "CREATE TABLE stats_range AS SELECT range::BIGINT AS i FROM range(10, 20)",
        Parameters::None,
    )?;
    register_reported_stats(&conn, "stats_assign_built", ReportMode::AssignBuilt)?;
    register_reported_stats(&conn, "stats_assign_argument", ReportMode::AssignArgument)?;
    register_reported_stats(&conn, "stats_swap", ReportMode::Swap)?;

    let built = result_stats(&conn, "stats_assign_built")?;
    for field in ["'min': 0", "'max': 100", "'has_null': false"] {
        assert!(built.contains(field), "{built}");
    }
    let argument = result_stats(&conn, "stats_assign_argument")?;
    for field in ["'min': 10", "'max': 19"] {
        assert!(argument.contains(field), "{argument}");
    }

    // The swapped-in statistics are not the result's: DuckDB keeps its unknown result statistics.
    for _ in 0..20 {
        let swapped = result_stats(&conn, "stats_swap")?;
        assert!(swapped.contains("'has_null': true"), "{swapped}");
        assert!(!swapped.contains("'min'"), "{swapped}");
    }
    Ok(())
}

type ProbeBind = fn(&BindArguments<'_>, &ScalarBindHandle<'_>) -> Result<()>;

/// Returns its last BIGINT argument times `factor`, running `bind` per call and recording each
/// `propagate_monotone_bounds` result when stats are enabled.
struct HandleProbe {
    factor: i64,
    bind: ProbeBind,
    propagated: std::sync::Arc<std::sync::Mutex<Vec<bool>>>,
}

impl HandleProbe {
    fn new(factor: i64, bind: ProbeBind) -> Self {
        Self {
            factor,
            bind,
            propagated: Default::default(),
        }
    }
}

impl ScalarCallbacks for HandleProbe {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _init_data: Option<&mut Self::InitData>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let rows = input.row_count()?;
        let last = input.col_count() - 1;
        // `range` produces sequence vectors, which cannot be read in place.
        let mut input = input.get_vector_at_mut::<i64>(last)?;
        input.flatten()?;
        let reader = input.reader()?;
        let mut output = output.cast::<i64>()?;
        output.set_size(rows)?;
        let mut writer = output.writer()?;
        for row in 0..rows {
            writer.set_option(row, reader.get(row)?.map(|value| value * self.factor).as_ref())?;
        }
        Ok(())
    }
}

impl ScalarBindCallbacks for HandleProbe {
    fn bind(&self, _context: &Context, arguments: BindArguments<'_>, handle: ScalarBindHandle<'_>) -> Result<()> {
        (self.bind)(&arguments, &handle)
    }
}

impl ScalarStatsCallbacks for HandleProbe {
    fn stats<'a>(
        &self,
        _context: &Context,
        _bind_data: Option<&Self::BindData>,
        _stats: &mut Stats<'a>,
        handle: ScalarStatsHandle<'a>,
    ) -> Result<()> {
        let propagated = handle.propagate_monotone_bounds()?;
        self.propagated.lock().unwrap().push(propagated);
        Ok(())
    }
}

fn no_bind(_: &BindArguments<'_>, _: &ScalarBindHandle<'_>) -> Result<()> {
    Ok(())
}

fn probe_builder(
    conn: &Connection,
    name: &str,
    params: &[&str],
    probe: HandleProbe,
) -> Result<ScalarFunctionBuilder<HandleProbe>> {
    let signature = params
        .iter()
        .fold(SignatureBuilder::new(), |signature, param| {
            signature.param(FunctionParameter::new::<i64>(*param))
        })
        .return_type(i64::logical_type(conn)?);
    Ok(ScalarFunctionBuilder::new(name, signature, probe).with_bind())
}

fn query_bigints(conn: &Connection, sql: &str) -> Result<Vec<Option<i64>>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut values = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        values.extend(
            chunk
                .get_vector_at::<i64>(0)?
                .reader()?
                .iter()
                .map(|value| value.copied()),
        );
    }
    Ok(values)
}

fn query_error(conn: &Connection, sql: &str) -> String {
    conn.query(sql, Parameters::None)
        .and_then(|mut result| result.drain())
        .expect_err("query must fail")
        .to_string()
}

#[test]
fn test_scalar_bind_replace_call() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    probe_builder(&conn, "times_ten", &["a"], HandleProbe::new(10, no_bind))?.register(&conn)?;

    // A constant selector 10 replaces `pick(selector, value)` with `times_ten(value)`.
    let pick: ProbeBind = |arguments, handle| {
        if arguments.arg(0)?.resolved_value::<i64>()?.flatten() == Some(10) {
            handle.replace_call("times_ten", &[1])?;
        }
        Ok(())
    };
    probe_builder(&conn, "pick", &["selector", "value"], HandleProbe::new(1, pick))?.register(&conn)?;

    let sql = "SELECT pick(10, i) FROM range(3) t(i)";
    assert_eq!(query_bigints(&conn, sql)?, [Some(0), Some(10), Some(20)]);
    let plan = query_strings(&conn, &format!("EXPLAIN {sql}"), 1)?.join("\n");
    assert!(plan.contains("times_ten"), "{plan}");
    assert_eq!(
        query_bigints(&conn, "SELECT pick(i, i) FROM range(3) t(i)")?,
        [Some(0), Some(1), Some(2)]
    );

    let bad_index: ProbeBind = |_, handle| handle.replace_call("times_ten", &[5]);
    probe_builder(&conn, "bad_index", &["a"], HandleProbe::new(1, bad_index))?.register(&conn)?;
    let err = query_error(&conn, "SELECT bad_index(1)");
    assert!(err.contains("out of range"), "{err}");

    let unknown: ProbeBind = |_, handle| handle.replace_call("no_such_function", &[0]);
    probe_builder(&conn, "unknown_name", &["a"], HandleProbe::new(1, unknown))?.register(&conn)?;
    let err = query_error(&conn, "SELECT unknown_name(1)");
    assert!(err.contains("no_such_function"), "{err}");
    Ok(())
}

#[test]
fn test_scalar_bind_set_stability() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    probe_builder(&conn, "plain_ten", &["a"], HandleProbe::new(10, no_bind))?.register(&conn)?;
    let query_stable: ProbeBind = |_, handle| handle.set_stability(FunctionPropertyStability::ConsistentWithinQuery);
    probe_builder(&conn, "query_stable_ten", &["a"], HandleProbe::new(10, query_stable))?.register(&conn)?;

    assert_eq!(query_bigints(&conn, "SELECT query_stable_ten(4)")?, [Some(40)]);
    conn.execute("CREATE TABLE t (i BIGINT)", Parameters::None)?;
    conn.execute("CREATE INDEX plain_idx ON t (plain_ten(i))", Parameters::None)?;
    // A call that is consistent only within a query cannot be an index key.
    query_error(&conn, "CREATE INDEX stable_idx ON t (query_stable_ten(i))");
    Ok(())
}

#[test]
fn test_scalar_argument_monotonicity() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.execute(
        "CREATE TABLE stats_range AS SELECT range::BIGINT AS i FROM range(10, 20)",
        Parameters::None,
    )?;
    let withdraw: ProbeBind = |_, handle| handle.set_argument_monotonicity(0, FunctionMonotonicity::Unknown);

    probe_builder(&conn, "plain_ten", &["a"], HandleProbe::new(10, no_bind))?.register(&conn)?;
    for (name, bind) in [("mono_ten", no_bind as ProbeBind), ("withdrawn_ten", withdraw)] {
        probe_builder(&conn, name, &["a"], HandleProbe::new(10, bind))?
            .set_argument_monotonicity(0, FunctionMonotonicity::StrictlyIncreasing)
            .register(&conn)?;
    }

    // Without a stats callback, DuckDB narrows the result through the declared monotonicity.
    let mono = result_stats(&conn, "mono_ten")?;
    for field in ["'min': 100", "'max': 190"] {
        assert!(mono.contains(field), "{mono}");
    }
    for name in ["plain_ten", "withdrawn_ten"] {
        let stats = result_stats(&conn, name)?;
        assert!(!stats.contains("'max': 190"), "{name}: {stats}");
    }
    Ok(())
}

#[test]
fn test_scalar_stats_propagate_monotone_bounds() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.execute(
        "CREATE TABLE stats_range AS SELECT range::BIGINT AS i FROM range(10, 20)",
        Parameters::None,
    )?;
    let withdraw: ProbeBind = |_, handle| handle.set_argument_monotonicity(0, FunctionMonotonicity::Unknown);

    for (name, bind, expected) in [
        ("mono_stats", no_bind as ProbeBind, true),
        ("withdrawn_stats", withdraw, false),
    ] {
        let probe = HandleProbe::new(10, bind);
        let propagated = probe.propagated.clone();
        probe_builder(&conn, name, &["a"], probe)?
            .set_argument_monotonicity(0, FunctionMonotonicity::StrictlyIncreasing)
            .with_stats()
            .register(&conn)?;

        let stats = result_stats(&conn, name)?;
        let propagated = propagated.lock().unwrap();
        assert!(!propagated.is_empty(), "{name}: stats callback did not run");
        assert!(propagated.iter().all(|&p| p == expected), "{name}: {propagated:?}");
        assert_eq!(stats.contains("'max': 190"), expected, "{name}: {stats}");
    }
    Ok(())
}

#[test]
fn test_scalar_argument_monotonicity_index_out_of_range() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;

    for index in [3, usize::MAX] {
        let err = probe_builder(&conn, "past_end", &["a"], HandleProbe::new(10, no_bind))?
            .set_argument_monotonicity(index, FunctionMonotonicity::StrictlyIncreasing)
            .register(&conn)
            .expect_err("index names no argument");
        assert!(err.to_string().contains("monotonicity"), "{err}");
    }

    // At bind time the index is checked against the arguments of the call.
    let bad_index: ProbeBind = |_, handle| handle.set_argument_monotonicity(3, FunctionMonotonicity::Unknown);
    probe_builder(&conn, "bind_mono", &["a"], HandleProbe::new(10, bad_index))?.register(&conn)?;
    let err = query_error(&conn, "SELECT bind_mono(1)");
    assert!(err.contains("out of range"), "{err}");
    Ok(())
}

fn query_strings(conn: &Connection, sql: &str, column: usize) -> Result<Vec<String>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<String>(column)?.reader()?;
        rows.extend(reader.iter().map(|value| value.unwrap_or("NULL").to_owned()));
    }
    Ok(rows)
}
