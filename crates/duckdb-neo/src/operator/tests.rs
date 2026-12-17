use std::{
    num::NonZeroUsize,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
    },
};

use crate::{
    DuckDBType, Parameters, Result,
    connection::{Connection, Context, SettingScope},
    data_chunk::DataChunk,
    enums::{FunctionPropertyStability, LogicalTypeID, TableFunctionProperty},
    environment::{Environment, StorageLocation},
    error::{DuckDBError, Error},
    operator::{
        OperatorBuilder, OperatorCallbacks, OperatorExecuteInput, OperatorFinalizeCallbacks, OperatorFinalizeInput,
        OperatorInitGlobalCallbacks, OperatorInitGlobalInput, OperatorInitLocalCallbacks, OperatorInitLocalInput,
        OperatorResult,
    },
    signature::{FunctionParameter, FunctionParameterKind, SignatureBuilder},
    stats::Stats,
    table_function::{
        OperatorTableFunctionBuilder, TableBindCallbacks, TableBindInput, TableOperatorInput,
        TableOperatorProgressCallbacks, TableOperatorProgressInput, TableStatsCallbacks, TableStatsInput,
        TableToStringCallbacks, TableToStringInput,
    },
    vector::Unknown,
};

use TableOperatorInput::{Arguments as ARGUMENTS, Table as TABLE};

fn register<T: TableBindCallbacks, O: OperatorCallbacks<BindData = T::BindData>>(
    conn: &Connection,
    name: &str,
    signature: SignatureBuilder,
    bind: T,
    op: OperatorBuilder<O>,
    input: TableOperatorInput,
) -> Result<()> {
    OperatorTableFunctionBuilder::new(name, signature, bind, op, input).register(conn)
}

fn connect() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    Ok((env, conn))
}

/// Runs `sql`, which produces one value, and returns it as a BIGINT.
fn query_i64(conn: &Connection, sql: &str) -> Result<i64> {
    let mut result = conn.query(&*format!("SELECT ({sql})::BIGINT"), Parameters::None)?;
    let chunk = result.next_chunk()?.expect("one row");
    let value = *chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.expect("not NULL");
    Ok(value)
}

fn query_error(conn: &Connection, sql: &str) -> Error {
    let run = || -> Result<()> {
        let mut result = conn.query(sql, Parameters::None)?;
        while result.next_chunk()?.is_some() {}
        Ok(())
    };
    run().unwrap_err()
}

/// Reads the first input column, which bind checked to be BIGINT.
fn read_input(chunk: &mut DataChunk<'_>) -> Result<Vec<Option<i64>>> {
    let mut vector = chunk.get_vector_at_mut::<i64>(0)?;
    vector.flatten()?;
    Ok(vector.reader()?.iter().map(|value| value.copied()).collect())
}

fn write_rows(output: &mut DataChunk<'_>, rows: impl IntoIterator<Item = i64>) -> Result<()> {
    let rows: Vec<_> = rows.into_iter().collect();
    let mut vector = output.get_vector_at_mut::<i64>(0)?;
    vector.set_size(rows.len())?;
    let mut writer = vector.writer()?;
    for (row, value) in rows.into_iter().enumerate() {
        writer.set(row, &value)?;
    }
    Ok(())
}

/// Requires a single BIGINT input column and declares one BIGINT result column.
struct BigintColumn(&'static str);

impl BigintColumn {
    fn declare(&self, context: &Context, input: &TableBindInput<'_>) -> Result<()> {
        if input.input_column_count()? != 1 {
            return Err(Error::invalid_input("expected a single input column"));
        }
        if input.input_column_type(0)?.id()? != LogicalTypeID::BigInt {
            return Err(Error::invalid_input("expected a BIGINT input column"));
        }
        input.add_result_column(self.0, &i64::logical_type(context)?)
    }
}

impl TableBindCallbacks for BigintColumn {
    type BindData = ();

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
        self.declare(context, &input)
    }
}

/// Doubles every input value.
struct Double;

impl OperatorCallbacks for Double {
    type BindData = ();
    type GlobalState = ();
    type LocalState = ();

    fn execute(
        &self,
        _: &Context,
        _: OperatorExecuteInput<'_, Self>,
        _: Option<&mut ()>,
        chunk: &mut DataChunk<'_>,
        output: &mut DataChunk<'_>,
    ) -> Result<OperatorResult> {
        let values = read_input(chunk)?;
        write_rows(output, values.into_iter().map(|value| 2 * value.unwrap()))?;
        Ok(OperatorResult::NeedMoreInput)
    }
}

#[test]
fn test_table_input_transforms_subquery_rows() -> Result<()> {
    let (_env, conn) = connect()?;
    let op = OperatorBuilder::new(Double);
    register(
        &conn,
        "my_double",
        SignatureBuilder::new(),
        BigintColumn("doubled"),
        op,
        TABLE,
    )?;

    assert_eq!(
        query_i64(
            &conn,
            "SELECT sum(doubled) FROM my_double((SELECT range FROM range(10)))"
        )?,
        90
    );
    // Many input chunks, possibly on several threads.
    assert_eq!(
        query_i64(
            &conn,
            "SELECT sum(doubled) FROM my_double((SELECT range FROM range(100000)))"
        )?,
        99999 * 100000
    );
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM my_double((SELECT range FROM range(0)))")?,
        0
    );

    let error = query_error(&conn, "SELECT * FROM my_double((SELECT 'a' AS s))");
    assert!(error.message.contains("expected a BIGINT input column"), "{error}");
    Ok(())
}

#[test]
fn test_bind_sees_input_columns() -> Result<()> {
    struct Echo;

    impl TableBindCallbacks for Echo {
        type BindData = ();

        fn bind(&self, _: &Context, input: TableBindInput<'_>) -> Result<()> {
            for index in 0..input.input_column_count()? {
                let name = format!("echo_{}", input.input_column_name(index)?);
                input.add_result_column(&name, &input.input_column_type(index)?)?;
            }
            Ok(())
        }
    }

    impl OperatorCallbacks for Echo {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            _: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            output: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            for index in 0..chunk.col_count() {
                let target = output.get_vector_at_mut::<Unknown>(index)?;
                // SAFETY: the engine keeps the input alive and unchanged until it has consumed the output.
                unsafe { target.reference(chunk.get_vector_at::<Unknown>(index)?) }?;
            }
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    let (_env, conn) = connect()?;
    register(
        &conn,
        "echo",
        SignatureBuilder::new(),
        Echo,
        OperatorBuilder::new(Echo),
        TABLE,
    )?;

    let schema = conn
        .query(
            "SELECT * FROM echo((SELECT 1::INTEGER AS a, 'x' AS b, [1, 2] AS c))",
            Parameters::None,
        )?
        .schema()?;
    let columns: Vec<_> = schema
        .get_all()?
        .into_iter()
        .map(|(name, logical_type)| Ok((name, logical_type.id()?)))
        .collect::<Result<_>>()?;
    assert_eq!(
        columns,
        [
            ("echo_a".to_owned(), LogicalTypeID::Integer),
            ("echo_b".to_owned(), LogicalTypeID::Varchar),
            ("echo_c".to_owned(), LogicalTypeID::List),
        ]
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT sum(echo_range) FROM echo((SELECT range FROM range(5000)))"
        )?,
        4999 * 5000 / 2
    );
    Ok(())
}

/// Produces `0..n` for every input value `n`, over as many output chunks as it takes.
struct Explode;

#[derive(Default)]
struct ExplodeState {
    row: usize,
    position: i64,
}

impl OperatorCallbacks for Explode {
    type BindData = ();
    type GlobalState = ();
    type LocalState = ExplodeState;

    fn execute(
        &self,
        _: &Context,
        _: OperatorExecuteInput<'_, Self>,
        local_state: Option<&mut ExplodeState>,
        chunk: &mut DataChunk<'_>,
        output: &mut DataChunk<'_>,
    ) -> Result<OperatorResult> {
        let state = local_state.unwrap();
        let values = read_input(chunk)?;
        let capacity = output.capacity()?;
        let mut rows = Vec::with_capacity(capacity);
        while state.row < values.len() && rows.len() < capacity {
            if state.position >= values[state.row].unwrap_or(0) {
                state.row += 1;
                state.position = 0;
                continue;
            }
            rows.push(state.position);
            state.position += 1;
        }
        write_rows(output, rows)?;
        if state.row < values.len() {
            return Ok(OperatorResult::HaveMoreOutput);
        }
        state.row = 0;
        Ok(OperatorResult::NeedMoreInput)
    }
}

impl OperatorInitLocalCallbacks for Explode {
    fn init_local(&self, _: &Context, _: OperatorInitLocalInput<'_, Self>) -> Result<ExplodeState> {
        Ok(ExplodeState::default())
    }
}

#[test]
fn test_argument_input_with_more_output() -> Result<()> {
    let (_env, conn) = connect()?;
    let signature = SignatureBuilder::new().param(FunctionParameter::new::<i64>("n"));
    let op = OperatorBuilder::new(Explode).with_init_local();
    register(&conn, "explode", signature, BigintColumn("i"), op, ARGUMENTS)?;

    assert_eq!(query_i64(&conn, "SELECT count(*) FROM explode(3)")?, 3);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM explode(NULL)")?, 0);
    // One input row spanning many output chunks.
    assert_eq!(query_i64(&conn, "SELECT sum(i) FROM explode(10000)")?, 9999 * 10000 / 2);
    // LATERAL: once per outer row, joined to the row it was produced for.
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM range(1, 5) t(n), explode(t.n)")?,
        1 + 2 + 3 + 4
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM (VALUES (3000), (0), (NULL), (5000)) t(n), explode(t.n)"
        )?,
        8000
    );
    Ok(())
}

/// Counts its input per thread, and emits the count then a 0 from finalize.
struct Count {
    finalize_calls: Arc<AtomicUsize>,
}

#[derive(Default)]
struct CountState {
    count: i64,
    finalized: bool,
}

/// Declares one BIGINT result column, and an optional thread limit as bind data.
struct CountColumn(Option<NonZeroUsize>);

impl TableBindCallbacks for CountColumn {
    type BindData = Option<NonZeroUsize>;

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Option<NonZeroUsize>> {
        input.add_result_column("cnt", &i64::logical_type(context)?)?;
        Ok(self.0)
    }
}

impl OperatorCallbacks for Count {
    type BindData = Option<NonZeroUsize>;
    type GlobalState = ();
    type LocalState = CountState;

    fn execute(
        &self,
        _: &Context,
        _: OperatorExecuteInput<'_, Self>,
        local_state: Option<&mut CountState>,
        chunk: &mut DataChunk<'_>,
        _: &mut DataChunk<'_>,
    ) -> Result<OperatorResult> {
        local_state.unwrap().count += chunk.row_count()? as i64;
        Ok(OperatorResult::NeedMoreInput)
    }
}

impl OperatorInitGlobalCallbacks for Count {
    fn init_global(&self, _: &Context, _: OperatorInitGlobalInput<'_, Self>) -> Result<()> {
        Ok(())
    }

    fn max_threads(
        &self,
        _: &Context,
        input: OperatorInitGlobalInput<'_, Self>,
        _: &(),
    ) -> Result<Option<NonZeroUsize>> {
        input.bind_data().copied()
    }
}

impl OperatorInitLocalCallbacks for Count {
    fn init_local(&self, _: &Context, _: OperatorInitLocalInput<'_, Self>) -> Result<CountState> {
        Ok(CountState::default())
    }
}

impl OperatorFinalizeCallbacks for Count {
    fn finalize(
        &self,
        _: &Context,
        _: OperatorFinalizeInput<'_, Self>,
        local_state: Option<&mut CountState>,
        output: &mut DataChunk<'_>,
    ) -> Result<bool> {
        self.finalize_calls.fetch_add(1, Ordering::SeqCst);
        let state = local_state.unwrap();
        let first = !std::mem::replace(&mut state.finalized, true);
        write_rows(output, [if first { state.count } else { 0 }])?;
        Ok(first)
    }
}

#[test]
fn test_finalize_flushes_held_back_output() -> Result<()> {
    let (_env, conn) = connect()?;
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;
    let finalize_calls = Arc::new(AtomicUsize::new(0));
    for (name, max_threads) in [("my_count", None), ("my_count_single", NonZeroUsize::new(1))] {
        let op = Count {
            finalize_calls: finalize_calls.clone(),
        };
        let op = OperatorBuilder::new(op)
            .with_init_global()
            .with_init_local()
            .with_finalize();
        register(
            &conn,
            name,
            SignatureBuilder::new(),
            CountColumn(max_threads),
            op,
            TABLE,
        )?;
    }

    // Unlike `range`, a table with several row groups is scanned in parallel.
    conn.execute(
        "CREATE TABLE t AS SELECT range AS i FROM range(1000000)",
        Parameters::None,
    )?;

    // Every thread emits its count, then a 0.
    let sql = "SELECT sum(cnt) FROM my_count((SELECT i FROM t))";
    assert_eq!(query_i64(&conn, sql)?, 1000000);
    let sql = "SELECT count(*) % 2 FROM my_count((SELECT i FROM t))";
    assert_eq!(query_i64(&conn, sql)?, 0);
    let sql = "SELECT count(*) FROM my_count((SELECT i FROM t))";
    assert!(query_i64(&conn, sql)? > 2, "runs on several threads without a limit");

    finalize_calls.store(0, Ordering::SeqCst);
    let sql = "SELECT max(cnt) FROM my_count_single((SELECT i FROM t))";
    assert_eq!(query_i64(&conn, sql)?, 1000000);
    assert_eq!(finalize_calls.load(Ordering::SeqCst), 2);

    // An operator running per row of an outer query cannot finalize.
    let error = query_error(&conn, "SELECT * FROM range(4) t(n), my_count((SELECT t.n))");
    assert!(error.message.contains("finalize"), "{error}");
    Ok(())
}

#[test]
fn test_argument_input_rejects_finalize() -> Result<()> {
    let (_env, conn) = connect()?;
    let op = Count {
        finalize_calls: Arc::new(AtomicUsize::new(0)),
    };
    let op = OperatorBuilder::new(op).with_init_local().with_finalize();
    let signature = SignatureBuilder::new().param(FunctionParameter::new::<i64>("n"));
    let error = register(&conn, "my_count", signature, CountColumn(None), op, ARGUMENTS).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid, "{error}");
    assert!(error.message.contains("cannot have a finalize callback"), "{error}");
    Ok(())
}

#[test]
fn test_finished_stops_the_input() -> Result<()> {
    /// Passes the first `n` input rows through.
    struct Take {
        execute_calls: Arc<AtomicUsize>,
    }

    struct TakeBind;

    impl TableBindCallbacks for TakeBind {
        type BindData = i64;

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<i64> {
            BigintColumn("v").declare(context, &input)?;
            let limit = input.arguments().arg_by_name("n")?.expect("n is required");
            Ok(limit.resolved_value::<i64>()?.flatten().unwrap())
        }
    }

    impl OperatorCallbacks for Take {
        type BindData = i64;
        type GlobalState = AtomicI64;
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            input: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            output: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            self.execute_calls.fetch_add(1, Ordering::SeqCst);
            let limit = *input.bind_data()?;
            let taken = input.global_state()?.unwrap();
            let remaining = (limit - taken.load(Ordering::SeqCst)).max(0) as usize;
            let rows: Vec<_> = read_input(chunk)?
                .into_iter()
                .take(remaining)
                .map(Option::unwrap)
                .collect();
            taken.fetch_add(rows.len() as i64, Ordering::SeqCst);
            write_rows(output, rows)?;
            if taken.load(Ordering::SeqCst) >= limit {
                return Ok(OperatorResult::Finished);
            }
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    impl OperatorInitGlobalCallbacks for Take {
        fn init_global(&self, _: &Context, _: OperatorInitGlobalInput<'_, Self>) -> Result<AtomicI64> {
            Ok(AtomicI64::new(0))
        }

        fn max_threads(
            &self,
            _: &Context,
            _: OperatorInitGlobalInput<'_, Self>,
            _: &AtomicI64,
        ) -> Result<Option<NonZeroUsize>> {
            Ok(Some(NonZeroUsize::MIN))
        }
    }

    let (_env, conn) = connect()?;
    let signature =
        SignatureBuilder::new().param(FunctionParameter::new::<i64>("n").kind(FunctionParameterKind::Named));
    let execute_calls = Arc::new(AtomicUsize::new(0));
    let op = Take {
        execute_calls: execute_calls.clone(),
    };
    register(
        &conn,
        "my_take",
        signature,
        TakeBind,
        OperatorBuilder::new(op).with_init_global(),
        TABLE,
    )?;

    // The input stops after the first chunk instead of running through all of `range(100000)`.
    for (rows, limit, expected, calls) in [(100000, 5, 5, 1), (100000, 5000, 5000, 3), (3, 5, 3, 1)] {
        execute_calls.store(0, Ordering::SeqCst);
        let sql = format!("SELECT count(*) FROM my_take((SELECT range FROM range({rows})), n := {limit})");
        assert_eq!(query_i64(&conn, &sql)?, expected, "{sql}");
        assert_eq!(execute_calls.load(Ordering::SeqCst), calls, "{sql}");
    }
    assert_eq!(
        query_i64(
            &conn,
            "SELECT sum(v) FROM my_take((SELECT range FROM range(100)), n := 10)"
        )?,
        45
    );
    Ok(())
}

#[test]
fn test_user_data_reaches_every_callback_and_is_dropped() -> Result<()> {
    struct Observed {
        calls: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for Observed {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl OperatorCallbacks for Observed {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            _: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            output: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let values = read_input(chunk)?;
            write_rows(output, values.into_iter().map(|value| 2 * value.unwrap()))?;
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    impl OperatorInitGlobalCallbacks for Observed {
        fn init_global(&self, _: &Context, _: OperatorInitGlobalInput<'_, Self>) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    impl OperatorInitLocalCallbacks for Observed {
        fn init_local(&self, _: &Context, _: OperatorInitLocalInput<'_, Self>) -> Result<()> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }

    impl OperatorFinalizeCallbacks for Observed {
        fn finalize(
            &self,
            _: &Context,
            _: OperatorFinalizeInput<'_, Self>,
            _: Option<&mut ()>,
            _: &mut DataChunk<'_>,
        ) -> Result<bool> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(false)
        }
    }

    impl TableOperatorProgressCallbacks for Observed {
        fn progress(&self, _: &Context, _: TableOperatorProgressInput<'_, Self>) -> Result<Option<f64>> {
            Ok(None)
        }
    }

    let calls = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    {
        let (_env, conn) = connect()?;
        let op = Observed {
            calls: calls.clone(),
            drops: drops.clone(),
        };
        let op = OperatorBuilder::new(op)
            .with_init_global()
            .with_init_local()
            .with_finalize();
        // The progress data source shares the operator's user data.
        OperatorTableFunctionBuilder::new("observed", SignatureBuilder::new(), BigintColumn("doubled"), op, TABLE)
            .with_progress()
            .register(&conn)?;
        assert_eq!(drops.load(Ordering::SeqCst), 0);

        assert_eq!(
            query_i64(&conn, "SELECT sum(doubled) FROM observed((SELECT 1::BIGINT))")?,
            2
        );
        assert!(calls.load(Ordering::SeqCst) >= 4);
    }
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn test_input_is_not_writable() -> Result<()> {
    struct WriteInput;

    impl OperatorCallbacks for WriteInput {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            _: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            _: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            let mut vector = chunk.get_vector_at_mut::<i64>(0)?;
            vector.flatten()?;
            vector.writer()?.set(0, &0)?;
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    let (_env, conn) = connect()?;
    let op = OperatorBuilder::new(WriteInput);
    register(
        &conn,
        "write_input",
        SignatureBuilder::new(),
        BigintColumn("v"),
        op,
        TABLE,
    )?;
    let error = query_error(&conn, "SELECT * FROM write_input((SELECT 1::BIGINT))");
    assert!(error.message.contains("vector is not writable"), "{error}");
    Ok(())
}

#[test]
fn test_callback_failures_fail_the_query() -> Result<()> {
    #[derive(Clone, Copy)]
    enum Failure {
        Error,
        Panic,
    }

    impl Failure {
        fn fail<T>(self, what: &str) -> Result<T> {
            match self {
                Failure::Error => Err(Error::invalid_input(format!("{what} refused"))),
                Failure::Panic => panic!("{what} panicked"),
            }
        }
    }

    struct Failing {
        execute: Option<Failure>,
        finalize: Option<Failure>,
    }

    impl OperatorCallbacks for Failing {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            _: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            _: &mut DataChunk<'_>,
            _: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            match self.execute {
                Some(failure) => failure.fail("execute"),
                None => Ok(OperatorResult::NeedMoreInput),
            }
        }
    }

    impl OperatorFinalizeCallbacks for Failing {
        fn finalize(
            &self,
            _: &Context,
            _: OperatorFinalizeInput<'_, Self>,
            _: Option<&mut ()>,
            _: &mut DataChunk<'_>,
        ) -> Result<bool> {
            match self.finalize {
                Some(failure) => failure.fail("finalize"),
                None => Ok(false),
            }
        }
    }

    for (name, execute, finalize, message) in [
        ("execute_error", Some(Failure::Error), None, "execute refused"),
        (
            "execute_panic",
            Some(Failure::Panic),
            None,
            "Panic occurred: execute panicked",
        ),
        ("finalize_error", None, Some(Failure::Error), "finalize refused"),
        (
            "finalize_panic",
            None,
            Some(Failure::Panic),
            "Panic occurred: finalize panicked",
        ),
    ] {
        // A panic invalidates the database, so every case gets its own.
        let (_env, conn) = connect()?;
        let op = OperatorBuilder::new(Failing { execute, finalize }).with_finalize();
        register(&conn, name, SignatureBuilder::new(), BigintColumn("v"), op, TABLE)?;
        let error = query_error(&conn, &format!("SELECT * FROM {name}((SELECT 1::BIGINT))"));
        assert!(error.message.contains(message), "{error}");
    }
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

#[test]
fn test_to_string_describes_the_function_in_plans() -> Result<()> {
    struct Described;

    impl TableBindCallbacks for Described {
        type BindData = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
            BigintColumn("doubled").declare(context, &input)
        }
    }

    impl TableToStringCallbacks for Described {
        fn table_to_string(&self, input: TableToStringInput<'_, Self>) -> Result<()> {
            input.bind_data()?;
            input.set("Factor", "two")
        }
    }

    let (_env, conn) = connect()?;
    OperatorTableFunctionBuilder::new(
        "described",
        SignatureBuilder::new(),
        Described,
        OperatorBuilder::new(Double),
        TABLE,
    )
    .with_to_string()
    .register(&conn)?;

    let plan = query_strings(&conn, "EXPLAIN SELECT * FROM described((SELECT 1::BIGINT))", 1)?.join("\n");
    assert!(plan.contains("Factor") && plan.contains("two"), "{plan}");
    assert_eq!(
        query_i64(&conn, "SELECT sum(doubled) FROM described((SELECT 21::BIGINT))")?,
        42
    );
    Ok(())
}

#[test]
fn test_stats_narrow_the_output_columns() -> Result<()> {
    /// Claims the column holds no NULLs.
    struct NeverNull {
        stats_calls: Arc<AtomicUsize>,
    }

    impl TableBindCallbacks for NeverNull {
        type BindData = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
            BigintColumn("v").declare(context, &input)
        }
    }

    impl TableStatsCallbacks for NeverNull {
        fn stats(&self, _: &Context, input: TableStatsInput<'_, Self>, stats: &mut Stats<'_>) -> Result<()> {
            assert_eq!(input.column_index()?, 0);
            self.stats_calls.fetch_add(1, Ordering::SeqCst);
            stats.set_can_have_null(false)
        }
    }

    /// Produces a NULL for every input row, against what the stats claim.
    struct Nulls;

    impl OperatorCallbacks for Nulls {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            _: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            output: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            let rows = chunk.row_count()?;
            let mut vector = output.get_vector_at_mut::<i64>(0)?;
            vector.set_size(rows)?;
            let mut writer = vector.writer()?;
            for row in 0..rows {
                writer.set_null(row)?;
            }
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    let (_env, conn) = connect()?;
    let stats_calls = Arc::new(AtomicUsize::new(0));
    let bind = NeverNull {
        stats_calls: stats_calls.clone(),
    };
    OperatorTableFunctionBuilder::new(
        "never_null",
        SignatureBuilder::new(),
        bind,
        OperatorBuilder::new(Nulls),
        TABLE,
    )
    .with_stats()
    .register(&conn)?;

    // The rows are NULL, so a folded `IS NULL` shows DuckDB applied the reported stats.
    let rows = query_strings(
        &conn,
        "SELECT (v IS NULL)::VARCHAR FROM never_null((SELECT range FROM range(3)))",
        0,
    )?;
    assert_eq!(rows, ["false"; 3]);
    assert!(stats_calls.load(Ordering::SeqCst) > 0);
    Ok(())
}

#[test]
fn test_set_property() -> Result<()> {
    let (_env, conn) = connect()?;
    OperatorTableFunctionBuilder::new(
        "stable_double",
        SignatureBuilder::new(),
        BigintColumn("doubled"),
        OperatorBuilder::new(Double),
        TABLE,
    )
    .set_property(TableFunctionProperty::Stability(
        FunctionPropertyStability::ConsistentWithinQuery,
    ))
    .register(&conn)?;

    // `duckdb_functions()` reports no stability for table functions, so only check that it still runs.
    assert_eq!(
        query_i64(&conn, "SELECT sum(doubled) FROM stable_double((SELECT 21::BIGINT))")?,
        42
    );
    Ok(())
}

#[test]
fn test_progress_reads_the_operator_global_state() -> Result<()> {
    /// Produces `0..n` for the argument `n`, counting the produced rows in its global state.
    struct Progressing {
        progress_calls: Arc<AtomicUsize>,
        saw_global_state: Arc<AtomicBool>,
    }

    impl OperatorCallbacks for Progressing {
        type BindData = ();
        type GlobalState = (AtomicI64, AtomicI64);
        type LocalState = ();

        fn execute(
            &self,
            _: &Context,
            input: OperatorExecuteInput<'_, Self>,
            _: Option<&mut ()>,
            chunk: &mut DataChunk<'_>,
            output: &mut DataChunk<'_>,
        ) -> Result<OperatorResult> {
            let (total, produced) = input.global_state()?.unwrap();
            total.store(read_input(chunk)?[0].unwrap(), Ordering::SeqCst);
            let start = produced.load(Ordering::SeqCst);
            let end = total.load(Ordering::SeqCst).min(start + output.capacity()? as i64);
            write_rows(output, start..end)?;
            produced.store(end, Ordering::SeqCst);
            if end < total.load(Ordering::SeqCst) {
                return Ok(OperatorResult::HaveMoreOutput);
            }
            Ok(OperatorResult::NeedMoreInput)
        }
    }

    impl OperatorInitGlobalCallbacks for Progressing {
        fn init_global(&self, _: &Context, _: OperatorInitGlobalInput<'_, Self>) -> Result<(AtomicI64, AtomicI64)> {
            Ok((AtomicI64::new(0), AtomicI64::new(0)))
        }
    }

    impl TableOperatorProgressCallbacks for Progressing {
        fn progress(&self, _: &Context, input: TableOperatorProgressInput<'_, Self>) -> Result<Option<f64>> {
            input.bind_data()?;
            self.progress_calls.fetch_add(1, Ordering::SeqCst);
            let Some((total, produced)) = input.global_state()? else {
                return Ok(None);
            };
            self.saw_global_state.store(true, Ordering::SeqCst);
            let total = total.load(Ordering::SeqCst).max(1);
            Ok(Some(produced.load(Ordering::SeqCst) as f64 / total as f64))
        }
    }

    let (_env, conn) = connect()?;
    conn.config()?
        .set_text("enable_progress_bar_print", "false", SettingScope::Session)?;
    conn.config()?
        .set_text("enable_progress_bar", "true", SettingScope::Session)?;

    let progress_calls = Arc::new(AtomicUsize::new(0));
    let saw_global_state = Arc::new(AtomicBool::new(false));
    for (name, input) in [("progressing", ARGUMENTS), ("progressing_table", TABLE)] {
        let op = Progressing {
            progress_calls: progress_calls.clone(),
            saw_global_state: saw_global_state.clone(),
        };
        let signature = match input {
            ARGUMENTS => SignatureBuilder::new().param(FunctionParameter::new::<i64>("n")),
            TABLE => SignatureBuilder::new(),
        };
        OperatorTableFunctionBuilder::new(
            name,
            signature,
            BigintColumn("i"),
            OperatorBuilder::new(op).with_init_global(),
            input,
        )
        .with_progress()
        .register(&conn)?;
    }

    // DuckDB only asks for the progress of a function that runs as a scan, with constant arguments.
    assert_eq!(
        query_i64(&conn, "SELECT sum(i) FROM progressing_table((SELECT 100000::BIGINT))")?,
        99999 * 100000 / 2
    );
    assert_eq!(progress_calls.load(Ordering::SeqCst), 0);

    assert_eq!(
        query_i64(&conn, "SELECT sum(i) FROM progressing(100000)")?,
        99999 * 100000 / 2
    );
    assert!(progress_calls.load(Ordering::SeqCst) > 0, "progress was never called");
    assert!(
        saw_global_state.load(Ordering::SeqCst),
        "progress never saw the global state"
    );
    Ok(())
}
