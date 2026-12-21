use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering},
};

use crate::{
    Parameters, Result,
    connection::{Connection, Context, SettingScope},
    data_chunk::DataChunk,
    enums::{FunctionPropertyStability, LogicalTypeID, TableFunctionProperty},
    error::DuckDBError,
    operator::{
        OperatorBuilder, OperatorCallbacks, OperatorExecuteInput, OperatorInitGlobalCallbacks, OperatorInitGlobalInput,
        OperatorResult,
        tests::{BigintColumn, Count, CountColumn, Double, connect, query_i64, read_input, register, write_rows},
    },
    signature::{FunctionParameter, SignatureBuilder},
    stats::Stats,
    table_function::{
        OperatorTableFunctionBuilder, TableBindCallbacks, TableBindInput, TableOperatorInput,
        TableOperatorProgressCallbacks, TableOperatorProgressInput, TableStatsCallbacks, TableStatsInput,
        TableToStringCallbacks, TableToStringInput,
    },
    vector::Unknown,
};

use TableOperatorInput::{Arguments as ARGUMENTS, Table as TABLE};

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
