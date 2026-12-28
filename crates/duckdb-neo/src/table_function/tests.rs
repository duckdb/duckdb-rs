use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use crate::{
    DuckDBType, Parameters, Result, ToValue,
    connection::{Connection, Context, SettingScope},
    data_chunk::DataChunk,
    data_source::{
        ColumnIndex, DataSourceBuilder, DataSourceCallbacks, DataSourceExecInput, DataSourceInitGlobalCallbacks,
        DataSourceInitGlobalInput, DataSourceInitLocalCallbacks, DataSourceInitLocalInput,
        DataSourcePartitionDataCallbacks, DataSourcePartitionDataInput, DataSourceProgressCallbacks,
        DataSourceProgressInput, DataSourceResult,
    },
    enums::{FunctionPropertyStability, TableFunctionProperty, TableFunctionReturnType},
    environment::{Environment, StorageLocation},
    error::Error,
    expression::{ExpressionType, FilterPropagateResult},
    logical_type::LogicalTypeID,
    signature::{FunctionParameter, SignatureBuilder},
    stats::Stats,
    table_function::{
        OrderPreservation, TableBindInput, TableFilterPushdownCallbacks, TableFilterPushdownInput,
        TableFunctionBuilder, TableFunctionCallbacks, TablePartitionInfo, TablePartitioningCallbacks,
        TablePartitioningInput, TableStatsCallbacks, TableStatsInput, TableToStringCallbacks, TableToStringInput,
        TableVirtualColumn,
    },
    types::HugeInt,
    value::{Value, ValueInput},
};

#[test]
fn test_table_function() -> Result<()> {
    struct BindData {
        size: usize,
        accepted_threshold: Mutex<Option<i32>>,
    }

    struct GlobalStateCounter {
        max_rounds: usize,
        count: Mutex<usize>,
    }

    struct MyTableFunction {
        base: i32,
        pushdown_called: Arc<AtomicBool>,
        progress_called: Arc<AtomicBool>,
    }

    impl DataSourceCallbacks for MyTableFunction {
        type BindData = BindData;
        type GlobalState = GlobalStateCounter;
        type LocalState = i32;

        fn exec(
            &self,
            _context: &Context,
            input: DataSourceExecInput<'_, Self>,
            local_state: Option<&mut Self::LocalState>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let bind_data = input.bind_data()?;
            let global_state = input.global_state()?;
            let mut output_vector = output.get_vector_at_mut::<i32>(0)?;

            let global_state = global_state.unwrap();
            let mut count = global_state.count.lock().unwrap();

            if *count >= global_state.max_rounds {
                output_vector.set_size(0)?;
                return Ok(DataSourceResult::Implicit);
            }

            output_vector.set_size(bind_data.size)?;

            let local_offset = local_state.unwrap();
            let user_offset = self.base;
            let threshold = *bind_data.accepted_threshold.lock().unwrap();

            let mut written = 0;
            for i in 0..bind_data.size {
                let item = i as i32 + *local_offset + user_offset;
                if threshold.is_some_and(|threshold| item <= threshold) {
                    continue;
                }
                output_vector.writer()?.set(written, &item)?;
                written += 1;
            }
            output_vector.set_size(written)?;

            *count += 1;

            Ok(DataSourceResult::Implicit)
        }
    }

    impl DataSourceInitGlobalCallbacks for MyTableFunction {
        fn init_global(
            &self,
            context: &Context,
            input: DataSourceInitGlobalInput<'_, Self>,
        ) -> Result<Self::GlobalState> {
            context.config()?;
            input.set_max_threads(NonZeroUsize::new(12).unwrap())?;
            let bind_data = input.bind_data()?;
            assert_eq!(bind_data.size, 10);
            assert_eq!(input.column_count()?, 1);

            Ok(GlobalStateCounter {
                max_rounds: 1_000,
                count: Mutex::new(0),
            })
        }
    }

    impl DataSourceInitLocalCallbacks for MyTableFunction {
        fn init_local(
            &self,
            _context: &Context,
            input: DataSourceInitLocalInput<'_, Self>,
        ) -> Result<Self::LocalState> {
            let bind_data = input.bind_data()?;
            assert_eq!(bind_data.size, 10);
            Ok(100)
        }
    }

    impl DataSourceProgressCallbacks for MyTableFunction {
        fn progress(&self, _context: &Context, input: DataSourceProgressInput<'_, Self>) -> Result<Option<f64>> {
            let bind_data = input.bind_data()?;
            let global_state = input.global_state()?;
            assert_eq!(bind_data.size, 10);
            let global_state = global_state.unwrap();
            let prog = global_state
                .count
                .lock()
                .map(|count| Some(*count as f64 / global_state.max_rounds as f64))
                .map_err(|e| Error::api_error(format!("Failed to acquire lock on global state: {}", e)))?;

            assert!(prog.is_some_and(|fraction| (0.0..=1.0).contains(&fraction)));
            self.progress_called.store(true, Ordering::SeqCst);
            Ok(prog)
        }
    }

    impl TableFunctionCallbacks for MyTableFunction {
        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
            let arguments = input.arguments();
            let arg = arguments.arg(0)?;
            let value = arg.value()?.unwrap();

            assert_eq!(arg.logical_type()?.id()?, LogicalTypeID::Integer);
            assert_eq!(value.dbg_string()?, "10");

            input.add_result_column("out", &i32::logical_type(context)?)?;

            input.set_cardinality(1_000 * 10, true)?;
            input.set_order(OrderPreservation::None)?;

            Ok(BindData {
                size: value.get::<i32>()?.unwrap() as usize,
                accepted_threshold: Mutex::new(None),
            })
        }
    }

    impl TableFilterPushdownCallbacks for MyTableFunction {
        fn pushdown_filter(&self, context: &Context, input: TableFilterPushdownInput<'_, Self>) -> Result<()> {
            let bind_data = input.bind_data()?;
            self.pushdown_called.store(true, Ordering::SeqCst);

            assert_eq!(input.column_count()?, 1);
            assert_eq!(input.column_index(0)?, ColumnIndex::Declared(0));
            assert_eq!(input.filter_count()?, 1);

            let filter = input.filter(0)?;

            assert_eq!(filter.expression_type()?, ExpressionType::CompareGreaterThan);
            assert_eq!(filter.function_name()?, ">");
            assert_eq!(filter.child_count()?, 2);

            let column_ref = filter.child(0)?;
            assert_eq!(column_ref.expression_type()?, ExpressionType::BoundColumnRef);
            assert_eq!(column_ref.reference_index()?, 0);

            let constant = filter.child(1)?;
            assert_eq!(constant.expression_type()?, ExpressionType::ValueConstant);
            assert_eq!(constant.return_type()?, i32::logical_type(context)?);

            let threshold = constant
                .get_constant_value()?
                .get::<i32>()?
                .expect("filter constant must not be NULL");

            *bind_data.accepted_threshold.lock().unwrap() = Some(threshold);

            // We take full responsibility for enforcing this filter in `exec`,
            // so DuckDB does not need to re-check it on our output rows.
            input.accept_pushdown(0)?;

            Ok(())
        }
    }
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    conn.config()?
        .set_text("enable_progress_bar_print", "false", SettingScope::Session)?;
    conn.config()?
        .set_text("enable_progress_bar", "true", SettingScope::Session)?;

    let pushdown_called = Arc::new(AtomicBool::new(false));
    let progress_called = Arc::new(AtomicBool::new(false));

    TableFunctionBuilder::new(
        "my_table_function",
        SignatureBuilder::new().param(FunctionParameter::new::<i32>("offset")),
        DataSourceBuilder::new(MyTableFunction {
            base: 42,
            pushdown_called: pushdown_called.clone(),
            progress_called: progress_called.clone(),
        })
        .with_init_global()
        .with_init_local()
        .with_progress(),
    )
    .with_filter_pushdown()
    .register(&conn)?;

    // Each batch starts at 142; the pushed filter keeps 146..152.
    let mut result = conn.query("SELECT * FROM my_table_function(10) WHERE out > 145", Parameters::None)?;

    let mut row_count = 0;

    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<i32>(0)?.reader()?;

        row_count += reader.len();

        for i in 0..reader.len() {
            let value = reader.get(i)?;

            assert!(value.is_some_and(|v| (146..152).contains(v)));
        }
    }

    assert!(
        pushdown_called.load(Ordering::SeqCst),
        "pushdown_filter was never called"
    );
    assert!(progress_called.load(Ordering::SeqCst), "progress was never called");
    assert_eq!(row_count, 1_000 * (152 - 146));

    Ok(())
}

#[test]
fn test_table_function_partitioning() -> Result<()> {
    const BATCH_COUNT: usize = 8;
    const ROWS_PER_BATCH: usize = 4;

    /// The batch a worker most recently produced, reported back to DuckDB by
    /// `partition_data`. Every batch carries a single distinct `part` value.
    struct ProducedBatch {
        batch_index: usize,
        part: i32,
    }

    struct PartitionedFunction {
        partitioning_calls: Arc<AtomicUsize>,
        partition_data_calls: Arc<AtomicUsize>,
        partition_value_calls: Arc<AtomicUsize>,
        local_init_calls: Arc<AtomicUsize>,
    }

    impl DataSourceCallbacks for PartitionedFunction {
        type BindData = ();
        type GlobalState = AtomicUsize;
        type LocalState = Option<ProducedBatch>;

        fn exec(
            &self,
            _context: &Context,
            input: DataSourceExecInput<'_, Self>,
            local_state: Option<&mut Self::LocalState>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let global_state = input.global_state()?;
            let batch_index = global_state.unwrap().fetch_add(1, Ordering::SeqCst);

            let [parts, values] = output.get_vector_array_mut([0, 1])?;
            let (mut parts, mut values) = (parts.cast::<i32>()?, values.cast::<i32>()?);

            if batch_index >= BATCH_COUNT {
                parts.set_size(0)?;
                return Ok(DataSourceResult::Implicit);
            }

            let part = batch_index as i32;

            parts.set_size(ROWS_PER_BATCH)?;
            values.set_size(ROWS_PER_BATCH)?;

            for row in 0..ROWS_PER_BATCH {
                parts.writer()?.set(row, &part)?;
                values.writer()?.set(row, &(row as i32))?;
            }

            // `partition_data` runs on this thread, right after this batch.
            *local_state.unwrap() = Some(ProducedBatch { batch_index, part });

            Ok(DataSourceResult::Implicit)
        }
    }

    impl DataSourceInitGlobalCallbacks for PartitionedFunction {
        fn init_global(
            &self,
            _context: &Context,
            input: DataSourceInitGlobalInput<'_, Self>,
        ) -> Result<Self::GlobalState> {
            input.set_max_threads(NonZeroUsize::new(4).unwrap())?;
            Ok(AtomicUsize::new(0))
        }
    }

    impl DataSourceInitLocalCallbacks for PartitionedFunction {
        fn init_local(
            &self,
            _context: &Context,
            _input: DataSourceInitLocalInput<'_, Self>,
        ) -> Result<Self::LocalState> {
            self.local_init_calls.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }

    impl TableFunctionCallbacks for PartitionedFunction {
        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
            input.add_result_column("part", &i32::logical_type(context)?)?;
            input.add_result_column("val", &i32::logical_type(context)?)?;
            input.set_order(OrderPreservation::Insertion)?;

            Ok(())
        }
    }

    impl DataSourcePartitionDataCallbacks for PartitionedFunction {
        fn partition_data(
            &self,
            context: &Context,
            input: DataSourcePartitionDataInput<'_, Self>,
            local_state: Option<&mut Self::LocalState>,
        ) -> Result<usize> {
            self.partition_data_calls.fetch_add(1, Ordering::SeqCst);

            // DuckDB only asks when it needs the ordering position, the
            // partitioning column values, or both.
            assert!(input.requires_batch_index()? || input.requires_partition_columns()?);

            let batch = local_state
                .and_then(|state| state.as_ref())
                .expect("partition data is only requested after a batch was produced");

            if input.requires_partition_columns()? {
                self.partition_value_calls.fetch_add(1, Ordering::SeqCst);
                for index in 0..input.partition_column_count()? {
                    // We only ever claim single-value partitions for `part`.
                    assert_eq!(input.partition_column_index(index)?, 0);

                    input.set_partition_value(index, &batch.part.value(context)?)?;
                }
            } else {
                assert_eq!(input.partition_column_count()?, 0);
            }

            Ok(batch.batch_index)
        }
    }

    impl TablePartitioningCallbacks for PartitionedFunction {
        fn partitioning(
            &self,
            _context: &Context,
            input: TablePartitioningInput<'_, Self>,
        ) -> Result<TablePartitionInfo> {
            self.partitioning_calls.fetch_add(1, Ordering::SeqCst);

            let column_count = input.partition_column_count()?;

            // Only the `part` column on its own describes our partitions.
            let single_value = column_count == 1 && input.partition_column_index(0)? == 0;

            Ok(if single_value {
                TablePartitionInfo::SingleValuePartitions
            } else {
                TablePartitionInfo::NotPartitioned
            })
        }
    }

    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    let partitioning_calls = Arc::new(AtomicUsize::new(0));
    let partition_data_calls = Arc::new(AtomicUsize::new(0));
    let partition_value_calls = Arc::new(AtomicUsize::new(0));
    let local_init_calls = Arc::new(AtomicUsize::new(0));
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;

    TableFunctionBuilder::new(
        "partitioned_range",
        SignatureBuilder::new(),
        DataSourceBuilder::new(PartitionedFunction {
            partitioning_calls: partitioning_calls.clone(),
            partition_data_calls: partition_data_calls.clone(),
            partition_value_calls: partition_value_calls.clone(),
            local_init_calls: local_init_calls.clone(),
        })
        .with_init_global()
        .with_init_local(),
    )
    .with_partitioning()
    .register(&conn)?;

    // Grouping on `part` lets the optimizer ask whether our partitions carry a
    // single distinct value for it, which turns the hash aggregate into a
    // partitioned one and makes DuckDB request our partition data.
    let mut result = conn.query(
        "SELECT part, sum(val) FROM partitioned_range() GROUP BY part ORDER BY part",
        Parameters::None,
    )?;

    let mut rows = Vec::new();

    while let Some(chunk) = result.next_chunk()? {
        let parts = chunk.get_vector_at::<i32>(0)?.reader()?;
        let sums = chunk.get_vector_at::<HugeInt>(1)?.reader()?;

        for row in 0..parts.len() {
            rows.push((
                *parts.get(row)?.unwrap(),
                crate::value::from_hugeint(*sums.get(row)?.unwrap()),
            ));
        }
    }

    let expected_sum = (0..ROWS_PER_BATCH).sum::<usize>() as i128;

    assert_eq!(
        rows,
        (0..BATCH_COUNT as i32)
            .map(|part| (part, expected_sum))
            .collect::<Vec<_>>()
    );

    assert!(
        partitioning_calls.load(Ordering::SeqCst) > 0,
        "partitioning was never called"
    );
    assert!(
        partition_data_calls.load(Ordering::SeqCst) > 0,
        "partition_data was never called"
    );
    assert!(
        partition_value_calls.load(Ordering::SeqCst) > 0,
        "partitioning column values were never requested"
    );

    let mut scan = conn.query("SELECT part, val FROM partitioned_range()", Parameters::None)?;
    let mut ordered_rows = Vec::new();
    while let Some(chunk) = scan.next_chunk()? {
        let parts = chunk.get_vector_at::<i32>(0)?.reader()?;
        let values = chunk.get_vector_at::<i32>(1)?.reader()?;
        for row in 0..parts.len() {
            ordered_rows.push((*parts.get(row)?.unwrap(), *values.get(row)?.unwrap()));
        }
    }
    assert_eq!(
        ordered_rows,
        (0..BATCH_COUNT as i32)
            .flat_map(|part| (0..ROWS_PER_BATCH as i32).map(move |value| (part, value)))
            .collect::<Vec<_>>()
    );

    let mut plan = conn.query(
        "EXPLAIN SELECT val, count(*) FROM partitioned_range() GROUP BY val",
        Parameters::None,
    )?;
    let mut plan_rows = 0;
    while let Some(chunk) = plan.next_chunk()? {
        let plans = chunk.get_vector_at::<String>(1)?.reader()?;
        for row in 0..plans.len() {
            let text = plans.get(row)?.expect("EXPLAIN plan is not NULL");
            assert!(!text.contains("Partitioned Aggregate"));
            plan_rows += 1;
        }
    }
    assert!(plan_rows > 0);

    Ok(())
}

#[test]
fn test_table_function_stats_callback() -> Result<()> {
    const ROWS: usize = 3;

    struct NullScan {
        seen_columns: Arc<Mutex<Vec<usize>>>,
    }

    impl DataSourceCallbacks for NullScan {
        type BindData = i32;
        type GlobalState = AtomicBool;
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
            _: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let global_state = input.global_state()?;
            let rows = if global_state.unwrap().swap(true, Ordering::SeqCst) {
                0
            } else {
                ROWS
            };
            for position in 0..input.column_count()? {
                let mut vector = output.get_vector_at_mut::<i32>(position)?;
                vector.set_size(rows)?;
                vector.writer()?.fill_null()?;
            }
            Ok(DataSourceResult::Implicit)
        }
    }

    impl DataSourceInitGlobalCallbacks for NullScan {
        fn init_global(&self, _: &Context, _input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicBool> {
            Ok(AtomicBool::new(false))
        }
    }

    impl TableFunctionCallbacks for NullScan {
        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<i32> {
            let logical_type = i32::logical_type(context)?;
            input.add_result_column("never_null", &logical_type)?;
            input.add_result_column("maybe_null", &logical_type)?;
            Ok(7)
        }
    }

    impl TableStatsCallbacks for NullScan {
        fn stats(
            &self,
            _: &Context,
            input: TableStatsInput<'_, Self>,
            stats: &mut crate::stats::Stats<'_>,
        ) -> Result<()> {
            let bind_data = input.bind_data()?;
            let column_index = input.column_index()?;
            assert_eq!(*bind_data, 7);
            assert!(stats.can_have_null()?);
            assert!(stats.can_have_valid()?);
            if column_index == 0 {
                stats.set_can_have_null(false)?;
            }
            self.seen_columns.lock().unwrap().push(column_index);
            Ok(())
        }
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let seen_columns = Arc::new(Mutex::new(Vec::new()));
    TableFunctionBuilder::new(
        "null_scan",
        SignatureBuilder::new(),
        DataSourceBuilder::new(NullScan {
            seen_columns: seen_columns.clone(),
        })
        .with_init_global(),
    )
    .with_stats()
    .register(&conn)?;

    // Both columns hold only NULLs, so a folded `IS NULL` shows DuckDB applied the reported stats.
    let mut result = conn.query(
        "SELECT never_null IS NULL, maybe_null IS NULL FROM null_scan()",
        Parameters::None,
    )?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let never_null = chunk.get_vector_at::<bool>(0)?.reader()?;
        let maybe_null = chunk.get_vector_at::<bool>(1)?.reader()?;
        for row in 0..never_null.len() {
            rows.push((never_null.get(row)?.copied(), maybe_null.get(row)?.copied()));
        }
    }
    assert_eq!(rows, vec![(Some(false), Some(true)); ROWS]);

    let mut seen_columns = seen_columns.lock().unwrap().clone();
    seen_columns.sort_unstable();
    seen_columns.dedup();
    assert_eq!(seen_columns, [0, 1]);
    Ok(())
}

/// What a [`PlanFunction`] saw while it was planned and scanned.
#[derive(Default)]
struct PlanRecord {
    scan_columns: Mutex<Vec<Vec<ColumnIndex>>>,
    pushdown_columns: Mutex<Vec<ColumnIndex>>,
    filter_outcomes: Mutex<Vec<FilterPropagateResult>>,
    empty_vectors: AtomicUsize,
}

/// Emits 3 rows of `row * 10` for its declared column `x`, and of `row` for `file_row_number`.
#[derive(Default)]
struct PlanFunction {
    fail_to_string: bool,
    /// BIGINT statistics `(min, max, has_null)` to check each offered filter against.
    stats_ranges: Vec<(i64, i64, bool)>,
    record: Arc<PlanRecord>,
}

struct PlanBindData {
    rows: usize,
    label: String,
}

impl DataSourceCallbacks for PlanFunction {
    type BindData = PlanBindData;
    type GlobalState = AtomicBool;
    type LocalState = ();

    fn exec(
        &self,
        _context: &Context,
        input: DataSourceExecInput<'_, Self>,
        _local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        let done = input.global_state()?.unwrap().swap(true, Ordering::SeqCst);
        let rows = if done { 0 } else { input.bind_data()?.rows };
        for position in 0..input.column_count()? {
            let scale = match input.column_index(position)? {
                ColumnIndex::Declared(_) => 10,
                ColumnIndex::Virtual(TableVirtualColumn::FileRowNumber) => 1,
                ColumnIndex::Virtual(TableVirtualColumn::Empty) => {
                    self.record.empty_vectors.fetch_add(1, Ordering::SeqCst);
                    output.get_vector_at_mut::<bool>(position)?.set_size(rows)?;
                    continue;
                }
            };
            let mut vector = output.get_vector_at_mut::<i64>(position)?;
            vector.set_size(rows)?;
            for row in 0..rows {
                vector.writer()?.set(row, &(row as i64 * scale))?;
            }
        }
        Ok(DataSourceResult::Implicit)
    }
}

impl DataSourceInitGlobalCallbacks for PlanFunction {
    fn init_global(&self, _context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState> {
        let columns = (0..input.column_count()?)
            .map(|index| input.column_index(index))
            .collect::<Result<Vec<_>>>()?;
        self.record.scan_columns.lock().unwrap().push(columns);
        Ok(AtomicBool::new(false))
    }
}

impl TableFunctionCallbacks for PlanFunction {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
        input.add_result_column("x", &i64::logical_type(context)?)?;
        // Only a table in-out function has input columns.
        assert_eq!(input.input_column_count()?, 0);
        assert!(input.input_column_type(0).is_err());
        assert!(input.input_column_name(0).is_err());
        Ok(PlanBindData {
            rows: 3,
            label: "the label".into(),
        })
    }
}

impl TableToStringCallbacks for PlanFunction {
    fn table_to_string(&self, input: TableToStringInput<'_, Self>) -> Result<()> {
        if self.fail_to_string {
            return Err(Error::invalid_input("to_string refused"));
        }
        let bind_data = input.bind_data()?;
        input.set("Label", "replaced")?;
        input.set("Rows", &bind_data.rows.to_string())?;
        input.set("Label", &bind_data.label)?;
        assert!(input.set("", "empty key").is_err());
        Ok(())
    }
}

impl TableFilterPushdownCallbacks for PlanFunction {
    fn pushdown_filter(&self, context: &Context, input: TableFilterPushdownInput<'_, Self>) -> Result<()> {
        let columns = (0..input.column_count()?)
            .map(|index| input.column_index(index))
            .collect::<Result<Vec<_>>>()?;
        self.record.pushdown_columns.lock().unwrap().extend(columns);

        let mut outcomes = self.record.filter_outcomes.lock().unwrap();
        for &(min, max, has_null) in &self.stats_ranges {
            let mut stats = Stats::new(context, &i64::logical_type(context)?)?;
            let bounds = Value::create(
                context,
                ValueInput::Struct {
                    names: &["min", "max", "has_null"],
                    children: &[min.value(context)?, max.value(context)?, has_null.value(context)?],
                },
            )?;
            stats.set_value(&bounds)?;
            outcomes.push(input.filter(0)?.check_statistics(context, &stats)?);
        }
        Ok(())
    }
}

fn query_column_strings(conn: &Connection, sql: &str, column: usize) -> Result<Vec<String>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<String>(column)?.reader()?;
        for row in 0..reader.len() {
            rows.push(reader.get(row)?.unwrap_or("NULL").to_owned());
        }
    }
    Ok(rows)
}

#[test]
fn test_table_function_to_string() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    for (name, fail_to_string) in [("described_scan", false), ("failing_description", true)] {
        TableFunctionBuilder::new(
            name,
            SignatureBuilder::new(),
            DataSourceBuilder::new(PlanFunction {
                fail_to_string,
                ..Default::default()
            })
            .with_init_global(),
        )
        .with_to_string()
        .register(&conn)?;
    }

    let plan = query_column_strings(&conn, "EXPLAIN SELECT * FROM described_scan()", 1)?.join("\n");
    let label = plan.find("Label").expect("Label is shown");
    let rows = plan.find("Rows").expect("Rows is shown");
    assert!(
        label < rows,
        "pairs keep the order they were first reported in:\n{plan}"
    );
    assert!(plan.contains("the label"), "{plan}");
    assert!(!plan.contains("replaced"), "{plan}");
    assert!(
        !plan.contains("described_scan"),
        "the reported pairs replace the name:\n{plan}"
    );

    let error = query_column_strings(&conn, "EXPLAIN SELECT * FROM failing_description()", 1).unwrap_err();
    assert!(error.message.contains("to_string refused"), "{error}");
    Ok(())
}

#[test]
fn test_table_function_virtual_column() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let record = Arc::new(PlanRecord::default());
    TableFunctionBuilder::new(
        "virtual_scan",
        SignatureBuilder::new(),
        DataSourceBuilder::new(PlanFunction {
            record: record.clone(),
            ..Default::default()
        })
        .with_init_global(),
    )
    .with_projection_pushdown(true)
    .with_filter_pushdown()
    .add_virtual_column(TableVirtualColumn::FileRowNumber)
    .register(&conn)?;

    // Not one of the result columns: `*` leaves it out, but it is available by name.
    assert_eq!(
        query_column_strings(
            &conn,
            "SELECT column_name FROM (DESCRIBE SELECT * FROM virtual_scan())",
            0
        )?,
        ["x"]
    );
    assert_eq!(
        query_column_strings(
            &conn,
            "SELECT x::VARCHAR, file_row_number::VARCHAR FROM virtual_scan()",
            1
        )?,
        ["0", "1", "2"]
    );
    assert!(record.scan_columns.lock().unwrap().contains(&vec![
        ColumnIndex::Declared(0),
        ColumnIndex::Virtual(TableVirtualColumn::FileRowNumber)
    ]));

    // Filters on the virtual column are offered with its index too.
    assert_eq!(
        query_column_strings(
            &conn,
            "SELECT file_row_number::VARCHAR FROM virtual_scan() WHERE file_row_number > 0",
            0
        )?,
        ["1", "2"]
    );
    assert!(
        record
            .pushdown_columns
            .lock()
            .unwrap()
            .contains(&ColumnIndex::Virtual(TableVirtualColumn::FileRowNumber))
    );
    Ok(())
}

#[test]
fn test_table_function_empty_virtual_column() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let mut records = Vec::new();
    for (name, empty_column) in [("with_empty_column", true), ("without_empty_column", false)] {
        let record = Arc::new(PlanRecord::default());
        let mut builder = TableFunctionBuilder::new(
            name,
            SignatureBuilder::new(),
            DataSourceBuilder::new(PlanFunction {
                record: record.clone(),
                ..Default::default()
            })
            .with_init_global(),
        )
        .with_projection_pushdown(true);
        if empty_column {
            builder = builder.add_virtual_column(TableVirtualColumn::Empty);
        }
        builder.register(&conn)?;
        records.push(record);
    }

    for name in ["with_empty_column", "without_empty_column"] {
        assert_eq!(
            query_column_strings(&conn, &format!("SELECT count(*)::VARCHAR FROM {name}()"), 0)?,
            ["3"]
        );
    }
    // A query reading no column is served by the empty column, or else by the first declared one.
    assert_eq!(
        *records[0].scan_columns.lock().unwrap(),
        [vec![ColumnIndex::Virtual(TableVirtualColumn::Empty)]]
    );
    assert!(records[0].empty_vectors.load(Ordering::SeqCst) > 0);
    assert_eq!(
        *records[1].scan_columns.lock().unwrap(),
        [vec![ColumnIndex::Declared(0)]]
    );

    // Not one of the result columns.
    assert_eq!(
        query_column_strings(&conn, "SELECT x::VARCHAR FROM with_empty_column()", 0)?,
        ["0", "10", "20"]
    );
    assert_eq!(
        query_column_strings(
            &conn,
            "SELECT column_name FROM (DESCRIBE SELECT * FROM with_empty_column())",
            0
        )?,
        ["x"]
    );
    Ok(())
}

#[test]
fn test_table_function_virtual_column_requires_projection_pushdown() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let error = TableFunctionBuilder::new(
        "virtual_without_pushdown",
        SignatureBuilder::new(),
        DataSourceBuilder::new(PlanFunction::default()).with_init_global(),
    )
    .add_virtual_column(TableVirtualColumn::FileRowNumber)
    .register(&conn)
    .unwrap_err();
    assert!(error.message.contains("requires projection pushdown"), "{error}");
    Ok(())
}

#[test]
fn test_table_function_stability_property() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    TableFunctionBuilder::new(
        "stable_scan",
        SignatureBuilder::new(),
        DataSourceBuilder::new(PlanFunction::default()).with_init_global(),
    )
    .set_property(TableFunctionProperty::Stability(
        FunctionPropertyStability::ConsistentWithinQuery,
    ))
    .register(&conn)?;
    assert_eq!(
        query_column_strings(&conn, "SELECT x::VARCHAR FROM stable_scan()", 0)?,
        ["0", "10", "20"]
    );
    Ok(())
}

#[test]
fn test_table_function_return_type_property() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    for (name, return_type) in [
        ("table_scan", TableFunctionReturnType::Table),
        ("set_scan", TableFunctionReturnType::Set),
    ] {
        TableFunctionBuilder::new(
            name,
            SignatureBuilder::new(),
            DataSourceBuilder::new(PlanFunction::default()).with_init_global(),
        )
        .set_property(TableFunctionProperty::ReturnType(return_type))
        .register(&conn)?;
    }

    // The alias of a set-returning call names its single column; otherwise it names the table.
    assert_eq!(
        query_column_strings(&conn, "SELECT t::VARCHAR FROM set_scan() t", 0)?,
        ["0", "10", "20"]
    );
    assert_eq!(
        query_column_strings(&conn, "SELECT t::VARCHAR FROM table_scan() t", 0)?,
        ["{'x': 0}", "{'x': 10}", "{'x': 20}"]
    );
    Ok(())
}

#[test]
fn test_filter_checked_against_stats() -> Result<()> {
    use FilterPropagateResult::*;

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let record = Arc::new(PlanRecord::default());
    TableFunctionBuilder::new(
        "stats_checked",
        SignatureBuilder::new(),
        DataSourceBuilder::new(PlanFunction {
            stats_ranges: vec![
                (0, 3, false),
                (10, 20, false),
                (0, 10, false),
                (0, 3, true),
                (10, 20, true),
            ],
            record: record.clone(),
            ..Default::default()
        })
        .with_init_global(),
    )
    .with_filter_pushdown()
    .register(&conn)?;

    // The filter is not accepted, so DuckDB still applies it to the rows.
    assert_eq!(
        query_column_strings(&conn, "SELECT x::VARCHAR FROM stats_checked() WHERE x > 5", 0)?,
        ["10", "20"]
    );
    // With NULLs possible a comparison only prunes when it is false for every value.
    let outcomes = record.filter_outcomes.lock().unwrap();
    assert_eq!(
        outcomes[..5],
        [
            AlwaysFalse,
            AlwaysTrue,
            NoPruningPossible,
            AlwaysFalse,
            NoPruningPossible
        ]
    );
    Ok(())
}
