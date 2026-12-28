use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
};

use crate::{
    DuckDBType, Parameters, Result, ToValue,
    connection::{Connection, Context, SettingScope},
    data_chunk::DataChunk,
    enums::{FunctionPropertyStability, TableFunctionProperty, TableFunctionReturnType},
    environment::{Environment, StorageLocation},
    error::Error,
    expression::{ExpressionType, FilterPropagateResult},
    logical_type::LogicalTypeID,
    metrics::QueryMetricsNode,
    signature::{FunctionParameter, SignatureBuilder},
    stats::Stats,
    table_function::{
        ColumnIndex, DataSourceResult, OrderPreservation, ScanMetric, TableBindInput, TableClaimBatchCallbacks,
        TableClaimBatchInput, TableExecInput, TableFilterPushdownCallbacks, TableFilterPushdownInput,
        TableFunctionBuilder, TableFunctionCallbacks, TableInitGlobalInput, TableInitLocalInput, TableMetricsCallbacks,
        TableMetricsInput, TablePartitionDataInput, TablePartitionInfo, TablePartitioningCallbacks,
        TablePartitioningInput, TableProgressInput, TableStatsCallbacks, TableStatsInput, TableToStringCallbacks,
        TableToStringInput, TableVirtualColumn,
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

    impl TableFunctionCallbacks for MyTableFunction {
        type BindData = BindData;
        type GlobalState = GlobalStateCounter;
        type LocalState = i32;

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

        fn init_global_state(
            &self,
            _context: &Context,
            input: TableInitGlobalInput<'_, Self>,
        ) -> Result<Option<Self::GlobalState>> {
            let bind_data = input.bind_data()?;
            assert_eq!(bind_data.size, 10);
            assert_eq!(input.column_count()?, 1);

            Ok(Some(GlobalStateCounter {
                max_rounds: 1_000,
                count: Mutex::new(0),
            }))
        }

        fn max_threads(
            &self,
            context: &Context,
            input: TableInitGlobalInput<'_, Self>,
            global_state: Option<&Self::GlobalState>,
        ) -> Result<Option<NonZeroUsize>> {
            let bind_data = input.bind_data()?;
            assert_eq!(bind_data.size, 10);
            assert_eq!(global_state.map(|state| state.max_rounds), Some(1_000));
            assert_eq!(input.column_count()?, 1);
            context.config()?;
            Ok(NonZeroUsize::new(12))
        }

        fn init_local_state(
            &self,
            _context: &Context,
            input: TableInitLocalInput<'_, Self>,
        ) -> Result<Option<Self::LocalState>> {
            let bind_data = input.bind_data()?;
            assert_eq!(bind_data.size, 10);
            Ok(Some(100))
        }

        fn progress(&self, _context: &Context, input: TableProgressInput<'_, Self>) -> Result<Option<f64>> {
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

        fn exec(
            &self,
            _context: &Context,
            input: TableExecInput<'_, Self>,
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
        MyTableFunction {
            base: 42,
            pushdown_called: pushdown_called.clone(),
            progress_called: progress_called.clone(),
        },
    )
    .with_filter_pushdown()
    .with_progress()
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

    impl TableFunctionCallbacks for PartitionedFunction {
        type BindData = ();
        type GlobalState = AtomicUsize;
        type LocalState = Option<ProducedBatch>;

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
            input.add_result_column("part", &i32::logical_type(context)?)?;
            input.add_result_column("val", &i32::logical_type(context)?)?;
            input.set_order(OrderPreservation::Insertion)?;

            Ok(())
        }

        fn init_global_state(
            &self,
            _context: &Context,
            _input: TableInitGlobalInput<'_, Self>,
        ) -> Result<Option<Self::GlobalState>> {
            Ok(Some(AtomicUsize::new(0)))
        }

        fn max_threads(
            &self,
            _context: &Context,
            _input: TableInitGlobalInput<'_, Self>,
            _global_state: Option<&Self::GlobalState>,
        ) -> Result<Option<NonZeroUsize>> {
            Ok(NonZeroUsize::new(4))
        }

        fn init_local_state(
            &self,
            _context: &Context,
            _input: TableInitLocalInput<'_, Self>,
        ) -> Result<Option<Self::LocalState>> {
            self.local_init_calls.fetch_add(1, Ordering::SeqCst);
            Ok(Some(None))
        }

        fn exec(
            &self,
            _context: &Context,
            input: TableExecInput<'_, Self>,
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

        fn partition_data(
            &self,
            context: &Context,
            input: TablePartitionDataInput<'_, Self>,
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
        PartitionedFunction {
            partitioning_calls: partitioning_calls.clone(),
            partition_data_calls: partition_data_calls.clone(),
            partition_value_calls: partition_value_calls.clone(),
            local_init_calls: local_init_calls.clone(),
        },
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

#[derive(Default)]
struct TableLifecycleCounter {
    created: AtomicUsize,
    dropped: AtomicUsize,
}

struct TableLifecycleToken(Arc<TableLifecycleCounter>);

impl TableLifecycleToken {
    fn new(counter: &Arc<TableLifecycleCounter>) -> Self {
        counter.created.fetch_add(1, Ordering::SeqCst);
        Self(counter.clone())
    }
}

impl Drop for TableLifecycleToken {
    fn drop(&mut self) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct ProjectionBindData {
    rows: usize,
    cursor: AtomicUsize,
    _lifetime: TableLifecycleToken,
}

struct ProjectionScan {
    states: bool,
    max_threads: Result<Option<NonZeroUsize>>,
    counters: [Arc<TableLifecycleCounter>; 4],
    mappings: Arc<Mutex<Vec<Vec<usize>>>>,
    _lifetime: TableLifecycleToken,
}

impl TableFunctionCallbacks for ProjectionScan {
    type BindData = ProjectionBindData;
    type GlobalState = TableLifecycleToken;
    type LocalState = TableLifecycleToken;

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
        let arguments = input.arguments();
        let rows = arguments.arg(0)?.resolved_value::<i32>()?.flatten().unwrap_or(0);

        let logical_type = i32::logical_type(context)?;
        input.add_result_column("first", &logical_type)?;
        input.add_result_column("second", &logical_type)?;
        Ok(ProjectionBindData {
            rows: rows as usize,
            cursor: AtomicUsize::new(0),
            _lifetime: TableLifecycleToken::new(&self.counters[1]),
        })
    }

    fn init_global_state(
        &self,
        _context: &Context,
        input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        let mapping = (0..input.column_count()?)
            .map(|index| Ok(input.column_index(index)?.declared().expect("no virtual columns")))
            .collect::<Result<Vec<_>>>()?;
        assert!(input.column_index(input.column_count()?).is_err());
        self.mappings.lock().unwrap().push(mapping);
        Ok(self.states.then(|| TableLifecycleToken::new(&self.counters[2])))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
        global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<NonZeroUsize>> {
        assert_eq!(global_state.is_some(), self.states);
        self.max_threads.clone()
    }

    fn init_local_state(
        &self,
        _context: &Context,
        input: TableInitLocalInput<'_, Self>,
    ) -> Result<Option<Self::LocalState>> {
        let global_state = input.global_state()?;
        assert_eq!(global_state.is_some(), self.states);
        assert!(input.column_count()? > 0);
        Ok(self.states.then(|| TableLifecycleToken::new(&self.counters[3])))
    }

    fn exec(
        &self,
        _context: &Context,
        input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        let bind_data = input.bind_data()?;
        let global_state = input.global_state()?;
        assert_eq!(global_state.is_some(), self.states);
        assert_eq!(local_state.is_some(), self.states);
        let start = bind_data.cursor.fetch_add(1_000, Ordering::SeqCst);
        let size = bind_data.rows.saturating_sub(start).min(1_000);
        for position in 0..input.column_count()? {
            let declared = input.column_index(position)?.declared().expect("no virtual columns");
            let mut vector = output.get_vector_at_mut::<i32>(position)?;
            vector.set_size(size)?;
            for row in 0..size {
                vector.writer()?.set(row, &((start + row + declared * 10_000) as i32))?;
            }
        }
        assert!(input.column_index(input.column_count()?).is_err());
        Ok(DataSourceResult::Implicit)
    }
}

#[test]
fn test_table_function_projection_lifecycle() -> Result<()> {
    for states in [false, true] {
        let counters = std::array::from_fn(|_| Arc::new(TableLifecycleCounter::default()));
        let mappings = Arc::new(Mutex::new(Vec::new()));
        {
            let env = Environment::new()?;
            let instance = env.open(StorageLocation::InMemory)?;
            let conn = instance.connect()?;
            TableFunctionBuilder::new(
                "projection_scan",
                SignatureBuilder::new().param(FunctionParameter::new::<i32>("rows")),
                ProjectionScan {
                    states,
                    max_threads: Ok(None),
                    counters: counters.clone(),
                    mappings: mappings.clone(),
                    _lifetime: TableLifecycleToken::new(&counters[0]),
                },
            )
            .with_projection_pushdown(true)
            .register(&conn)?;

            let mut result = conn.query("SELECT second FROM projection_scan(5000)", Parameters::None)?;
            let mut rows = Vec::new();
            while let Some(chunk) = result.next_chunk()? {
                let reader = chunk.get_vector_at::<i32>(0)?.reader()?;
                for row in 0..reader.len() {
                    rows.push(reader.get(row)?.copied());
                }
            }
            assert_eq!(rows, (10_000..15_000).map(Some).collect::<Vec<_>>());
            assert!(mappings.lock().unwrap().contains(&vec![1]));

            let mut count = conn.query("SELECT count(*) FROM projection_scan(5000)", Parameters::None)?;
            let chunk = count.next_chunk()?.expect("count returns one row");
            assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&5_000));
            assert!(count.next_chunk()?.is_none());
            assert!(mappings.lock().unwrap().contains(&vec![0]));

            let mut empty = conn.query("SELECT * FROM projection_scan(NULL)", Parameters::None)?;
            assert!(empty.next_chunk()?.is_none());
        }
        for (index, counter) in counters.iter().enumerate() {
            let created = counter.created.load(Ordering::SeqCst);
            assert_eq!(created, counter.dropped.load(Ordering::SeqCst));
            assert_eq!(created > 0, index < 2 || states);
        }
    }
    Ok(())
}

#[test]
fn test_table_function_max_threads_error() -> Result<()> {
    let counters = std::array::from_fn(|_| Arc::new(TableLifecycleCounter::default()));
    {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        TableFunctionBuilder::new(
            "max_threads_error",
            SignatureBuilder::new().param(FunctionParameter::new::<i32>("rows")),
            ProjectionScan {
                states: true,
                max_threads: Err(Error::invalid_input("max threads unavailable")),
                counters: counters.clone(),
                mappings: Arc::new(Mutex::new(Vec::new())),
                _lifetime: TableLifecycleToken::new(&counters[0]),
            },
        )
        .register(&conn)?;
        let error = conn
            .query("SELECT * FROM max_threads_error(1)", Parameters::None)
            .and_then(|mut result| result.drain())
            .expect_err("max_threads error must fail the scan");
        assert!(error.message.contains("max threads unavailable"), "{error}");
    }
    for counter in &counters {
        assert_eq!(
            counter.created.load(Ordering::SeqCst),
            counter.dropped.load(Ordering::SeqCst)
        );
    }
    assert!(counters[2].created.load(Ordering::SeqCst) > 0);
    Ok(())
}

const CLAIM_BATCH_ROWS: usize = 1_000;

#[derive(Default)]
struct BatchedRange {
    claimed: Arc<AtomicUsize>,
    exec_calls: Arc<AtomicUsize>,
}

impl TableFunctionCallbacks for BatchedRange {
    type BindData = (usize, Option<usize>);
    type GlobalState = AtomicUsize;
    type LocalState = Option<std::ops::Range<usize>>;

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
        let arguments = input.arguments();
        let argument = |index: usize| -> Result<Option<usize>> {
            let value = arguments.arg(index)?.resolved_value::<i32>()?;
            Ok(value.flatten().map(|x| x as usize))
        };
        input.add_result_column("i", &i64::logical_type(context)?)?;
        Ok((argument(0)?.unwrap(), argument(1)?))
    }

    fn init_global_state(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        Ok(Some(AtomicUsize::new(0)))
    }

    fn max_threads(
        &self,
        _context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
        _global_state: Option<&Self::GlobalState>,
    ) -> Result<Option<NonZeroUsize>> {
        Ok(NonZeroUsize::new(4))
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> Result<Option<Self::LocalState>> {
        Ok(Some(None))
    }

    fn exec(
        &self,
        _context: &Context,
        _input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        self.exec_calls.fetch_add(1, Ordering::SeqCst);
        // An empty output chunk signals that the next batch can be claimed.
        let Some(batch) = local_state.unwrap().take() else {
            return Ok(DataSourceResult::Implicit);
        };
        assert!(batch.len() <= output.capacity()?);

        let mut vector = output.get_vector_at_mut::<i64>(0)?;
        vector.set_size(batch.len())?;
        for (row, value) in batch.enumerate() {
            vector.writer()?.set(row, &(value as i64))?;
        }
        Ok(DataSourceResult::Implicit)
    }
}

impl TableClaimBatchCallbacks for BatchedRange {
    fn claim_batch(
        &self,
        _context: &Context,
        input: TableClaimBatchInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
    ) -> Result<bool> {
        let &(rows, fail_at) = input.bind_data()?;
        let global_state = input.global_state()?;
        let batch = global_state.unwrap().fetch_add(1, Ordering::SeqCst);
        if fail_at == Some(batch) {
            return Err(Error::invalid_input(format!("cannot claim batch {batch}")));
        }
        let start = batch * CLAIM_BATCH_ROWS;
        if start >= rows {
            return Ok(false);
        }

        self.claimed.fetch_add(1, Ordering::SeqCst);
        *local_state.unwrap() = Some(start..(start + CLAIM_BATCH_ROWS).min(rows));
        Ok(true)
    }
}

#[test]
fn test_table_function_claim_batch() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;

    let reader = BatchedRange::default();
    let (claimed, exec_calls) = (reader.claimed.clone(), reader.exec_calls.clone());
    TableFunctionBuilder::new(
        "batched_range",
        SignatureBuilder::new()
            .param(FunctionParameter::new::<i32>("rows"))
            .param(FunctionParameter::new::<i32>("fail_at")),
        reader,
    )
    .with_claim_batch()
    .register(&conn)?;

    let mut result = conn.query("SELECT i FROM batched_range(10500, NULL)", Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<i64>(0)?.reader()?;
        for row in 0..reader.len() {
            rows.push(*reader.get(row)?.unwrap());
        }
    }
    drop(result);
    rows.sort_unstable();
    assert_eq!(rows, (0..10_500).collect::<Vec<_>>());
    // Each batch needs one exec call for its rows and one empty call to mark its end.
    assert_eq!(claimed.swap(0, Ordering::SeqCst), 11);
    assert_eq!(exec_calls.swap(0, Ordering::SeqCst), 2 * 11);

    // If no batch is available, the scan ends without calling exec.
    let mut result = conn.query("SELECT i FROM batched_range(0, NULL)", Parameters::None)?;
    assert!(result.next_chunk()?.is_none());
    drop(result);
    assert_eq!(claimed.load(Ordering::SeqCst), 0);
    assert_eq!(exec_calls.load(Ordering::SeqCst), 0);

    let error = conn
        .execute("SELECT count(*) FROM batched_range(10500, 3)", Parameters::None)
        .unwrap_err();
    assert!(error.message.contains("cannot claim batch 3"), "{error}");
    Ok(())
}

#[test]
fn test_table_function_list_output_child_starts_empty() -> Result<()> {
    use crate::types::List;

    #[derive(Default)]
    struct Pairs(Arc<Mutex<Vec<(usize, usize)>>>);

    impl TableFunctionCallbacks for Pairs {
        type BindData = ();
        type GlobalState = AtomicUsize;
        type LocalState = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
            input.add_result_column("l", &List::<i32>::logical_type(context)?)?;
            Ok(())
        }

        fn init_global_state(
            &self,
            _: &Context,
            _input: TableInitGlobalInput<'_, Self>,
        ) -> Result<Option<AtomicUsize>> {
            Ok(Some(AtomicUsize::new(0)))
        }

        fn max_threads(
            &self,
            _: &Context,
            _input: TableInitGlobalInput<'_, Self>,
            _: Option<&AtomicUsize>,
        ) -> Result<Option<NonZeroUsize>> {
            Ok(NonZeroUsize::new(1))
        }

        fn exec(
            &self,
            _: &Context,
            input: TableExecInput<'_, Self>,
            _: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let global_state = input.global_state()?;
            let call = global_state.unwrap().fetch_add(1, Ordering::SeqCst);
            let mut vector = output.get_vector_at_mut::<List<i32>>(0)?;
            let child_len = vector.children().unwrap().get_untyped_vector_at(0)?.len();
            let rows = if call < 3 { 2048 } else { 0 };
            vector.set_size(rows)?;
            vector.set_child_size(2 * rows)?;
            let mut writer = vector.list_writer()?;
            self.0.lock().unwrap().push((child_len, writer.child_offset()));
            for row in 0..rows {
                let value = (call * 2048 + row) as i32;
                writer.set_elements(row, [Some(&value), Some(&value)])?;
            }
            Ok(DataSourceResult::Implicit)
        }
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let pairs = Pairs::default();
    let entries = pairs.0.clone();
    TableFunctionBuilder::new("pairs", SignatureBuilder::new(), pairs).register(&conn)?;
    let mut result = conn.query("SELECT sum(list_sum(l))::BIGINT FROM pairs()", Parameters::None)?;
    let chunk = result.next_chunk()?.unwrap();
    let expected = 2 * (0..3 * 2048_i64).sum::<i64>();
    assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&expected));
    let entries = entries.lock().unwrap().clone();
    assert!(entries.iter().all(|&entry| entry == (0, 0)), "{entries:?}");
    Ok(())
}

#[test]
fn test_table_function_bind_data_chunk_and_swapped_output() -> Result<()> {
    struct CachedRows;

    impl TableFunctionCallbacks for CachedRows {
        type BindData = Mutex<DataChunk<'static>>;
        type GlobalState = AtomicBool;
        type LocalState = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
            input.add_result_column("v", &i32::logical_type(context)?)?;
            let mut rows = DataChunk::create(context, [i32::logical_type(context)?], true)?;
            let mut vector = rows.get_vector_at_mut::<i32>(0)?;
            vector.set_size(3)?;
            for row in 0..3 {
                vector.writer()?.set(row, &(row as i32 + 1))?;
            }
            Ok(Mutex::new(rows))
        }

        fn init_global_state(&self, _: &Context, _input: TableInitGlobalInput<'_, Self>) -> Result<Option<AtomicBool>> {
            Ok(Some(AtomicBool::new(false)))
        }

        fn max_threads(
            &self,
            _: &Context,
            _input: TableInitGlobalInput<'_, Self>,
            _: Option<&AtomicBool>,
        ) -> Result<Option<NonZeroUsize>> {
            Ok(NonZeroUsize::new(1))
        }

        fn exec(
            &self,
            context: &Context,
            input: TableExecInput<'_, Self>,
            _: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let bind_data = input.bind_data()?;
            let global_state = input.global_state()?;
            if global_state.unwrap().swap(true, Ordering::SeqCst) {
                return Ok(DataSourceResult::Implicit);
            }
            // DuckDB keeps reading the chunk it lent, wherever its view was swapped to.
            let mut lent = DataChunk::create(context, [i32::logical_type(context)?], true)?;
            std::mem::swap(output, &mut lent);
            output.get_vector_at_mut::<i32>(0)?.set_size(1)?;

            let rows = bind_data.lock().unwrap();
            let source = rows.get_vector_at::<i32>(0)?.reader()?;
            let mut target = lent.get_vector_at_mut::<i32>(0)?;
            target.set_size(source.len())?;
            for row in 0..source.len() {
                target.writer()?.set_option(row, source.get(row)?)?;
            }
            Ok(DataSourceResult::Implicit)
        }
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    TableFunctionBuilder::new("cached_rows", SignatureBuilder::new(), CachedRows).register(&conn)?;
    let mut result = conn.query(
        "SELECT list(v ORDER BY v)::VARCHAR FROM cached_rows()",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.unwrap();
    assert_eq!(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?, Some("[1, 2, 3]"));
    Ok(())
}

#[test]
fn test_table_function_stats_callback() -> Result<()> {
    const ROWS: usize = 3;

    struct NullScan {
        seen_columns: Arc<Mutex<Vec<usize>>>,
    }

    impl TableFunctionCallbacks for NullScan {
        type BindData = i32;
        type GlobalState = AtomicBool;
        type LocalState = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<i32> {
            let logical_type = i32::logical_type(context)?;
            input.add_result_column("never_null", &logical_type)?;
            input.add_result_column("maybe_null", &logical_type)?;
            Ok(7)
        }

        fn init_global_state(&self, _: &Context, _input: TableInitGlobalInput<'_, Self>) -> Result<Option<AtomicBool>> {
            Ok(Some(AtomicBool::new(false)))
        }

        fn exec(
            &self,
            _: &Context,
            input: TableExecInput<'_, Self>,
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
        NullScan {
            seen_columns: seen_columns.clone(),
        },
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

#[test]
fn test_table_function_metrics_callback() -> Result<()> {
    const ROWS: usize = 10_000;
    const ROW_GROUP_SIZE: usize = 1_000;

    #[derive(Default)]
    struct ScanCounters {
        next_row: AtomicUsize,
        rows: AtomicU64,
        row_groups: AtomicU64,
        bytes: AtomicU64,
    }

    struct MetricScan {
        reports: Arc<AtomicUsize>,
    }

    impl TableFunctionCallbacks for MetricScan {
        type BindData = usize;
        type GlobalState = ScanCounters;
        type LocalState = ();

        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<usize> {
            input.add_result_column("i", &i64::logical_type(context)?)?;
            Ok(input.arguments().arg(0)?.resolved_value::<i32>()?.flatten().unwrap() as usize)
        }

        fn init_global_state(&self, _: &Context, _: TableInitGlobalInput<'_, Self>) -> Result<Option<ScanCounters>> {
            Ok(Some(ScanCounters::default()))
        }

        fn max_threads(
            &self,
            _: &Context,
            _: TableInitGlobalInput<'_, Self>,
            _: Option<&ScanCounters>,
        ) -> Result<Option<NonZeroUsize>> {
            Ok(NonZeroUsize::new(4))
        }

        fn exec(
            &self,
            _: &Context,
            input: TableExecInput<'_, Self>,
            _: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<DataSourceResult> {
            let rows = *input.bind_data()?;
            let counters = input.global_state()?.unwrap();
            let start = counters.next_row.fetch_add(ROW_GROUP_SIZE, Ordering::SeqCst);
            let count = rows.saturating_sub(start).min(ROW_GROUP_SIZE);
            let mut vector = output.get_vector_at_mut::<i64>(0)?;
            vector.set_size(count)?;
            for row in 0..count {
                vector.writer()?.set(row, &((start + row) as i64))?;
            }
            if count > 0 {
                counters.rows.fetch_add(count as u64, Ordering::SeqCst);
                counters.row_groups.fetch_add(1, Ordering::SeqCst);
                counters
                    .bytes
                    .fetch_add((count * size_of::<i64>()) as u64, Ordering::SeqCst);
            }
            Ok(DataSourceResult::Implicit)
        }
    }

    impl TableMetricsCallbacks for MetricScan {
        fn metrics(&self, _: &Context, input: TableMetricsInput<'_, Self>) -> Result<()> {
            self.reports.fetch_add(1, Ordering::SeqCst);
            let rows = *input.bind_data()?;
            let Some(counters) = input.global_state()? else {
                return Ok(());
            };
            input.set_metric(ScanMetric::RowsScanned, counters.rows.swap(0, Ordering::SeqCst))?;
            input.set_metric(
                ScanMetric::RowGroupsScanned,
                counters.row_groups.swap(0, Ordering::SeqCst),
            )?;
            input.set_metric(ScanMetric::TotalRowGroupsToScan, rows.div_ceil(ROW_GROUP_SIZE) as u64)?;
            input.set_metric(ScanMetric::BytesScanned, counters.bytes.swap(0, Ordering::SeqCst))
        }
    }

    fn find_operator<'a>(node: QueryMetricsNode<'a>, name: &str) -> Result<Option<QueryMetricsNode<'a>>> {
        for index in 0..node.child_count()? {
            let child = node.child(index)?;
            if child.name()? == name {
                return Ok(Some(child));
            }
            if let Some(found) = find_operator(child, name)? {
                return Ok(Some(found));
            }
        }
        Ok(None)
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;
    let reports = Arc::new(AtomicUsize::new(0));
    TableFunctionBuilder::new(
        "metric_scan",
        SignatureBuilder::new().param(FunctionParameter::new::<i32>("rows")),
        MetricScan {
            reports: reports.clone(),
        },
    )
    .with_metrics()
    .register(&conn)?;

    let metrics = [
        ScanMetric::RowsScanned,
        ScanMetric::RowGroupsScanned,
        ScanMetric::TotalRowGroupsToScan,
        ScanMetric::BytesScanned,
    ];
    let tracked = metrics.map(|metric| format!("'{}'", metric.name())).join(", ");
    conn.execute(format!("SET tracked_metrics = [{tracked}]").as_str(), Parameters::None)?;
    conn.config()?
        .set_text("enable_profiling", "no_output", SettingScope::Session)?;
    conn.set_profiling(true)?;

    let mut result = conn.query(
        format!("SELECT count(*) FROM metric_scan({ROWS})").as_str(),
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.unwrap();
    assert_eq!(
        chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.copied(),
        Some(ROWS as i64)
    );
    drop(chunk);
    drop(result);
    assert!(reports.load(Ordering::SeqCst) > 0);

    let query_metrics = conn.query_metrics()?;
    let scan = find_operator(query_metrics.root()?, "TABLE_SCAN")?.expect("TABLE_SCAN node");
    let reported = metrics.map(|metric| {
        scan.get_by_name(metric.name())
            .unwrap()
            .unwrap_or_else(|| panic!("{} missing", metric.name()))
            .get::<u64>()
            .unwrap()
            .unwrap()
    });
    let row_groups = ROWS.div_ceil(ROW_GROUP_SIZE) as u64;
    assert_eq!(
        reported,
        [ROWS as u64, row_groups, row_groups, (ROWS * size_of::<i64>()) as u64]
    );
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

impl TableFunctionCallbacks for PlanFunction {
    type BindData = PlanBindData;
    type GlobalState = AtomicBool;
    type LocalState = ();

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

    fn init_global_state(
        &self,
        _context: &Context,
        input: TableInitGlobalInput<'_, Self>,
    ) -> Result<Option<Self::GlobalState>> {
        let columns = (0..input.column_count()?)
            .map(|index| input.column_index(index))
            .collect::<Result<Vec<_>>>()?;
        self.record.scan_columns.lock().unwrap().push(columns);
        Ok(Some(AtomicBool::new(false)))
    }

    fn exec(
        &self,
        _context: &Context,
        input: TableExecInput<'_, Self>,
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
            PlanFunction {
                fail_to_string,
                ..Default::default()
            },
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
        PlanFunction {
            record: record.clone(),
            ..Default::default()
        },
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
            PlanFunction {
                record: record.clone(),
                ..Default::default()
            },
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
        PlanFunction::default(),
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
    TableFunctionBuilder::new("stable_scan", SignatureBuilder::new(), PlanFunction::default())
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
        TableFunctionBuilder::new(name, SignatureBuilder::new(), PlanFunction::default())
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
fn test_column_index_from_raw() -> Result<()> {
    assert_eq!(ColumnIndex::from_raw(3)?, ColumnIndex::Declared(3));
    assert_eq!(ColumnIndex::from_raw(3)?.declared(), Some(3));
    let file_row_number = ColumnIndex::from_raw(1 << 63)?;
    assert_eq!(file_row_number, ColumnIndex::Virtual(TableVirtualColumn::FileRowNumber));
    assert_eq!(file_row_number.declared(), None);
    assert_eq!(
        ColumnIndex::from_raw((1 << 63) + 1)?,
        ColumnIndex::Virtual(TableVirtualColumn::Empty)
    );
    assert!(ColumnIndex::from_raw((1 << 63) + 2).is_err());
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
        PlanFunction {
            stats_ranges: vec![
                (0, 3, false),
                (10, 20, false),
                (0, 10, false),
                (0, 3, true),
                (10, 20, true),
            ],
            record: record.clone(),
            ..Default::default()
        },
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

/// Produces 3000 rows of `(i INTEGER, s VARCHAR)`, writing only the columns a scan requests.
struct ProjectedTypes;

impl TableFunctionCallbacks for ProjectedTypes {
    type BindData = ();
    type LocalState = usize;
    type GlobalState = ();

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
        input.add_result_column("i", &i32::logical_type(context)?)?;
        input.add_result_column("s", &String::logical_type(context)?)
    }

    fn init_local_state(&self, _context: &Context, _input: TableInitLocalInput<'_, Self>) -> Result<Option<usize>> {
        Ok(Some(0))
    }

    fn exec(
        &self,
        _context: &Context,
        input: TableExecInput<'_, Self>,
        batches: Option<&mut usize>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        let batches = batches.expect("local state must be set");
        let rows = if *batches < 3 { 1000 } else { 0 };
        *batches += 1;
        for index in 0..input.column_count()? {
            if input.column_index(index)? == ColumnIndex::Declared(0) {
                assert!(output.get_vector_at_mut::<String>(index).is_err());
                let mut vector = output.get_vector_at_mut::<i32>(index)?;
                vector.set_size(rows)?;
                let mut writer = vector.writer()?;
                for row in 0..rows {
                    writer.set(row, &(row as i32))?;
                }
            } else {
                assert!(output.get_vector_at_mut::<i32>(index).is_err());
                let mut vector = output.get_vector_at_mut::<String>(index)?;
                vector.set_size(rows)?;
                let mut writer = vector.writer()?;
                for row in 0..rows {
                    writer.set(row, "x")?;
                }
            }
        }
        Ok(DataSourceResult::Implicit)
    }
}

#[test]
fn test_cached_column_types_follow_the_projection() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    TableFunctionBuilder::new("projected_types", SignatureBuilder::new(), ProjectedTypes)
        .with_projection_pushdown(true)
        .register(&conn)?;

    // Four scans of one bound call, each requesting other columns.
    let mut result = conn.query(
        "WITH t AS NOT MATERIALIZED (SELECT * FROM projected_types()) \
         SELECT (SELECT sum(i)::BIGINT FROM t), (SELECT sum(length(s))::BIGINT FROM t), \
                (SELECT count(*)::BIGINT FROM t), (SELECT count(s || i)::BIGINT FROM t)",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.expect("one row");
    let values = (0..4)
        .map(|column| Ok(*chunk.get_vector_at::<i64>(column)?.reader()?.get(0)?.unwrap()))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(values, [3 * 999 * 1000 / 2, 3000, 3000, 3000]);
    Ok(())
}

/// What a [`TaskScan`] blocks on before each row.
#[derive(Clone, Copy)]
enum ScanTask {
    Nothing,
    ComputeRow,
    Fail,
    /// Added without returning [`DataSourceResult::Blocked`].
    Undeclared,
}

struct TaskScan {
    task: ScanTask,
    execs: Arc<AtomicUsize>,
    /// Cloned into every task, to tell whether DuckDB dropped them.
    token: Arc<()>,
}

#[derive(Default)]
struct TaskScanState {
    next: AtomicUsize,
    blocked: AtomicBool,
    computed: AtomicUsize,
}

impl TableFunctionCallbacks for TaskScan {
    type BindData = usize;
    type GlobalState = TaskScanState;
    type LocalState = ();

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<usize> {
        input.add_result_column("i", &i64::logical_type(context)?)?;
        Ok(3)
    }

    fn init_global_state(&self, _: &Context, _: TableInitGlobalInput<'_, Self>) -> Result<Option<TaskScanState>> {
        Ok(Some(TaskScanState::default()))
    }

    fn exec(
        &self,
        _: &Context,
        input: TableExecInput<'_, Self>,
        _: Option<&mut ()>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        self.execs.fetch_add(1, Ordering::SeqCst);
        let rows = input.bind_data()?;
        let state = input.global_state()?.unwrap();
        let row = state.next.load(Ordering::SeqCst);
        if row == *rows {
            return Ok(DataSourceResult::Finished);
        }

        if !state.blocked.fetch_xor(true, Ordering::SeqCst) {
            let token = self.token.clone();
            match self.task {
                ScanTask::Nothing | ScanTask::Undeclared => input.add_task(move || {
                    drop(token);
                    Ok(())
                })?,
                ScanTask::ComputeRow => input.add_task(move || {
                    let _token = token;
                    state.computed.store(row * 10 + rows, Ordering::SeqCst);
                    Ok(())
                })?,
                ScanTask::Fail => input.add_task(move || {
                    let _token = token;
                    Err(Error::invalid_input("the task failed"))
                })?,
            }
            return Ok(match self.task {
                ScanTask::Undeclared => DataSourceResult::Implicit,
                _ => DataSourceResult::Blocked,
            });
        }

        let value = match self.task {
            ScanTask::ComputeRow => state.computed.swap(0, Ordering::SeqCst),
            _ => row,
        };
        state.next.store(row + 1, Ordering::SeqCst);
        let mut vector = output.get_vector_at_mut::<i64>(0)?;
        vector.set_size(1)?;
        vector.writer()?.set(0, &(value as i64))?;
        Ok(DataSourceResult::More)
    }
}

#[test]
fn test_table_function_blocks_on_tasks() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let execs = Arc::new(AtomicUsize::new(0));
    let token = Arc::new(());
    let tasks = [
        ("scan_nothing", ScanTask::Nothing),
        ("scan_compute", ScanTask::ComputeRow),
        ("scan_fail", ScanTask::Fail),
        ("scan_undeclared", ScanTask::Undeclared),
    ];
    for (name, task) in tasks {
        let scan = TaskScan {
            task,
            execs: execs.clone(),
            token: token.clone(),
        };
        TableFunctionBuilder::new(name, SignatureBuilder::new(), scan).register(&conn)?;
    }
    let live_tokens = Arc::strong_count(&token);

    let scan = |name: &str| -> Result<Vec<i64>> {
        let mut result = conn.query(format!("SELECT i FROM {name}()").as_str(), Parameters::None)?;
        let mut values = Vec::new();
        while let Some(chunk) = result.next_chunk()? {
            values.extend(chunk.get_vector_at::<i64>(0)?.reader()?.iter().flatten().copied());
        }
        Ok(values)
    };

    // A synchronous scan runs its tasks on the calling thread instead of DuckDB's scheduler.
    for strategy in ["DEFAULT", "SYNCHRONOUS"] {
        conn.execute(
            format!("SET debug_physical_table_scan_execution_strategy = '{strategy}'").as_str(),
            Parameters::None,
        )?;

        execs.store(0, Ordering::SeqCst);
        assert_eq!(scan("scan_nothing")?, [0, 1, 2], "{strategy}");
        // Each row takes a blocked call and one producing it; the last call finishes the scan.
        assert_eq!(execs.load(Ordering::SeqCst), 7, "{strategy}");

        assert_eq!(scan("scan_compute")?, [3, 13, 23], "{strategy}");

        let error = scan("scan_fail").unwrap_err();
        assert!(error.message.contains("the task failed"), "{strategy}: {error}");

        let error = scan("scan_undeclared").unwrap_err();
        assert!(error.message.contains("not blocked"), "{strategy}: {error}");

        assert_eq!(Arc::strong_count(&token), live_tokens, "{strategy}");
    }
    Ok(())
}
