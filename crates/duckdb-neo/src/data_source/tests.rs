use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::{
    DuckDBType, Parameters, Result,
    connection::{Context, SettingScope},
    data_chunk::DataChunk,
    data_source::{
        ColumnIndex, DataSourceBuilder, DataSourceCallbacks, DataSourceClaimBatchCallbacks, DataSourceClaimBatchInput,
        DataSourceExecInput, DataSourceInitGlobalCallbacks, DataSourceInitGlobalInput, DataSourceInitLocalCallbacks,
        DataSourceInitLocalInput, DataSourceMetricsCallbacks, DataSourceMetricsInput, DataSourcePartitionDataCallbacks,
        DataSourcePartitionDataInput, DataSourceResult, ScanMetric,
    },
    environment::{Environment, StorageLocation},
    error::Error,
    metrics::QueryMetricsNode,
    signature::{FunctionParameter, SignatureBuilder},
    table_function::{TableBindInput, TableFunctionBuilder, TableFunctionCallbacks, TableVirtualColumn},
};

#[derive(Default)]
struct LifecycleCounter {
    created: AtomicUsize,
    dropped: AtomicUsize,
}

struct LifecycleToken(Arc<LifecycleCounter>);

impl LifecycleToken {
    fn new(counter: &Arc<LifecycleCounter>) -> Self {
        counter.created.fetch_add(1, Ordering::SeqCst);
        Self(counter.clone())
    }
}

impl Drop for LifecycleToken {
    fn drop(&mut self) {
        self.0.dropped.fetch_add(1, Ordering::SeqCst);
    }
}

struct ProjectionBindData {
    rows: usize,
    cursor: AtomicUsize,
    _lifetime: LifecycleToken,
}

struct ProjectionScan {
    states: bool,
    max_threads: Result<NonZeroUsize>,
    counters: [Arc<LifecycleCounter>; 4],
    mappings: Arc<Mutex<Vec<Vec<usize>>>>,
    _lifetime: LifecycleToken,
}

impl DataSourceCallbacks for ProjectionScan {
    type BindData = ProjectionBindData;
    type GlobalState = LifecycleToken;
    type LocalState = LifecycleToken;

    fn exec(
        &self,
        _context: &Context,
        input: DataSourceExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        let mapping = (0..input.column_count()?)
            .map(|index| Ok(input.column_index(index)?.declared().expect("no virtual columns")))
            .collect::<Result<Vec<_>>>()?;
        self.mappings.lock().unwrap().push(mapping);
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

impl DataSourceInitGlobalCallbacks for ProjectionScan {
    fn init_global(&self, _context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState> {
        assert!(input.column_index(input.column_count()?).is_err());
        let state = LifecycleToken::new(&self.counters[2]);
        input.set_max_threads(self.max_threads.clone()?)?;
        Ok(state)
    }
}

impl DataSourceInitLocalCallbacks for ProjectionScan {
    fn init_local(&self, _context: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<Self::LocalState> {
        let global_state = input.global_state()?;
        assert!(global_state.is_some());
        assert!(input.column_count()? > 0);
        Ok(LifecycleToken::new(&self.counters[3]))
    }
}

impl TableFunctionCallbacks for ProjectionScan {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
        let arguments = input.arguments();
        let rows = arguments.arg(0)?.resolved_value::<i32>()?.flatten().unwrap_or(0);

        let logical_type = i32::logical_type(context)?;
        input.add_result_column("first", &logical_type)?;
        input.add_result_column("second", &logical_type)?;
        Ok(ProjectionBindData {
            rows: rows as usize,
            cursor: AtomicUsize::new(0),
            _lifetime: LifecycleToken::new(&self.counters[1]),
        })
    }
}

#[test]
fn test_projection_lifecycle() -> Result<()> {
    for states in [false, true] {
        let counters = std::array::from_fn(|_| Arc::new(LifecycleCounter::default()));
        let mappings = Arc::new(Mutex::new(Vec::new()));
        {
            let env = Environment::new()?;
            let instance = env.open(StorageLocation::InMemory)?;
            let conn = instance.connect()?;
            let mut data_source = DataSourceBuilder::new(ProjectionScan {
                states,
                max_threads: Ok(NonZeroUsize::MIN),
                counters: counters.clone(),
                mappings: mappings.clone(),
                _lifetime: LifecycleToken::new(&counters[0]),
            });
            if states {
                data_source = data_source.with_init_global().with_init_local();
            }
            TableFunctionBuilder::new(
                "projection_scan",
                SignatureBuilder::new().param(FunctionParameter::new::<i32>("rows")),
                data_source,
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
fn test_init_global_error_drops_the_state() -> Result<()> {
    let counters = std::array::from_fn(|_| Arc::new(LifecycleCounter::default()));
    {
        let env = Environment::new()?;
        let instance = env.open(StorageLocation::InMemory)?;
        let conn = instance.connect()?;
        TableFunctionBuilder::new(
            "max_threads_error",
            SignatureBuilder::new().param(FunctionParameter::new::<i32>("rows")),
            DataSourceBuilder::new(ProjectionScan {
                states: true,
                max_threads: Err(Error::invalid_input("max threads unavailable")),
                counters: counters.clone(),
                mappings: Arc::new(Mutex::new(Vec::new())),
                _lifetime: LifecycleToken::new(&counters[0]),
            })
            .with_init_global()
            .with_init_local(),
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

impl DataSourceCallbacks for BatchedRange {
    type BindData = (usize, Option<usize>);
    type GlobalState = AtomicUsize;
    type LocalState = Option<std::ops::Range<usize>>;

    fn exec(
        &self,
        _context: &Context,
        _input: DataSourceExecInput<'_, Self>,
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

impl DataSourceInitGlobalCallbacks for BatchedRange {
    fn init_global(&self, _context: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<Self::GlobalState> {
        input.set_max_threads(NonZeroUsize::new(4).unwrap())?;
        Ok(AtomicUsize::new(0))
    }
}

impl DataSourceInitLocalCallbacks for BatchedRange {
    fn init_local(&self, _context: &Context, _input: DataSourceInitLocalInput<'_, Self>) -> Result<Self::LocalState> {
        Ok(None)
    }
}

impl TableFunctionCallbacks for BatchedRange {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<Self::BindData> {
        let arguments = input.arguments();
        let argument = |index: usize| -> Result<Option<usize>> {
            let value = arguments.arg(index)?.resolved_value::<i32>()?;
            Ok(value.flatten().map(|x| x as usize))
        };
        input.add_result_column("i", &i64::logical_type(context)?)?;
        Ok((argument(0)?.unwrap(), argument(1)?))
    }
}

impl DataSourceClaimBatchCallbacks for BatchedRange {
    fn claim_batch(
        &self,
        _context: &Context,
        input: DataSourceClaimBatchInput<'_, Self>,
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
fn test_claim_batch() -> Result<()> {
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
        DataSourceBuilder::new(reader)
            .with_init_global()
            .with_init_local()
            .with_claim_batch(),
    )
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
fn test_list_output_child_starts_empty() -> Result<()> {
    use crate::types::List;

    #[derive(Default)]
    struct Pairs(Arc<Mutex<Vec<(usize, usize)>>>);

    impl DataSourceCallbacks for Pairs {
        type BindData = ();
        type GlobalState = AtomicUsize;
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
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

    impl DataSourceInitGlobalCallbacks for Pairs {
        fn init_global(&self, _: &Context, _input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicUsize> {
            Ok(AtomicUsize::new(0))
        }
    }

    impl TableFunctionCallbacks for Pairs {
        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
            input.add_result_column("l", &List::<i32>::logical_type(context)?)?;
            Ok(())
        }
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let pairs = Pairs::default();
    let entries = pairs.0.clone();
    TableFunctionBuilder::new(
        "pairs",
        SignatureBuilder::new(),
        DataSourceBuilder::new(pairs).with_init_global(),
    )
    .register(&conn)?;
    let mut result = conn.query("SELECT sum(list_sum(l))::BIGINT FROM pairs()", Parameters::None)?;
    let chunk = result.next_chunk()?.unwrap();
    let expected = 2 * (0..3 * 2048_i64).sum::<i64>();
    assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&expected));
    let entries = entries.lock().unwrap().clone();
    assert!(entries.iter().all(|&entry| entry == (0, 0)), "{entries:?}");
    Ok(())
}

#[test]
fn test_bind_data_chunk_and_swapped_output() -> Result<()> {
    struct CachedRows;

    impl DataSourceCallbacks for CachedRows {
        type BindData = Mutex<DataChunk<'static>>;
        type GlobalState = AtomicBool;
        type LocalState = ();

        fn exec(
            &self,
            context: &Context,
            input: DataSourceExecInput<'_, Self>,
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

    impl DataSourceInitGlobalCallbacks for CachedRows {
        fn init_global(&self, _: &Context, _input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicBool> {
            Ok(AtomicBool::new(false))
        }
    }

    impl TableFunctionCallbacks for CachedRows {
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
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    TableFunctionBuilder::new(
        "cached_rows",
        SignatureBuilder::new(),
        DataSourceBuilder::new(CachedRows).with_init_global(),
    )
    .register(&conn)?;
    let mut result = conn.query(
        "SELECT list(v ORDER BY v)::VARCHAR FROM cached_rows()",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.unwrap();
    assert_eq!(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?, Some("[1, 2, 3]"));
    Ok(())
}

#[test]
fn test_metrics_callback() -> Result<()> {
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

    impl DataSourceCallbacks for MetricScan {
        type BindData = usize;
        type GlobalState = ScanCounters;
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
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

    impl DataSourceInitGlobalCallbacks for MetricScan {
        fn init_global(&self, _: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<ScanCounters> {
            input.set_max_threads(NonZeroUsize::new(4).unwrap())?;
            Ok(ScanCounters::default())
        }
    }

    impl TableFunctionCallbacks for MetricScan {
        fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<usize> {
            input.add_result_column("i", &i64::logical_type(context)?)?;
            Ok(input.arguments().arg(0)?.resolved_value::<i32>()?.flatten().unwrap() as usize)
        }
    }

    impl DataSourceMetricsCallbacks for MetricScan {
        fn metrics(&self, _: &Context, input: DataSourceMetricsInput<'_, Self>) -> Result<()> {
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
        DataSourceBuilder::new(MetricScan {
            reports: reports.clone(),
        })
        .with_init_global()
        .with_metrics(),
    )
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

/// Produces 3000 rows of `(i INTEGER, s VARCHAR)`, writing only the columns a scan requests.
struct ProjectedTypes;

impl DataSourceCallbacks for ProjectedTypes {
    type BindData = ();
    type LocalState = usize;
    type GlobalState = ();

    fn exec(
        &self,
        _context: &Context,
        input: DataSourceExecInput<'_, Self>,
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

impl DataSourceInitLocalCallbacks for ProjectedTypes {
    fn init_local(&self, _context: &Context, _input: DataSourceInitLocalInput<'_, Self>) -> Result<usize> {
        Ok(0)
    }
}

impl TableFunctionCallbacks for ProjectedTypes {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
        input.add_result_column("i", &i32::logical_type(context)?)?;
        input.add_result_column("s", &String::logical_type(context)?)
    }
}

#[test]
fn test_cached_column_types_follow_the_projection() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    TableFunctionBuilder::new(
        "projected_types",
        SignatureBuilder::new(),
        DataSourceBuilder::new(ProjectedTypes).with_init_local(),
    )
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

impl DataSourceCallbacks for TaskScan {
    type BindData = usize;
    type GlobalState = TaskScanState;
    type LocalState = ();

    fn exec(
        &self,
        _: &Context,
        input: DataSourceExecInput<'_, Self>,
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

impl DataSourceInitGlobalCallbacks for TaskScan {
    fn init_global(&self, _: &Context, _: DataSourceInitGlobalInput<'_, Self>) -> Result<TaskScanState> {
        Ok(TaskScanState::default())
    }
}

impl TableFunctionCallbacks for TaskScan {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<usize> {
        input.add_result_column("i", &i64::logical_type(context)?)?;
        Ok(3)
    }
}

#[test]
fn test_blocks_on_tasks() -> Result<()> {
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
        TableFunctionBuilder::new(
            name,
            SignatureBuilder::new(),
            DataSourceBuilder::new(scan).with_init_global(),
        )
        .register(&conn)?;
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

/// Produces [`Self::BATCHES`] batches of one row, the earlier ones slower than the later ones.
#[derive(Default)]
struct OrderedBatches {
    partition_data_calls: Arc<AtomicUsize>,
}

impl OrderedBatches {
    const BATCHES: usize = 16;
}

impl DataSourceCallbacks for OrderedBatches {
    type BindData = ();
    type GlobalState = AtomicUsize;
    type LocalState = usize;

    fn exec(
        &self,
        _: &Context,
        input: DataSourceExecInput<'_, Self>,
        batch: Option<&mut usize>,
        output: &mut DataChunk<'_>,
    ) -> Result<DataSourceResult> {
        let batch = batch.unwrap();
        *batch = input.global_state()?.unwrap().fetch_add(1, Ordering::SeqCst);
        if *batch >= Self::BATCHES {
            return Ok(DataSourceResult::Finished);
        }
        std::thread::sleep(Duration::from_millis((Self::BATCHES - *batch) as u64));
        let mut vector = output.get_vector_at_mut::<i64>(0)?;
        vector.set_size(1)?;
        vector.writer()?.set(0, &(*batch as i64))?;
        Ok(DataSourceResult::More)
    }
}

impl DataSourceInitGlobalCallbacks for OrderedBatches {
    fn init_global(&self, _: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicUsize> {
        input.set_max_threads(NonZeroUsize::new(4).unwrap())?;
        Ok(AtomicUsize::new(0))
    }
}

impl DataSourceInitLocalCallbacks for OrderedBatches {
    fn init_local(&self, _: &Context, _: DataSourceInitLocalInput<'_, Self>) -> Result<usize> {
        Ok(0)
    }
}

impl DataSourcePartitionDataCallbacks for OrderedBatches {
    fn partition_data(
        &self,
        _: &Context,
        input: DataSourcePartitionDataInput<'_, Self>,
        batch: Option<&mut usize>,
    ) -> Result<usize> {
        self.partition_data_calls.fetch_add(1, Ordering::SeqCst);
        assert!(input.requires_batch_index()?);
        assert!(!input.requires_partition_columns()?);
        Ok(*batch.unwrap())
    }
}

impl TableFunctionCallbacks for OrderedBatches {
    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> Result<()> {
        input.add_result_column("i", &i64::logical_type(context)?)
    }
}

#[test]
fn test_partition_data_orders_a_parallel_scan() -> Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;
    let batches = OrderedBatches::default();
    let partition_data_calls = batches.partition_data_calls.clone();
    let data_source = DataSourceBuilder::new(batches)
        .with_init_global()
        .with_init_local()
        .with_partition_data();
    TableFunctionBuilder::new("ordered_batches", SignatureBuilder::new(), data_source).register(&conn)?;

    let mut result = conn.query("SELECT i FROM ordered_batches()", Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        rows.extend(chunk.get_vector_at::<i64>(0)?.reader()?.iter().flatten().copied());
    }
    assert_eq!(rows, (0..OrderedBatches::BATCHES as i64).collect::<Vec<_>>());
    assert!(partition_data_calls.load(Ordering::SeqCst) > 0);
    Ok(())
}
