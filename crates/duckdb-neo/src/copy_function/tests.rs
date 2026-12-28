use std::{
    fs,
    num::NonZeroUsize,
    sync::{Arc, Mutex},
};

use crate::{
    DuckDBType, Parameters,
    column_data_collection::ColumnDataCollection,
    connection::{Connection, Context},
    copy_function::{
        CopyFromBuilder, CopyFunctionBuilder, CopyToBatchInput, CopyToBatchSizeInput, CopyToBindInput, CopyToBuilder,
        CopyToFileSizeCallbacks, CopyToFileSizeInput, CopyToFinalizeInput, CopyToFlushInput, CopyToFunctionCallbacks,
        CopyToInitInput, CopyToStatisticsCallbacks, CopyToStatisticsInput, CopyToStatisticsOutput,
    },
    data_chunk::DataChunk,
    environment::{Environment, StorageLocation},
    file::{File, FileBuilder, FileSystem},
    logical_type::LogicalTypeID,
    multi_file::MultiFileFunctionBuilder,
    query_result::QueryResult,
    signature::{FunctionParameter, SignatureBuilder},
    table_function::{
        DataSourceResult, TableBindInput, TableExecInput, TableFunctionBuilder, TableFunctionCallbacks,
        TableInitGlobalInput, TableInitLocalInput,
    },
    types::{FromValue, Map},
    vector::Unknown,
};

struct RapidCopy {
    multiplier: f64,
    batch_size: crate::Result<Option<NonZeroUsize>>,
}

struct RapidCopyFile {
    file: Option<File>,
    rows_written: usize,
    bytes_written: usize,
}

impl CopyToFunctionCallbacks for RapidCopy {
    type BindData = i32;
    type InitData = Mutex<RapidCopyFile>;
    type BatchData = Vec<i32>;

    fn bind(&self, _context: &Context, input: CopyToBindInput<'_>) -> crate::Result<Self::BindData> {
        assert_eq!(input.len()?, 1);
        assert_eq!(input.get_column(0)?.0, "i");
        assert_eq!(input.get_column(0)?.1.id()?, LogicalTypeID::BigInt);

        Ok(10)
    }

    fn batch_size(
        &self,
        _context: &Context,
        _input: CopyToBatchSizeInput<'_, Self>,
    ) -> crate::Result<Option<NonZeroUsize>> {
        self.batch_size.clone()
    }

    fn init(&self, context: &Context, input: CopyToInitInput<'_, Self>) -> crate::Result<Self::InitData> {
        let file_path = input.file_path()?;
        let fs = FileSystem::new(context)?;

        let file = FileBuilder::new(&fs, file_path)?.write().create().open()?;

        Ok(Mutex::new(RapidCopyFile {
            file: Some(file),
            rows_written: 0,
            bytes_written: 0,
        }))
    }

    fn batch(
        &self,
        context: &Context,
        _input: CopyToBatchInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
    ) -> crate::Result<Self::BatchData> {
        let mut scanner = rows.to_scan(context)?;
        let mut result = Vec::new();
        let mut to_append = ColumnDataCollection::new(context, [i64::logical_type(context)?])?.to_append()?;
        while let Some(mut chunk) = scanner.next_chunk_mut()? {
            to_append.append(&mut chunk)?;
        }

        let mut data_chunk = DataChunk::create(&context, &[i64::logical_type(context)?], true)?;
        let mut vec = data_chunk.get_vector_at_mut::<i64>(0)?;
        vec.set_size(1)?;
        vec.writer()?.set(0, &10)?;

        to_append.append(&mut data_chunk)?;

        let mut scanner = to_append.to_scan(context)?;

        while let Some(chunk) = scanner.next_chunk()? {
            let in_vector = chunk.get_vector_at::<i64>(0)?;

            for item in in_vector.reader()?.iter().flatten() {
                let mapped_value = ((*item) as f64 * self.multiplier) as i32;
                result.push(mapped_value);
            }
        }

        assert_eq!(result.len(), 10 + 1, "Expected 11 rows in batch data");

        Ok(result)
    }

    fn flush(
        &self,
        _context: &Context,
        input: CopyToFlushInput<'_, Self>,
        _rows: &ColumnDataCollection<'_>,
        batch_data: &mut Self::BatchData,
    ) -> crate::Result<()> {
        let init_data = input.init_data()?;
        assert_eq!(batch_data.len(), 10 + 1, "Expected 11 rows in batch data");

        let mut state = init_data.lock().unwrap();
        let state = &mut *state;
        let file = state.file.as_ref().expect("file is open");

        for value in batch_data.drain(..) {
            let buffer = (value.to_string() + ",").into_bytes();
            let written = file.write(&buffer)?;

            assert_eq!(written, buffer.len(), "Failed to write all bytes to file");
            state.rows_written += 1;
            state.bytes_written += written;
        }

        file.sync()?;

        Ok(())
    }

    fn finalize(&self, _context: &Context, input: CopyToFinalizeInput<'_, Self>) -> crate::Result<()> {
        let init_data = input.init_data()?;
        let file = init_data.lock().unwrap().file.take().expect("file is open");
        file.close()
    }
}

impl CopyToStatisticsCallbacks for RapidCopy {
    // Called after finalize has closed the file, so report what flush counted.
    fn statistics(
        &self,
        _context: &Context,
        input: CopyToStatisticsInput<'_, Self>,
        output: CopyToStatisticsOutput<'_>,
    ) -> crate::Result<()> {
        let init_data = input.init_data()?;
        let state = init_data.lock().unwrap();

        output.set_row_count(state.rows_written)?;
        output.set_file_size(state.bytes_written)?;
        output.set_footer_size(7)?;
        output.set_extra_info("blocks", 1)?;
        output.set_extra_info("peak", 41)?;
        output.set_extra_info("peak", 42)
    }
}

/// One row of `RETURN_STATS`.
#[derive(Debug, PartialEq)]
struct FileStats {
    filename: String,
    row_count: u64,
    file_size: u64,
    footer_size: Option<u64>,
    extra_info: Vec<(String, Option<u64>)>,
}

fn read_file_stats(conn: &Connection, result: &mut QueryResult<'_>) -> crate::Result<Vec<FileStats>> {
    let extra_info_type = Map::<String, u64>::logical_type(conn)?;
    let mut stats = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let filenames = chunk.get_vector_at::<String>(0)?.reader()?;
        let row_counts = chunk.get_vector_at::<u64>(1)?.reader()?;
        let file_sizes = chunk.get_vector_at::<u64>(2)?.reader()?;
        let footer_sizes = chunk.get_vector_at::<u64>(3)?.reader()?;
        let extra_infos = chunk.get_vector_at::<Unknown>(6)?;
        for row in 0..chunk.row_count()? {
            // The map holds VARIANT values.
            let extra_info = extra_infos.get_value_slow(row)?.cast(conn, &extra_info_type)?;
            let mut extra_info = extra_info.get::<Map<String, u64>>()?.unwrap().0;
            extra_info.sort();
            stats.push(FileStats {
                filename: filenames.get(row)?.unwrap().to_string(),
                row_count: *row_counts.get(row)?.unwrap(),
                file_size: *file_sizes.get(row)?.unwrap(),
                footer_size: footer_sizes.get(row)?.copied(),
                extra_info,
            });
        }
    }
    Ok(stats)
}

#[test]
pub fn test_copy_function() -> crate::Result<()> {
    let env = Environment::new().expect("Failed to create environment");
    let instance = env
        .open(StorageLocation::InMemory)
        .expect("Failed to open in-memory database");
    let conn = instance.connect().expect("Failed to connect to database");

    CopyFunctionBuilder::with_to(
        "rapidcopy",
        CopyToBuilder::new().with_statistics(),
        RapidCopy {
            multiplier: 1.5,
            batch_size: Ok(NonZeroUsize::new(1)),
        },
    )
    .register(&conn)
    .expect("Failed to register copy function");

    let mut result = conn
        .query(
            "COPY (SELECT i FROM range(0, $1) t(i)) TO 'out.txt' (FORMAT rapidcopy, USE_TMP_FILE FALSE, RETURN_STATS)",
            Parameters::positional(&[&10]),
        )
        .expect("Failed to execute COPY query");

    let stats = read_file_stats(&conn, &mut result)?;
    drop(result);

    let output = fs::read_to_string("out.txt").expect("Failed to read COPY output");
    assert_eq!(output, "0,1,3,4,6,7,9,10,12,13,15,");
    // The batch callback appends one row to the ten it receives.
    assert_eq!(
        stats,
        [FileStats {
            filename: "out.txt".to_string(),
            row_count: 11,
            file_size: output.len() as u64,
            footer_size: Some(7),
            extra_info: vec![("blocks".to_string(), Some(1)), ("peak".to_string(), Some(42))],
        }]
    );
    fs::remove_file("out.txt").expect("Failed to remove COPY output");

    Ok(())
}

#[test]
fn test_copy_statistics_default_when_not_set() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    CopyFunctionBuilder::with_to("echo_no_stats", CopyToBuilder::new().with_statistics(), EchoFormat)
        .register(&conn)?;

    let dir = TempDir::new("copy_statistics_default");
    let filename = dir.join("out");
    let sql = format!(
        "COPY (SELECT i FROM range(4) t(i)) TO '{filename}' (FORMAT echo_no_stats, USE_TMP_FILE FALSE, RETURN_STATS)"
    );
    let mut result = conn.query(sql.as_str(), Parameters::None)?;
    assert_eq!(
        read_file_stats(&conn, &mut result)?,
        [FileStats {
            filename,
            row_count: 0,
            file_size: 0,
            footer_size: None,
            extra_info: vec![],
        }]
    );
    Ok(())
}

#[test]
fn test_copy_deferred_input() -> crate::Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::raw::RawExt;

    struct DeferredCopy {
        rows: Arc<Mutex<Vec<i64>>>,
        batches: Arc<AtomicUsize>,
        drops: Arc<AtomicUsize>,
    }

    struct DeferredBatch {
        handle: usize,
        rows: usize,
        drops: Arc<AtomicUsize>,
    }

    impl Drop for DeferredBatch {
        fn drop(&mut self) {
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl CopyToFunctionCallbacks for DeferredCopy {
        type BindData = ();
        type InitData = ();
        type BatchData = DeferredBatch;

        fn bind(&self, _context: &Context, _input: CopyToBindInput<'_>) -> crate::Result<()> {
            Ok(())
        }

        fn init(&self, _context: &Context, _input: CopyToInitInput<'_, Self>) -> crate::Result<()> {
            Ok(())
        }

        fn batch(
            &self,
            _context: &Context,
            _input: CopyToBatchInput<'_, Self>,
            rows: &ColumnDataCollection<'_>,
        ) -> crate::Result<Self::BatchData> {
            self.batches.fetch_add(1, Ordering::SeqCst);
            Ok(DeferredBatch {
                handle: rows.raw() as usize,
                rows: rows.len()?,
                drops: self.drops.clone(),
            })
        }

        fn flush(
            &self,
            context: &Context,
            _input: CopyToFlushInput<'_, Self>,
            rows: &ColumnDataCollection<'_>,
            batch_data: &mut Self::BatchData,
        ) -> crate::Result<()> {
            assert_eq!(rows.raw() as usize, batch_data.handle);
            assert_eq!(rows.len()?, batch_data.rows);
            let mut scan = rows.to_scan(context)?;
            let mut rows = self.rows.lock().unwrap();
            while let Some(chunk) = scan.next_chunk()? {
                rows.extend(chunk.get_vector_at::<i64>(0)?.reader()?.iter().flatten().copied());
            }
            Ok(())
        }

        fn finalize(&self, _context: &Context, _input: CopyToFinalizeInput<'_, Self>) -> crate::Result<()> {
            Ok(())
        }
    }

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.execute("SET threads = 4", Parameters::None)?;
    let rows = Arc::new(Mutex::new(Vec::new()));
    let batches = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    CopyFunctionBuilder::with_to(
        "deferred_copy",
        CopyToBuilder::new(),
        DeferredCopy {
            rows: rows.clone(),
            batches: batches.clone(),
            drops: drops.clone(),
        },
    )
    .register(&conn)?;
    let dir = TempDir::new("copy_deferred_input");
    conn.execute(
        format!(
            "COPY (SELECT i FROM range(4097) t(i) ORDER BY i) TO '{}' \
             (FORMAT deferred_copy, BATCH_SIZE 128, USE_TMP_FILE FALSE)",
            dir.join("out")
        )
        .as_str(),
        Parameters::None,
    )?;
    assert_eq!(*rows.lock().unwrap(), (0..4097).collect::<Vec<i64>>());
    assert!(batches.load(Ordering::SeqCst) > 1);
    assert_eq!(drops.load(Ordering::SeqCst), batches.load(Ordering::SeqCst));
    Ok(())
}

#[test]
fn test_copy_to_errors() -> crate::Result<()> {
    let batch_size_error = || Err(crate::Error::invalid_input("batch size unavailable"));
    // RETURN_STATS needs a statistics callback, which this function does not register.
    for (batch_size, options, message) in [
        (batch_size_error(), "", "batch size unavailable"),
        (Ok(None), ", RETURN_STATS", "RETURN_STATS is not supported"),
    ] {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        CopyFunctionBuilder::with_to(
            "copy_to_error",
            CopyToBuilder::new(),
            RapidCopy {
                multiplier: 1.0,
                batch_size,
            },
        )
        .register(&conn)?;

        let dir = TempDir::new("copy_to_errors");
        let error = conn
            .execute(
                format!(
                    "COPY (SELECT i FROM range(10) t(i)) TO '{}' (FORMAT copy_to_error{options})",
                    dir.join("out.txt")
                )
                .as_str(),
                Parameters::None,
            )
            .unwrap_err();
        assert!(error.message.contains(message), "{error}");
    }
    Ok(())
}

struct RangeSource {
    total_rows: usize,
    bind_error: bool,
    max_threads: crate::Result<Option<NonZeroUsize>>,
}

impl RangeSource {
    fn new(total_rows: usize) -> Self {
        Self {
            total_rows,
            bind_error: false,
            max_threads: Ok(NonZeroUsize::new(1)),
        }
    }
}

/// A reader that takes just the file path.
fn path_reader<T: TableFunctionCallbacks>(name: &str) -> CopyFromBuilder<T> {
    CopyFromBuilder::for_copy(name, path_signature::<String>())
}

fn path_signature<P: DuckDBType>() -> SignatureBuilder {
    SignatureBuilder::new().param(FunctionParameter::new::<P>("path"))
}

impl TableFunctionCallbacks for RangeSource {
    type BindData = usize;
    type LocalState = usize;
    type GlobalState = usize;

    fn bind(&self, _context: &Context, input: TableBindInput<'_>) -> crate::Result<Self::BindData> {
        if self.bind_error {
            return Err(crate::Error::invalid_input("bind unavailable"));
        }
        assert_eq!(input.input_column_count()?, 0);
        let expected = input.expected_columns()?;
        assert_eq!(expected.len(), 1);
        assert_eq!(expected[0].0, "i");
        assert_eq!(expected[0].1.id()?, LogicalTypeID::BigInt);
        input.add_result_column("i", &expected[0].1)?;
        input.set_cardinality(self.total_rows, true)?;
        Ok(self.total_rows)
    }

    fn init_global_state(
        &self,
        context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
    ) -> crate::Result<Option<Self::GlobalState>> {
        context.config()?;
        Ok(Some(self.total_rows))
    }

    fn max_threads(
        &self,
        context: &Context,
        _input: TableInitGlobalInput<'_, Self>,
        global_state: Option<&Self::GlobalState>,
    ) -> crate::Result<Option<NonZeroUsize>> {
        context.config()?;
        assert_eq!(global_state, Some(&self.total_rows));
        self.max_threads.clone()
    }

    fn init_local_state(
        &self,
        _context: &Context,
        input: TableInitLocalInput<'_, Self>,
    ) -> crate::Result<Option<Self::LocalState>> {
        let global_state = input.global_state()?;
        assert_eq!(global_state, Some(&self.total_rows));
        Ok(Some(0))
    }

    fn exec(
        &self,
        _context: &Context,
        _input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> crate::Result<DataSourceResult> {
        let produced = local_state.expect("local state must be set");
        let remaining = self.total_rows.saturating_sub(*produced);
        let batch = remaining.min(3);

        let mut vec = output.get_vector_at_mut::<i64>(0)?;
        vec.set_size(batch)?;
        for row in 0..batch {
            vec.writer()?.set(row, &((*produced + row) as i64))?;
        }

        *produced += batch;

        Ok(DataSourceResult::Implicit)
    }
}

#[test]
pub fn test_copy_from_function() -> crate::Result<()> {
    let env = Environment::new().expect("Failed to create environment");
    let instance = env
        .open(StorageLocation::InMemory)
        .expect("Failed to open in-memory database");
    let conn = instance.connect().expect("Failed to connect to database");

    CopyFunctionBuilder::with_from("rangesource", path_reader("read_rangesource"), RangeSource::new(7))
        .register(&conn)
        .expect("Failed to register copy-from function");

    conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)
        .expect("Failed to create table");

    conn.execute("COPY t FROM 'unused.txt' (FORMAT rangesource)", Parameters::None)
        .expect("Failed to execute COPY FROM query");

    let mut statements = conn.parse("SELECT i FROM t ORDER BY i").expect("Failed to parse query");
    let statement = statements
        .next()
        .expect("expected a statement")
        .expect("valid statement");

    let mut values = Vec::new();
    let mut result = conn.query(statement, Parameters::None).expect("Failed to query");
    while let Some(chunk) = result.next_chunk().expect("Failed to fetch chunk") {
        let column = chunk.get_vector_at::<i64>(0).expect("Failed to get column");
        for item in column.reader()?.iter().flatten() {
            values.push(*item);
        }
    }

    assert_eq!(values, vec![0, 1, 2, 3, 4, 5, 6]);

    Ok(())
}

#[test]
fn test_copy_from_callback_errors() -> crate::Result<()> {
    for (bind_error, message) in [(true, "bind unavailable"), (false, "max threads unavailable")] {
        let env = Environment::new()?;
        let conn = env.open(StorageLocation::InMemory)?.connect()?;
        CopyFunctionBuilder::with_from(
            "callback_error",
            path_reader("read_callback_error"),
            RangeSource {
                total_rows: 7,
                bind_error,
                max_threads: Err(crate::Error::invalid_input("max threads unavailable")),
            },
        )
        .register(&conn)?;
        conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)?;

        let error = conn
            .execute("COPY t FROM 'unused.txt' (FORMAT callback_error)", Parameters::None)
            .unwrap_err();
        assert_eq!(error.code, crate::error::DuckDBError::InputInvalid);
        assert!(error.message.contains(message), "{error}");
    }
    Ok(())
}

fn query_i64(conn: &Connection, sql: &str) -> crate::Result<i64> {
    let mut result = conn.query(sql, Parameters::None)?;
    let chunk = result.next_chunk()?.expect("one row");
    let value = *chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.expect("not NULL");
    Ok(value)
}

#[test]
fn test_copy_from_existing_table_function() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    // Every worker of a multi-file scan would produce the rows RangeSource counts in its local state.
    conn.execute("SET threads = 1", Parameters::None)?;
    TableFunctionBuilder::new("read_range", path_signature::<String>(), RangeSource::new(7)).register(&conn)?;
    MultiFileFunctionBuilder::new("read_ranges", "read_range").register(&conn)?;

    CopyFunctionBuilder::with_from_existing("from_only", "read_range").register(&conn)?;
    CopyFunctionBuilder::with_from_existing("multi_file", "read_ranges").register(&conn)?;
    CopyFunctionBuilder::with_to("both", CopyToBuilder::new(), EchoFormat)
        .read_through("read_range")
        .register(&conn)?;

    let dir = TempDir::new("copy_from_existing");
    fs::write(dir.join("a.range"), "").unwrap();
    fs::write(dir.join("b.range"), "").unwrap();
    conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)?;
    for (format, rows) in [("from_only", 7), ("both", 7), ("multi_file", 14)] {
        conn.execute("DELETE FROM t", Parameters::None)?;
        let sql = format!("COPY t FROM '{}' (FORMAT {format})", dir.join("*.range"));
        conn.execute(sql.as_str(), Parameters::None)?;
        assert_eq!(query_i64(&conn, "SELECT count(*)::BIGINT FROM t")?, rows, "{format}");
    }

    let error = CopyFunctionBuilder::with_from_existing("missing", "no_such_reader")
        .register(&conn)
        .unwrap_err();
    assert!(error.message.contains("does not exist"), "{error}");
    Ok(())
}

/// Keeps the rows `COPY TO` writes in memory, for `COPY FROM` to read back.
struct MemoryFormat {
    rows: Arc<Mutex<Vec<i64>>>,
}

impl CopyToFunctionCallbacks for MemoryFormat {
    type InitData = ();
    type BindData = ();
    type BatchData = ();

    fn bind(&self, _context: &Context, _input: CopyToBindInput<'_>) -> crate::Result<()> {
        Ok(())
    }

    fn init(&self, _context: &Context, _input: CopyToInitInput<'_, Self>) -> crate::Result<()> {
        Ok(())
    }

    fn batch(
        &self,
        _context: &Context,
        _input: CopyToBatchInput<'_, Self>,
        _rows: &ColumnDataCollection<'_>,
    ) -> crate::Result<()> {
        Ok(())
    }

    fn flush(
        &self,
        context: &Context,
        _input: CopyToFlushInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
        _batch_data: &mut (),
    ) -> crate::Result<()> {
        let mut scan = rows.to_scan(context)?;
        while let Some(chunk) = scan.next_chunk()? {
            let values = chunk.get_vector_at::<i64>(0)?;
            self.rows
                .lock()
                .unwrap()
                .extend(values.reader()?.iter().flatten().copied());
        }
        Ok(())
    }

    fn finalize(&self, _context: &Context, _input: CopyToFinalizeInput<'_, Self>) -> crate::Result<()> {
        Ok(())
    }
}

impl TableFunctionCallbacks for MemoryFormat {
    type BindData = ();
    type LocalState = bool;
    type GlobalState = ();

    fn bind(&self, context: &Context, input: TableBindInput<'_>) -> crate::Result<()> {
        // A direct call has no target table.
        input.add_result_column("i", &i64::logical_type(context)?)
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> crate::Result<Option<bool>> {
        Ok(Some(false))
    }

    fn exec(
        &self,
        _context: &Context,
        _input: TableExecInput<'_, Self>,
        done: Option<&mut bool>,
        output: &mut DataChunk<'_>,
    ) -> crate::Result<DataSourceResult> {
        let rows = self.rows.lock().unwrap();
        let done = done.expect("local state must be set");
        let count = if *done { 0 } else { rows.len() };
        *done = true;

        let mut vector = output.get_vector_at_mut::<i64>(0)?;
        vector.set_size(count)?;
        let mut writer = vector.writer()?;
        for (row, value) in rows.iter().enumerate().take(count) {
            writer.set(row, value)?;
        }
        Ok(DataSourceResult::Implicit)
    }
}

#[test]
fn test_copy_to_and_from_share_implementation() -> crate::Result<()> {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    CopyFunctionBuilder::with_to_and_from(
        "memory",
        CopyToBuilder::new(),
        path_reader("read_memory"),
        MemoryFormat { rows: rows.clone() },
    )
    .register(&conn)?;

    let dir = TempDir::new("copy_share_implementation");
    let sql = format!(
        "COPY (SELECT i FROM range(5) t(i)) TO '{}' (FORMAT memory, USE_TMP_FILE FALSE)",
        dir.join("out")
    );
    conn.execute(sql.as_str(), Parameters::None)?;
    conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)?;
    conn.execute("COPY t FROM 'unused' (FORMAT memory)", Parameters::None)?;
    assert_eq!(query_i64(&conn, "SELECT sum(i)::BIGINT FROM t")?, 10);
    assert_eq!(
        query_i64(&conn, "SELECT sum(i)::BIGINT FROM read_memory('unused')")?,
        10
    );

    let error = conn
        .execute("COPY t FROM 'unused' (FORMAT memory, undeclared 1)", Parameters::None)
        .unwrap_err();
    assert!(error.message.contains("undeclared"), "{error}");

    assert_eq!(Arc::strong_count(&rows), 2);
    drop(conn);
    drop(env);
    assert_eq!(Arc::strong_count(&rows), 1);
    Ok(())
}

#[test]
fn test_copy_from_rejects_reader_without_path() -> crate::Result<()> {
    let rows = Arc::new(Mutex::new(Vec::new()));
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let register = || {
        let error = CopyFunctionBuilder::with_to_and_from(
            "no_path",
            CopyToBuilder::new(),
            CopyFromBuilder::for_copy("read_no_path", path_signature::<i64>()),
            MemoryFormat { rows: rows.clone() },
        )
        .register(&conn)
        .unwrap_err();
        assert!(error.message.contains("takes just a path"), "{error}");
    };
    let count = "SELECT count(*)::BIGINT FROM duckdb_functions() WHERE function_name = 'read_no_path'";

    conn.execute("BEGIN", Parameters::None)?;
    register();
    conn.execute("ROLLBACK", Parameters::None)?;
    assert_eq!(query_i64(&conn, count)?, 0);

    // Outside a transaction the reader stays registered.
    register();
    assert_eq!(query_i64(&conn, count)?, 1);
    Ok(())
}

#[test]
fn test_copy_from_reader_implementation_is_supplied_once() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;

    let error = path_reader::<RangeSource>("read_unsupplied")
        .register(&conn)
        .unwrap_err();
    assert!(error.message.contains("has no implementation"), "{error}");

    let reader = TableFunctionBuilder::new("read_twice", path_signature::<String>(), RangeSource::new(1));
    let error = CopyFunctionBuilder::with_from("twice", reader, RangeSource::new(2))
        .register(&conn)
        .unwrap_err();
    assert!(error.message.contains("supplies the implementation"), "{error}");
    let count =
        "SELECT count(*)::BIGINT FROM duckdb_functions() WHERE function_name IN ('read_unsupplied', 'read_twice')";
    assert_eq!(query_i64(&conn, count)?, 0);
    Ok(())
}

/// Writes three batches into its target columns, failing when a column is cast to another type.
struct TypeProbeSource;

impl TableFunctionCallbacks for TypeProbeSource {
    type BindData = ();
    type LocalState = usize;
    type GlobalState = ();

    fn bind(&self, _context: &Context, input: TableBindInput<'_>) -> crate::Result<()> {
        for (name, logical_type) in input.expected_columns()? {
            input.add_result_column(name, &logical_type)?;
        }
        Ok(())
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> crate::Result<Option<usize>> {
        Ok(Some(0))
    }

    fn exec(
        &self,
        _context: &Context,
        _input: TableExecInput<'_, Self>,
        local_state: Option<&mut usize>,
        output: &mut DataChunk<'_>,
    ) -> crate::Result<DataSourceResult> {
        let batches = local_state.expect("local state must be set");
        let rows = if *batches < 3 { 1000 } else { 0 };
        *batches += 1;
        for column in 0..output.col_count() {
            let accepted = match output.get_vector_at::<Unknown>(column)?.logical_type().id()? {
                LogicalTypeID::Integer => {
                    output.get_vector_at::<i64>(column).is_ok() || output.get_vector_at_mut::<String>(column).is_ok()
                }
                LogicalTypeID::Varchar => {
                    output.get_vector_at::<i32>(column).is_ok() || output.get_vector_at_mut::<i64>(column).is_ok()
                }
                other => return Err(crate::Error::invalid_input(format!("unexpected type {other:?}"))),
            };
            if accepted {
                return Err(crate::Error::invalid_input("a column was cast to another type"));
            }
            if output.get_vector_at::<Unknown>(column)?.logical_type().id()? == LogicalTypeID::Integer {
                let mut vector = output.get_vector_at_mut::<i32>(column)?;
                vector.set_size(rows)?;
                let mut writer = vector.writer()?;
                for row in 0..rows {
                    writer.set(row, &(row as i32))?;
                }
            } else {
                let mut vector = output.get_vector_at_mut::<String>(column)?;
                vector.set_size(rows)?;
                let mut writer = vector.writer()?;
                for row in 0..rows {
                    writer.set(row, row.to_string().as_str())?;
                }
            }
        }
        Ok(DataSourceResult::Implicit)
    }
}

#[test]
fn test_copy_from_cached_types_reject_other_casts() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    CopyFunctionBuilder::with_from("type_probe", path_reader("read_type_probe"), TypeProbeSource).register(&conn)?;
    conn.execute("CREATE TABLE t(i INTEGER, s VARCHAR)", Parameters::None)?;

    // The target columns, and so the output chunk, follow the column list.
    for columns in ["", "(s, i)", "(s)"] {
        conn.execute("DELETE FROM t", Parameters::None)?;
        let sql = format!("COPY t{columns} FROM 'unused.txt' (FORMAT type_probe)");
        conn.execute(sql.as_str(), Parameters::None)?;
        let mut result = conn.query(
            "SELECT count(*)::BIGINT, count(i)::BIGINT, sum(s::INTEGER)::BIGINT FROM t",
            Parameters::None,
        )?;
        let chunk = result.next_chunk()?.expect("one row");
        let counts = (0..3)
            .map(|column| Ok(*chunk.get_vector_at::<i64>(column)?.reader()?.get(0)?.unwrap()))
            .collect::<crate::Result<Vec<_>>>()?;
        let expected_i = if columns == "(s)" { 0 } else { 3000 };
        assert_eq!(counts, [3000, expected_i, 3 * 999 * 1000 / 2], "{columns}");
    }
    Ok(())
}

/// Implements both `COPY ... TO` and `COPY ... FROM` for the same format name,
/// for [`CopyFunctionBuilder::with_to_and_from`].
struct EchoFormat;

impl CopyToFunctionCallbacks for EchoFormat {
    type InitData = Mutex<Option<File>>;
    type BindData = ();
    type BatchData = Vec<i64>;

    fn bind(&self, _context: &Context, input: CopyToBindInput<'_>) -> crate::Result<Self::BindData> {
        assert_eq!(input.column_count()?, input.len()?);
        assert_eq!(input.get_column(0)?.0, "i");
        assert!(!input.file_path()?.is_empty());
        assert_eq!(input.option_count()?, input.options()?.len());
        if input.option_count()? > 0 {
            let (name, value) = input.get_option(0)?;
            assert_eq!(name, "custom_option");
            assert_eq!(String::from_value(&value)?, Some("roundtrip".to_string()));
        }
        Ok(())
    }

    fn batch_size(
        &self,
        _context: &Context,
        _input: CopyToBatchSizeInput<'_, Self>,
    ) -> crate::Result<Option<NonZeroUsize>> {
        Ok(NonZeroUsize::new(1))
    }

    fn init(&self, context: &Context, input: CopyToInitInput<'_, Self>) -> crate::Result<Self::InitData> {
        let file_path = input.file_path()?;
        let fs = FileSystem::new(context)?;
        let file = FileBuilder::new(&fs, file_path)?.write().create().open()?;
        Ok(Mutex::new(Some(file)))
    }

    fn batch(
        &self,
        context: &Context,
        _input: CopyToBatchInput<'_, Self>,
        rows: &ColumnDataCollection<'_>,
    ) -> crate::Result<Self::BatchData> {
        let mut result = Vec::new();
        let mut scan = rows.to_scan(context)?;
        while let Some(chunk) = scan.next_chunk()? {
            let in_vector = chunk.get_vector_at::<i64>(0)?;
            result.extend(in_vector.reader()?.iter().flatten().copied());
        }
        Ok(result)
    }

    fn flush(
        &self,
        _context: &Context,
        input: CopyToFlushInput<'_, Self>,
        _rows: &ColumnDataCollection<'_>,
        batch_data: &mut Self::BatchData,
    ) -> crate::Result<()> {
        let init_data = input.init_data()?;
        let file = init_data.lock().unwrap();
        let file = file.as_ref().expect("file is open");
        for value in batch_data {
            let buffer = (value.to_string() + ",").into_bytes();
            file.write(&buffer)?;
        }
        Ok(())
    }

    fn finalize(&self, _context: &Context, input: CopyToFinalizeInput<'_, Self>) -> crate::Result<()> {
        let init_data = input.init_data()?;
        let file = init_data.lock().unwrap().take().expect("file is open");
        file.close()
    }
}

impl CopyToFileSizeCallbacks for EchoFormat {
    fn file_size(&self, input: CopyToFileSizeInput<'_, Self>) -> crate::Result<usize> {
        let file = input.init_data()?.lock().unwrap();
        Ok(file.as_ref().expect("file is open").tell()? as usize)
    }
}

impl CopyToStatisticsCallbacks for EchoFormat {
    fn statistics(
        &self,
        _context: &Context,
        _input: CopyToStatisticsInput<'_, Self>,
        _output: CopyToStatisticsOutput<'_>,
    ) -> crate::Result<()> {
        Ok(())
    }
}

impl TableFunctionCallbacks for EchoFormat {
    type BindData = ();
    type LocalState = usize;
    type GlobalState = ();

    fn bind(&self, _context: &Context, input: TableBindInput<'_>) -> crate::Result<Self::BindData> {
        let arguments = input.arguments();
        let path = arguments.arg(0)?.resolved_value::<String>()?.flatten();
        assert_eq!(path.as_deref(), Some("echo_in.txt"));
        let option = arguments.arg_by_name("custom_option")?.expect("declared option");
        assert_eq!(
            option.resolved_value::<String>()?.flatten().as_deref(),
            Some("roundtrip")
        );

        let expected = input.expected_columns()?;
        assert_eq!(expected.len(), 1);
        assert_eq!(expected[0].0, "i");
        input.add_result_column("i", &expected[0].1)
    }

    fn init_local_state(
        &self,
        _context: &Context,
        _input: TableInitLocalInput<'_, Self>,
    ) -> crate::Result<Option<Self::LocalState>> {
        Ok(Some(0))
    }

    fn exec(
        &self,
        _context: &Context,
        _input: TableExecInput<'_, Self>,
        local_state: Option<&mut Self::LocalState>,
        output: &mut DataChunk<'_>,
    ) -> crate::Result<DataSourceResult> {
        let produced = local_state.expect("local state must be set");
        let batch = if *produced == 0 { 2 } else { 0 };

        let mut vec = output.get_vector_at_mut::<i64>(0)?;
        vec.set_size(batch)?;
        for row in 0..batch {
            vec.writer()?.set(row, &((*produced + row) as i64))?;
        }

        *produced += batch;

        Ok(DataSourceResult::Implicit)
    }
}

#[test]
pub fn test_copy_to_and_from_function() -> crate::Result<()> {
    let env = Environment::new().expect("Failed to create environment");
    let instance = env
        .open(StorageLocation::InMemory)
        .expect("Failed to open in-memory database");
    let conn = instance.connect().expect("Failed to connect to database");

    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<String>("path"))
        .param(FunctionParameter::with_default("custom_option", String::new()));
    CopyFunctionBuilder::with_to_and_from(
        "echoformat",
        CopyToBuilder::new(),
        CopyFromBuilder::for_copy("read_echoformat", signature),
        EchoFormat,
    )
    .register(&conn)
    .expect("Failed to register combined copy function");

    conn.execute("CREATE TABLE t(i BIGINT)", Parameters::None)
        .expect("Failed to create table");

    conn.execute(
        "COPY t FROM 'echo_in.txt' (FORMAT echoformat, custom_option 'roundtrip')",
        Parameters::None,
    )
    .expect("Failed to execute COPY FROM query");

    conn.execute(
        "COPY (SELECT i FROM t) TO 'echo_out.txt' (FORMAT echoformat, USE_TMP_FILE FALSE, custom_option 'roundtrip')",
        Parameters::None,
    )
    .expect("Failed to execute COPY TO query");

    let output = fs::read_to_string("echo_out.txt").expect("Failed to read COPY output");
    assert_eq!(output, "0,1,");
    fs::remove_file("echo_out.txt").expect("Failed to remove COPY output");

    Ok(())
}

/// A fresh directory under the system temp dir, removed on drop.
struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("duckdb_neo_{name}_{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("Failed to create temp dir");
        TempDir(path)
    }

    fn join(&self, path: &str) -> String {
        self.0.join(path).to_str().unwrap().to_string()
    }

    /// The files under `dir`, relative to it.
    fn files(&self, dir: &str) -> Vec<String> {
        fn walk(root: &std::path::Path, path: &std::path::Path, out: &mut Vec<String>) {
            for entry in fs::read_dir(path).expect("Failed to read dir").flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    let relative = path.strip_prefix(root).unwrap().components();
                    out.push(
                        relative
                            .map(|c| c.as_os_str().to_str().unwrap())
                            .collect::<Vec<_>>()
                            .join("/"),
                    );
                }
            }
        }
        let root = self.0.join(dir);
        let mut out = Vec::new();
        walk(&root, &root, &mut out);
        out.sort();
        out
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// DuckDB only uses the file extension when it names the files itself, as with
/// `PER_THREAD_OUTPUT` or `PARTITION_BY`.
#[test]
pub fn test_copy_file_extension() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    // One file per directory or partition.
    conn.execute("SET threads = 1", Parameters::None)?;

    let to = CopyToBuilder::new().with_fallback_extension("echo");
    CopyFunctionBuilder::with_to("echo_ext", to, EchoFormat).register(&conn)?;
    CopyFunctionBuilder::with_to("echo_no_ext", CopyToBuilder::new(), EchoFormat).register(&conn)?;

    let dir = TempDir::new("copy_file_extension");
    let copy = |options: &str, target: &str| {
        conn.execute(
            format!(
                "COPY (SELECT i FROM range(4) t(i)) TO '{}' ({options})",
                dir.join(target)
            )
            .as_str(),
            Parameters::None,
        )
    };

    copy("FORMAT echo_ext, PER_THREAD_OUTPUT", "per_thread")?;
    assert_eq!(dir.files("per_thread"), ["data_0.echo"]);
    assert_eq!(
        fs::read_to_string(dir.join("per_thread/data_0.echo")).unwrap(),
        "0,1,2,3,"
    );

    // The FILE_EXTENSION option overrides it.
    copy(
        "FORMAT echo_ext, PER_THREAD_OUTPUT, FILE_EXTENSION 'other'",
        "overridden",
    )?;
    assert_eq!(dir.files("overridden"), ["data_0.other"]);

    // Without one, DuckDB names the files with a bare dot, which Windows strips.
    copy("FORMAT echo_no_ext, PER_THREAD_OUTPUT", "no_extension")?;
    let expected = if cfg!(windows) { "data_0" } else { "data_0." };
    assert_eq!(dir.files("no_extension"), [expected]);

    conn.execute(
        format!(
            "COPY (SELECT i % 2 AS p, i FROM range(4) t(i)) TO '{}' (FORMAT echo_ext, PARTITION_BY (p))",
            dir.join("partitioned")
        )
        .as_str(),
        Parameters::None,
    )?;
    assert_eq!(dir.files("partitioned"), ["p=0/data_0.echo", "p=1/data_0.echo"]);
    assert_eq!(
        fs::read_to_string(dir.join("partitioned/p=0/data_0.echo")).unwrap(),
        "0,2,"
    );

    Ok(())
}

#[test]
fn test_copy_file_size_rotates_files() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    conn.execute("SET threads = 1", Parameters::None)?;

    let to = CopyToBuilder::new().with_fallback_extension("echo").with_file_size();
    CopyFunctionBuilder::with_to("echo_sized", to, EchoFormat).register(&conn)?;
    CopyFunctionBuilder::with_to("echo_unsized", CopyToBuilder::new(), EchoFormat).register(&conn)?;

    let dir = TempDir::new("copy_file_size");
    let copy = |format: &str, target: &str| {
        conn.execute(
            format!(
                "COPY (SELECT i FROM range(5000) t(i)) TO '{}' (FORMAT {format}, FILE_SIZE_BYTES 10000)",
                dir.join(target)
            )
            .as_str(),
            Parameters::None,
        )
    };

    let error = copy("echo_unsized", "unsized").unwrap_err();
    assert!(error.message.contains("FILE_SIZE_BYTES not implemented"), "{error}");

    copy("echo_sized", "sized")?;
    let files = dir.files("sized");
    assert!(files.len() > 1, "{files:?}");
    let mut values = Vec::new();
    for (index, file) in files.iter().enumerate() {
        let output = fs::read_to_string(dir.join(&format!("sized/{file}"))).unwrap();
        // A file rotates once the reported size reaches the limit.
        if index + 1 < files.len() {
            assert!(output.len() >= 10000, "{file}: {} bytes", output.len());
        }
        values.extend(output.split_terminator(',').map(|value| value.parse::<i64>().unwrap()));
    }
    values.sort();
    assert_eq!(values, (0..5000).collect::<Vec<_>>());
    Ok(())
}
