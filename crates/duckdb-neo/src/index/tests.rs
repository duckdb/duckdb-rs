use std::sync::{
    Arc, Mutex, MutexGuard,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use super::*;
use crate::{
    AsRaw, DuckDBType, Error, Parameters,
    connection::{Connection, Context},
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    instance::Instance,
    types::List,
    vector::CombinedVectorIterator,
};

const EQUAL: u64 = 7;
const EQUAL_FLIPPED: u64 = 8;
const IN_LIST: u64 = 9;
const GREATER_EQUAL: u64 = 10;
const LESS_EQUAL: u64 = 11;

/// What a [`TestIndex`] saw, and how it should behave.
#[derive(Default)]
struct Record {
    creates: AtomicUsize,
    state_drops: AtomicUsize,
    index_type_drops: AtomicUsize,
    clears: AtomicUsize,
    sizes: AtomicUsize,
    scans: AtomicUsize,
    scan_calls: AtomicUsize,
    scan_drops: AtomicUsize,
    declines: AtomicUsize,
    table_rows: AtomicUsize,
    row_limit: Mutex<Option<usize>>,
    created: Mutex<Vec<String>>,
    strategy_ids: Mutex<Vec<u64>>,
    fail_create: AtomicBool,
    fail_append: AtomicBool,
    fail_delete: AtomicBool,
    fail_clear: AtomicBool,
    fail_scan_init: AtomicBool,
    fail_scan: AtomicBool,
    panic_append: AtomicBool,
    /// The rows of the index changed last.
    rows: Mutex<Vec<(i32, i64)>>,
}

impl Record {
    fn rows(&self) -> MutexGuard<'_, Vec<(i32, i64)>> {
        self.rows.lock().unwrap()
    }

    fn strategy_ids(&self) -> Vec<u64> {
        self.strategy_ids.lock().unwrap().clone()
    }
}

fn count(counter: &AtomicUsize) -> usize {
    counter.load(Ordering::SeqCst)
}

fn bump(counter: &AtomicUsize) {
    counter.fetch_add(1, Ordering::SeqCst);
}

fn fail_if(flag: &AtomicBool, message: &str) -> Result<()> {
    match flag.load(Ordering::SeqCst) {
        true => Err(Error::invalid_input(message)),
        false => Ok(()),
    }
}

struct TestIndex(Arc<Record>);

impl Drop for TestIndex {
    fn drop(&mut self) {
        bump(&self.0.index_type_drops);
    }
}

struct TestState {
    rows: Vec<(i32, i64)>,
    record: Arc<Record>,
}

impl Drop for TestState {
    fn drop(&mut self) {
        bump(&self.record.state_drops);
    }
}

struct TestScan {
    row_ids: std::vec::IntoIter<i64>,
    record: Arc<Record>,
}

impl Drop for TestScan {
    fn drop(&mut self) {
        bump(&self.record.scan_drops);
    }
}

impl IndexTypeCallbacks for TestIndex {
    type State = TestState;

    fn create(&self, input: IndexCreateInput<'_>) -> Result<TestState> {
        // SAFETY: the handle is only compared.
        assert!(!unsafe { input.get_raw() }.is_null());
        fail_if(&self.0.fail_create, "create failed")?;
        bump(&self.0.creates);

        let mut created = vec![input.name()?.to_owned()];
        for index in 0..input.key_count()? {
            created.push(input.key_type(index)?.to_text()?);
        }
        assert!(input.key_type(input.key_count()?).is_err());
        for (name, value) in input.options()? {
            created.push(format!("{name}={}", value.dbg_string()?));
        }
        if let Some(width) = input.option("WIDTH")? {
            assert_eq!(width.get::<i32>()?, Some(4));
        }
        assert!(input.option("missing")?.is_none());
        *self.0.created.lock().unwrap() = created;

        Ok(TestState {
            rows: vec![],
            record: self.0.clone(),
        })
    }

    fn append(&self, input: IndexAppendInput<'_>, state: &mut TestState) -> Result<()> {
        fail_if(&self.0.fail_append, "append failed")?;
        assert!(!self.0.panic_append.load(Ordering::SeqCst), "append panicked");

        let keys = input.keys().get_vector_at::<i32>(0)?.reader()?;
        for (key, row_id) in CombinedVectorIterator::new((keys, input.row_ids().reader()?))? {
            state.rows.push((*key.unwrap(), *row_id.unwrap()));
        }
        self.0.rows().clone_from(&state.rows);
        Ok(())
    }

    fn delete(&self, input: IndexDeleteInput<'_>, state: &mut TestState) -> Result<()> {
        fail_if(&self.0.fail_delete, "delete failed")?;
        let keys = input.keys().get_vector_at::<i32>(0)?.reader()?;
        for (key, row_id) in CombinedVectorIterator::new((keys, input.row_ids().reader()?))? {
            let row = (*key.unwrap(), *row_id.unwrap());
            state.rows.retain(|held| *held != row);
        }
        self.0.rows().clone_from(&state.rows);
        Ok(())
    }

    fn clear(&self, input: IndexClearInput<'_>, state: &mut TestState) -> Result<()> {
        assert!(!input.name()?.is_empty());
        bump(&self.0.clears);
        state.rows.clear();
        fail_if(&self.0.fail_clear, "clear failed")
    }
}

impl IndexTypeSizeCallback for TestIndex {
    fn size(&self, _input: IndexSizeInput<'_>, state: &TestState) -> Result<usize> {
        bump(&self.0.sizes);
        Ok(size_of_val(state.rows.as_slice()))
    }
}

impl IndexTypeScanCallbacks for TestIndex {
    type ScanState = TestScan;

    fn scan_init(
        &self,
        context: &Context,
        input: IndexScanInitInput<'_>,
        state: &TestState,
    ) -> Result<Option<TestScan>> {
        // SAFETY: the handle is only compared.
        assert!(!unsafe { context.get_raw() }.is_null());
        fail_if(&self.0.fail_scan_init, "scan init failed")?;
        self.0.table_rows.store(input.table_row_count()?, Ordering::SeqCst);

        let scan_keys = input.scan_keys()?;
        assert!(scan_keys.len() > 0);
        let mut strategy_ids = vec![];
        let mut lookup = None;
        for scan_key in scan_keys {
            assert_eq!(scan_key.key_index()?, 0);
            assert_eq!(scan_key.argument_count()?, 1);
            assert!(scan_key.argument(1).is_err());

            let strategy_id = scan_key.strategy_id()?;
            strategy_ids.push(strategy_id);
            match strategy_id {
                EQUAL | EQUAL_FLIPPED => {
                    assert!(!scan_key.is_optional()?);
                    lookup = Some(vec![scan_key.argument(0)?.get::<i32>()?.unwrap()]);
                }
                IN_LIST => {
                    let elements = scan_key.argument(0)?.children()?;
                    let elements = elements.iter().filter_map(|value| value.get::<i32>().transpose());
                    lookup = Some(elements.collect::<Result<_>>()?);
                }
                _ => {}
            }
        }
        *self.0.strategy_ids.lock().unwrap() = strategy_ids;

        let Some(keys) = lookup else {
            bump(&self.0.declines);
            return Ok(None);
        };

        bump(&self.0.scans);
        let row_ids: Vec<i64> = state
            .rows
            .iter()
            .filter(|(key, _)| keys.contains(key))
            .map(|(_, row_id)| *row_id)
            .collect();
        Ok(Some(TestScan {
            row_ids: row_ids.into_iter(),
            record: self.0.clone(),
        }))
    }

    fn row_limit(
        &self,
        _context: &Context,
        input: IndexScanInitInput<'_>,
        state: &TestState,
        scan_state: &TestScan,
    ) -> Result<Option<usize>> {
        assert!(input.scan_keys()?.len() > 0);
        assert!(scan_state.row_ids.len() <= state.rows.len());
        Ok(*self.0.row_limit.lock().unwrap())
    }

    fn scan(
        &self,
        _context: &Context,
        input: IndexScanInput<'_>,
        _state: &TestState,
        scan_state: &mut TestScan,
        output: &mut IndexScanOutput<'_>,
    ) -> Result<()> {
        assert_eq!(input.key_count()?, 1);
        bump(&self.0.scan_calls);
        fail_if(&self.0.fail_scan, "scan failed")?;

        let capacity = output.remaining();
        let written = output.write_iter(&mut scan_state.row_ids);
        assert_eq!(output.written(), written);
        assert_eq!(output.remaining(), capacity - written);
        Ok(())
    }
}

fn setup() -> Result<(Instance, Connection, Arc<Record>)> {
    let instance = Environment::new()?.open(StorageLocation::InMemory)?;
    let record = Arc::new(Record::default());
    IndexTypeBuilder::new("test", TestIndex(record.clone()))
        .with_size()
        .with_scan([
            IndexFilterStrategy::new(EQUAL, "="),
            IndexFilterStrategy::new(EQUAL_FLIPPED, "=").key_argument(1),
            IndexFilterStrategy::new(IN_LIST, "list_contains").key_argument(1),
            IndexFilterStrategy::new(GREATER_EQUAL, ">="),
            IndexFilterStrategy::new(LESS_EQUAL, "<="),
        ])
        .register(&instance)?;
    let conn = instance.connect()?;
    Ok((instance, conn, record))
}

/// As [`setup`], with an index on `k`, which holds 0 to 99 and a NULL.
fn setup_table() -> Result<(Instance, Connection, Arc<Record>)> {
    let (instance, conn, record) = setup()?;
    execute(
        &conn,
        "CREATE TABLE tbl AS SELECT i::INTEGER k, i::INTEGER * 2 v FROM range(100) t(i)",
    )?;
    execute(&conn, "INSERT INTO tbl VALUES (NULL, -1)")?;
    execute(&conn, "CREATE INDEX idx ON tbl USING test (k)")?;
    Ok((instance, conn, record))
}

fn execute(conn: &Connection, sql: &str) -> Result<()> {
    conn.execute(sql, Parameters::None).map(drop)
}

fn values(conn: &Connection, sql: &str) -> Result<Vec<i32>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut values = vec![];
    while let Some(chunk) = result.next_chunk()? {
        values.extend(chunk.get_vector_at::<i32>(0)?.reader()?.iter().flatten());
    }
    values.sort_unstable();
    Ok(values)
}

#[test]
fn index_follows_its_table() -> Result<()> {
    let (_instance, conn, record) = setup()?;
    execute(&conn, "CREATE TABLE tbl (i INTEGER)")?;
    execute(&conn, "INSERT INTO tbl VALUES (1), (2), (NULL), (3)")?;
    execute(
        &conn,
        "CREATE INDEX idx ON tbl USING test (i) WITH (width = 4, label = 'x')",
    )?;

    let created = record.created.lock().unwrap().clone();
    assert_eq!(created[..2], ["idx", "INTEGER"]);
    assert!(
        created[2].starts_with("label=") && created[3].starts_with("width="),
        "{created:?}"
    );
    assert_eq!(*record.rows(), [(1, 0), (2, 1), (3, 3)]);
    assert!(count(&record.sizes) > 0);

    execute(&conn, "INSERT INTO tbl VALUES (10), (NULL)")?;
    execute(&conn, "DELETE FROM tbl WHERE i = 2")?;
    assert_eq!(*record.rows(), [(1, 0), (3, 3), (10, 4)]);
    Ok(())
}

#[test]
fn states_and_index_type_are_dropped_once() -> Result<()> {
    let (instance, conn, record) = setup()?;
    execute(&conn, "CREATE TABLE tbl (i INTEGER)")?;
    execute(&conn, "CREATE INDEX dropped ON tbl USING test (i)")?;
    execute(&conn, "CREATE INDEX kept ON tbl USING test (i)")?;

    record.fail_clear.store(true, Ordering::SeqCst);
    execute(&conn, "DROP INDEX dropped")?;
    assert_eq!((count(&record.clears), count(&record.state_drops)), (1, 1));
    assert_eq!(count(&record.index_type_drops), 0);

    drop(conn);
    drop(instance);
    assert_eq!((count(&record.creates), count(&record.state_drops)), (2, 2));
    assert_eq!(count(&record.index_type_drops), 1);
    Ok(())
}

#[test]
fn callback_errors_fail_the_statement() -> Result<()> {
    let (_instance, conn, record) = setup()?;
    execute(&conn, "CREATE TABLE tbl AS SELECT 1 i")?;
    let create = "CREATE INDEX idx ON tbl USING test (i)";

    record.fail_create.store(true, Ordering::SeqCst);
    let error = execute(&conn, create).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("create failed"), "{}", error.message);
    assert_eq!(count(&record.state_drops), 0);
    record.fail_create.store(false, Ordering::SeqCst);

    record.fail_append.store(true, Ordering::SeqCst);
    assert!(execute(&conn, create).unwrap_err().message.contains("append failed"));
    assert_eq!(count(&record.state_drops), 1);
    record.fail_append.store(false, Ordering::SeqCst);

    execute(&conn, create)?;
    record.fail_append.store(true, Ordering::SeqCst);
    assert!(
        execute(&conn, "INSERT INTO tbl VALUES (2)")
            .unwrap_err()
            .message
            .contains("append failed")
    );
    assert_eq!(values(&conn, "SELECT i FROM tbl")?, [1]);

    record.fail_delete.store(true, Ordering::SeqCst);
    let error = execute(&conn, "DELETE FROM tbl").unwrap_err();
    assert_eq!(error.code, DuckDBError::RuntimeFatal);
    assert!(error.message.contains("delete failed"), "{}", error.message);
    Ok(())
}

#[test]
fn a_panic_is_an_error() -> Result<()> {
    let (instance, conn, record) = setup()?;
    execute(&conn, "CREATE TABLE tbl AS SELECT 1 i")?;
    record.panic_append.store(true, Ordering::SeqCst);
    let error = execute(&conn, "CREATE INDEX idx ON tbl USING test (i)").unwrap_err();
    assert!(error.message.contains("append panicked"), "{}", error.message);

    drop(conn);
    drop(instance);
    assert_eq!((count(&record.creates), count(&record.state_drops)), (1, 1));
    Ok(())
}

#[test]
fn scans_answer_filters() -> Result<()> {
    let (_instance, conn, record) = setup_table()?;

    assert_eq!(values(&conn, "SELECT v FROM tbl WHERE k = 42")?, [84]);
    assert_eq!(record.strategy_ids(), [EQUAL]);
    assert_eq!(count(&record.table_rows), 101);

    assert_eq!(values(&conn, "SELECT v FROM tbl WHERE k IN (42, NULL, 7)")?, [14, 84]);
    assert_eq!(record.strategy_ids(), [IN_LIST]);
    let scans = count(&record.scans);
    assert!(scans >= 2);
    assert_eq!(count(&record.scan_drops), scans);

    assert_eq!(values(&conn, "SELECT v FROM tbl WHERE k BETWEEN 40 AND 41")?, [80, 82]);
    assert_eq!(record.strategy_ids(), [GREATER_EQUAL, LESS_EQUAL]);
    assert!(count(&record.declines) > 0);
    assert_eq!(count(&record.scans), scans);
    Ok(())
}

#[test]
fn a_scan_continues_over_several_vectors() -> Result<()> {
    let (_instance, conn, record) = setup()?;
    execute(
        &conn,
        "CREATE TABLE tbl AS SELECT 1 k, i::INTEGER v FROM range(5000) t(i)",
    )?;
    execute(&conn, "INSERT INTO tbl VALUES (2, -1)")?;
    execute(&conn, "CREATE INDEX idx ON tbl USING test (k)")?;

    let expected: Vec<i32> = (0..5000).collect();
    assert_eq!(values(&conn, "SELECT v FROM tbl WHERE k = 1")?, expected);
    // Three vectors of row ids and an empty one, for every scan.
    assert_eq!(count(&record.scan_calls), 4 * count(&record.scans));

    *record.row_limit.lock().unwrap() = Some(10);
    let (scans, calls) = (count(&record.scans), count(&record.scan_calls));
    assert_eq!(values(&conn, "SELECT v FROM tbl WHERE k = 1")?, expected);
    assert_eq!(count(&record.scan_calls) - calls, count(&record.scans) - scans);
    assert_eq!(count(&record.scan_drops), count(&record.scans));
    Ok(())
}

#[test]
fn scan_errors_fail_the_query() -> Result<()> {
    let (_instance, conn, record) = setup_table()?;
    let query = "SELECT v FROM tbl WHERE k = 42";

    record.fail_scan_init.store(true, Ordering::SeqCst);
    assert!(values(&conn, query).unwrap_err().message.contains("scan init failed"));
    record.fail_scan_init.store(false, Ordering::SeqCst);

    record.fail_scan.store(true, Ordering::SeqCst);
    assert!(values(&conn, query).unwrap_err().message.contains("scan failed"));
    record.fail_scan.store(false, Ordering::SeqCst);

    assert_eq!(values(&conn, query)?, [84]);
    assert_eq!(count(&record.scan_drops), count(&record.scans));
    Ok(())
}

#[test]
fn strategies_match_schema_and_argument_types() -> Result<()> {
    let instance = Environment::new()?.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    let record = Arc::new(Record::default());
    IndexTypeBuilder::new("typed", TestIndex(record.clone()))
        .with_scan([
            IndexFilterStrategy::new(1, "=").function_schema("elsewhere"),
            IndexFilterStrategy::new(2, "=").argument_types([None, Some(String::logical_type(&conn)?)]),
            IndexFilterStrategy::new(EQUAL, "=")
                .function_schema("main")
                .argument_types([None, Some(i32::logical_type(&conn)?)]),
            IndexFilterStrategy::new(IN_LIST, "list_contains")
                .key_argument(1)
                .argument_types([Some(List::<i32>::logical_type(&conn)?), None]),
        ])
        .register(&instance)?;
    execute(&conn, "CREATE TABLE tbl AS SELECT i::INTEGER k FROM range(100) t(i)")?;
    execute(&conn, "CREATE INDEX idx ON tbl USING typed (k)")?;

    assert_eq!(values(&conn, "SELECT k FROM tbl WHERE k = 42")?, [42]);
    assert_eq!(record.strategy_ids(), [EQUAL]);
    assert_eq!(values(&conn, "SELECT k FROM tbl WHERE k IN (3, 42)")?, [3, 42]);
    assert_eq!(record.strategy_ids(), [IN_LIST]);
    Ok(())
}

#[test]
fn registration_refuses_bad_names_and_strategies() -> Result<()> {
    let (instance, _conn, _) = setup()?;
    let builder = |name: &str| IndexTypeBuilder::new(name, TestIndex(Arc::default()));

    assert!(builder("").register(&instance).is_err());
    assert!(builder("ART").register(&instance).is_err());
    assert!(builder("TEST").register(&instance).is_err());
    assert!(
        builder("unnamed")
            .with_scan([IndexFilterStrategy::new(0, "")])
            .register(&instance)
            .is_err()
    );
    let twice = [IndexFilterStrategy::new(0, "="), IndexFilterStrategy::new(1, "=")];
    assert!(builder("twice").with_scan(twice).register(&instance).is_err());

    let record = Arc::new(Record::default());
    drop(IndexTypeBuilder::new("unused", TestIndex(record.clone())));
    assert_eq!(count(&record.index_type_drops), 1);
    Ok(())
}

/// The callbacks that change an index hold its state exclusively, which `&mut State` relies on.
#[test]
fn changes_exclude_every_other_callback() -> Result<()> {
    struct Exclusive(Arc<AtomicUsize>);

    #[derive(Default)]
    struct Usage {
        changing: AtomicBool,
        reading: AtomicUsize,
    }

    impl Usage {
        fn change(&self) {
            assert!(!self.changing.swap(true, Ordering::SeqCst));
            assert_eq!(count(&self.reading), 0);
            std::thread::yield_now();
            assert_eq!(count(&self.reading), 0);
            self.changing.store(false, Ordering::SeqCst);
        }

        fn read(&self) {
            bump(&self.reading);
            std::thread::yield_now();
            assert!(!self.changing.load(Ordering::SeqCst));
            self.reading.fetch_sub(1, Ordering::SeqCst);
        }
    }

    impl IndexTypeCallbacks for Exclusive {
        type State = Usage;

        fn create(&self, _input: IndexCreateInput<'_>) -> Result<Usage> {
            Ok(Usage::default())
        }

        fn append(&self, _input: IndexAppendInput<'_>, state: &mut Usage) -> Result<()> {
            state.change();
            Ok(())
        }

        fn delete(&self, _input: IndexDeleteInput<'_>, state: &mut Usage) -> Result<()> {
            state.change();
            Ok(())
        }

        fn clear(&self, _input: IndexClearInput<'_>, state: &mut Usage) -> Result<()> {
            state.change();
            Ok(())
        }
    }

    impl IndexTypeScanCallbacks for Exclusive {
        type ScanState = ();

        fn scan_init(&self, _context: &Context, _input: IndexScanInitInput<'_>, state: &Usage) -> Result<Option<()>> {
            bump(&self.0);
            state.read();
            Ok(None)
        }

        fn scan(
            &self,
            _context: &Context,
            _input: IndexScanInput<'_>,
            _state: &Usage,
            _scan_state: &mut (),
            _output: &mut IndexScanOutput<'_>,
        ) -> Result<()> {
            unreachable!("every scan is declined")
        }
    }

    let instance = Environment::new()?.open(StorageLocation::InMemory)?;
    let scans = Arc::new(AtomicUsize::new(0));
    IndexTypeBuilder::new("exclusive", Exclusive(scans.clone()))
        .with_scan([IndexFilterStrategy::new(0, "=")])
        .register(&instance)?;
    execute(&instance.connect()?, "CREATE TABLE tbl AS SELECT 0 i")?;
    execute(&instance.connect()?, "CREATE INDEX idx ON tbl USING exclusive (i)")?;

    std::thread::scope(|scope| {
        let workers: Vec<_> = (1..=4)
            .map(|worker| {
                let conn = instance.connect()?;
                Ok(scope.spawn(move || -> Result<()> {
                    for _ in 0..50 {
                        execute(&conn, &format!("INSERT INTO tbl VALUES ({worker})"))?;
                        values(&conn, "SELECT i FROM tbl WHERE i = 0")?;
                        execute(&conn, &format!("DELETE FROM tbl WHERE i = {worker}"))?;
                    }
                    Ok(())
                }))
            })
            .collect::<Result<_>>()?;
        workers.into_iter().try_for_each(|worker| worker.join().unwrap())
    })?;
    assert!(count(&scans) > 0);
    Ok(())
}

/// A state without data skips the pointer DuckDB carries, but is still dropped.
#[test]
fn zero_sized_states_work() -> Result<()> {
    static DROPS: AtomicUsize = AtomicUsize::new(0);

    struct Marker;
    impl Drop for Marker {
        fn drop(&mut self) {
            bump(&DROPS);
        }
    }

    struct Stateless;
    impl IndexTypeCallbacks for Stateless {
        type State = Marker;

        fn create(&self, _input: IndexCreateInput<'_>) -> Result<Marker> {
            Ok(Marker)
        }

        fn append(&self, _input: IndexAppendInput<'_>, _state: &mut Marker) -> Result<()> {
            Ok(())
        }

        fn delete(&self, _input: IndexDeleteInput<'_>, _state: &mut Marker) -> Result<()> {
            Ok(())
        }

        fn clear(&self, _input: IndexClearInput<'_>, _state: &mut Marker) -> Result<()> {
            Ok(())
        }
    }

    let instance = Environment::new()?.open(StorageLocation::InMemory)?;
    IndexTypeBuilder::new("stateless", Stateless).register(&instance)?;
    let conn = instance.connect()?;
    execute(&conn, "CREATE TABLE tbl AS SELECT 1 i")?;
    execute(&conn, "CREATE INDEX idx ON tbl USING stateless (i)")?;
    assert_eq!(values(&conn, "SELECT i FROM tbl WHERE i = 1")?, [1]);
    execute(&conn, "DROP INDEX idx")?;
    assert_eq!(count(&DROPS), 1);
    Ok(())
}

#[test]
fn output_takes_what_fits() {
    let mut row_ids = [std::mem::MaybeUninit::uninit(); 4];
    let mut output = IndexScanOutput::new(&mut row_ids);
    assert_eq!(output.write(&[1, 2, 3]), 3);

    let mut rest = 4..7;
    assert_eq!(output.write_iter(&mut rest), 1);
    assert_eq!((output.written(), output.remaining()), (4, 0));
    assert_eq!(rest, 5..7);
    assert_eq!(output.write(&[8]), 0);
}
