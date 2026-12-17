use std::{
    num::NonZeroUsize,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
};

use crate::{
    DuckDBType, Parameters, Result,
    connection::{Connection, Context, SettingScope},
    data_chunk::DataChunk,
    data_source::{
        DataSourceBuilder, DataSourceCallbacks, DataSourceExecInput, DataSourceInitGlobalCallbacks,
        DataSourceInitGlobalInput, DataSourceInitLocalCallbacks, DataSourceInitLocalInput,
    },
    environment::{Environment, StorageLocation},
    error::Error,
    table_function::OrderPreservation,
    virtual_catalog::{
        AttachInput, ScanBindInput, Schema, SchemaFindInput, Table, TableBuilder, TableFindInput, TableScan,
        TableScanBuilder, VirtualCatalogBuilder, VirtualCatalogCallbacks, VirtualCatalogScanCallbacks,
    },
};

/// A database type whose `main.t` has BIGINT columns `c0, c1, ...`, read by the data source under test.
struct Host<S: DataSourceCallbacks> {
    columns: usize,
    projection_pushdown: bool,
    source: Box<dyn Fn() -> DataSourceBuilder<S> + Send + Sync>,
    bind: Box<dyn Fn() -> S::BindData + Send + Sync>,
}

struct HostDatabase<S: DataSourceCallbacks> {
    table: Table<Host<S>>,
    main: Schema<Host<S>>,
    _scan: TableScan<Host<S>>,
}

impl<S: DataSourceCallbacks> VirtualCatalogCallbacks for Host<S> {
    type CatalogState = HostDatabase<S>;
    type TransactionState = ();
    type SchemaState = ();
    type TableState = ();
    type ViewState = ();

    fn attach(&self, context: &Context, input: AttachInput<'_, Self>) -> Result<HostDatabase<S>> {
        let database = input.database();
        let scan = TableScanBuilder::new((self.source)())
            .with_projection_pushdown(self.projection_pushdown)
            .build(context, &database)?;
        let main = Schema::new(&database, "main", ())?;
        let mut table = TableBuilder::new("t").set_scan(&scan);
        for column in 0..self.columns {
            table = table.add_column(format!("c{column}"), i64::logical_type(context)?);
        }
        let table = table.build(&main, ())?;
        Ok(HostDatabase {
            table,
            main,
            _scan: scan,
        })
    }

    fn find_schema(&self, _context: &Context, input: SchemaFindInput<'_, Self>) -> Result<()> {
        if input.name()? == "main" {
            input.set(&input.catalog_state().main)?;
        }
        Ok(())
    }

    fn find_table(&self, _context: &Context, input: TableFindInput<'_, Self>) -> Result<()> {
        if input.name()? == "t" {
            input.set_table(&input.catalog_state().table)?;
        }
        Ok(())
    }
}

impl<S: DataSourceCallbacks> VirtualCatalogScanCallbacks for Host<S> {
    type ScanData = S::BindData;

    fn bind_scan(&self, _context: &Context, input: ScanBindInput<'_, Self>) -> Result<S::BindData> {
        // Lets a scan on several threads produce rows without a partition data callback.
        input.set_order(OrderPreservation::None)?;
        Ok((self.bind)())
    }
}

fn connect() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    Ok((env, conn))
}

fn attach<S: DataSourceCallbacks>(conn: &Connection, name: &str, host: Host<S>) -> Result<()> {
    VirtualCatalogBuilder::new(name, host).register(conn)?;
    conn.execute(format!("ATTACH 'x' AS {name} (TYPE {name})"), Parameters::None)?;
    Ok(())
}

fn query_i64(conn: &Connection, sql: &str) -> Result<Vec<i64>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut values = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        values.extend(
            chunk
                .get_vector_at::<i64>(0)?
                .reader()?
                .iter()
                .map(|value| *value.unwrap()),
        );
    }
    Ok(values)
}

/// Write `rows` to every column of `output`, as `row * 10 + <declared column index>`.
fn write_rows<T: DataSourceCallbacks + ?Sized>(
    input: &DataSourceExecInput<'_, T>,
    output: &mut DataChunk<'_>,
    rows: impl IntoIterator<Item = i64> + Clone,
) -> Result<()> {
    for column in 0..input.column_count()? {
        let declared = input.column_index(column)? as i64;
        let mut vector = output.get_vector_at_mut::<i64>(column)?;
        let rows: Vec<_> = rows.clone().into_iter().collect();
        vector.set_size(rows.len())?;
        let mut writer = vector.writer()?;
        for (row, value) in rows.into_iter().enumerate() {
            writer.set(row, &(value * 10 + declared))?;
        }
    }
    Ok(())
}

#[test]
fn test_exec_without_states() -> Result<()> {
    /// Produces `0..3` once per scan, keeping track in its bind data.
    struct Once;

    impl DataSourceCallbacks for Once {
        type BindData = AtomicBool;
        type GlobalState = ();
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
            local_state: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<()> {
            // Without `with_init_global` and `with_init_local`, neither state exists.
            assert!(input.global_state()?.is_none());
            assert!(local_state.is_none());
            if input.bind_data()?.swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            write_rows(&input, output, 0..3)
        }
    }

    let (_env, conn) = connect()?;
    let host = Host {
        columns: 1,
        projection_pushdown: false,
        source: Box::new(|| DataSourceBuilder::new(Once)),
        bind: Box::new(|| AtomicBool::new(false)),
    };
    attach(&conn, "once", host)?;

    assert_eq!(query_i64(&conn, "SELECT c0 FROM once.t")?, [0, 10, 20]);
    // Every scan is bound anew, with fresh bind data.
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM once.t")?, [3]);
    Ok(())
}

#[test]
fn test_init_global_and_local_scan_in_parallel() -> Result<()> {
    const BATCHES: usize = 64;
    const ROWS_PER_BATCH: i64 = 100;

    struct Parallel {
        bound_with: usize,
        local_inits: Arc<AtomicUsize>,
        batches_per_local: Arc<Mutex<Vec<usize>>>,
    }

    /// Counts the batches one thread produced; reported when the thread's state is dropped.
    struct Local {
        batches: usize,
        report: Arc<Mutex<Vec<usize>>>,
    }

    impl Drop for Local {
        fn drop(&mut self) {
            self.report.lock().unwrap().push(self.batches);
        }
    }

    impl DataSourceCallbacks for Parallel {
        type BindData = usize;
        type GlobalState = AtomicUsize;
        type LocalState = Local;

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
            local_state: Option<&mut Local>,
            output: &mut DataChunk<'_>,
        ) -> Result<()> {
            assert_eq!(*input.bind_data()?, self.bound_with);
            let batch = input.global_state()?.unwrap().fetch_add(1, Ordering::SeqCst);
            if batch >= BATCHES {
                return Ok(());
            }
            local_state.unwrap().batches += 1;
            let start = batch as i64 * ROWS_PER_BATCH;
            write_rows(&input, output, start..start + ROWS_PER_BATCH)
        }
    }

    impl DataSourceInitGlobalCallbacks for Parallel {
        fn init_global(&self, _: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicUsize> {
            assert_eq!(*input.bind_data()?, self.bound_with);
            input.set_max_threads(NonZeroUsize::new(4).unwrap())?;
            Ok(AtomicUsize::new(0))
        }
    }

    impl DataSourceInitLocalCallbacks for Parallel {
        fn init_local(&self, _: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<Local> {
            assert_eq!(*input.bind_data()?, self.bound_with);
            // The global state is created first.
            assert!(input.global_state()?.is_some());
            self.local_inits.fetch_add(1, Ordering::SeqCst);
            Ok(Local {
                batches: 0,
                report: self.batches_per_local.clone(),
            })
        }
    }

    let (_env, conn) = connect()?;
    conn.config()?.set_text("threads", "4", SettingScope::Default)?;
    let local_inits = Arc::new(AtomicUsize::new(0));
    let batches_per_local = Arc::new(Mutex::new(Vec::new()));
    let (inits, batches) = (local_inits.clone(), batches_per_local.clone());
    let host = Host {
        columns: 1,
        projection_pushdown: false,
        source: Box::new(move || {
            let source = Parallel {
                bound_with: 7,
                local_inits: inits.clone(),
                batches_per_local: batches.clone(),
            };
            DataSourceBuilder::new(source).with_init_global().with_init_local()
        }),
        bind: Box::new(|| 7),
    };
    attach(&conn, "parallel", host)?;

    let rows = query_i64(&conn, "SELECT c0 FROM parallel.t ORDER BY c0")?;
    let total = BATCHES as i64 * ROWS_PER_BATCH;
    assert_eq!(rows, (0..total).map(|row| row * 10).collect::<Vec<_>>());

    // Each thread scanning gets a local state of its own; together they produced every batch.
    let inits = local_inits.load(Ordering::SeqCst);
    assert!((2..=4).contains(&inits), "{inits} local states");
    let batches = batches_per_local.lock().unwrap();
    assert_eq!(batches.len(), inits);
    assert_eq!(batches.iter().sum::<usize>(), BATCHES);
    Ok(())
}

#[test]
fn test_inputs_report_the_projected_columns() -> Result<()> {
    /// The callback, and the bind-declared columns its input reported.
    type Seen = Arc<Mutex<Vec<(&'static str, Vec<usize>)>>>;

    struct Projected {
        seen: Seen,
    }

    fn columns(count: usize, index: impl Fn(usize) -> Result<usize>) -> Result<Vec<usize>> {
        (0..count).map(index).collect()
    }

    impl DataSourceCallbacks for Projected {
        type BindData = ();
        type GlobalState = AtomicBool;
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            input: DataSourceExecInput<'_, Self>,
            _: Option<&mut ()>,
            output: &mut DataChunk<'_>,
        ) -> Result<()> {
            let seen = columns(input.column_count()?, |index| input.column_index(index))?;
            assert_eq!(output.col_count(), seen.len());
            self.seen.lock().unwrap().push(("exec", seen));
            if input.global_state()?.unwrap().swap(true, Ordering::SeqCst) {
                return Ok(());
            }
            write_rows(&input, output, 0..2)
        }
    }

    impl DataSourceInitGlobalCallbacks for Projected {
        fn init_global(&self, _: &Context, input: DataSourceInitGlobalInput<'_, Self>) -> Result<AtomicBool> {
            let seen = columns(input.column_count()?, |index| input.column_index(index))?;
            self.seen.lock().unwrap().push(("init_global", seen));
            Ok(AtomicBool::new(false))
        }
    }

    impl DataSourceInitLocalCallbacks for Projected {
        fn init_local(&self, _: &Context, input: DataSourceInitLocalInput<'_, Self>) -> Result<()> {
            let seen = columns(input.column_count()?, |index| input.column_index(index))?;
            self.seen.lock().unwrap().push(("init_local", seen));
            Ok(())
        }
    }

    let (_env, conn) = connect()?;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = seen.clone();
    let host = Host {
        columns: 3,
        projection_pushdown: true,
        source: Box::new(move || {
            let source = Projected { seen: recorded.clone() };
            DataSourceBuilder::new(source).with_init_global().with_init_local()
        }),
        bind: Box::new(|| ()),
    };
    attach(&conn, "projected", host)?;

    // Column c of row r carries r * 10 + c, so c2 - c0 is 2 on every row.
    assert_eq!(query_i64(&conn, "SELECT c2 - c0 FROM projected.t")?, [2, 2]);
    let seen = seen.lock().unwrap();
    let callbacks: Vec<_> = seen.iter().map(|(callback, _)| *callback).collect();
    assert_eq!(callbacks[..2], ["init_global", "init_local"]);
    assert!(
        callbacks[2..].iter().all(|callback| *callback == "exec"),
        "{callbacks:?}"
    );
    for (callback, columns) in seen.iter() {
        assert_eq!(columns.len(), 2, "{callback}");
        assert!(columns.contains(&0) && columns.contains(&2), "{callback}: {columns:?}");
    }
    Ok(())
}

#[test]
fn test_callback_errors_fail_the_query() -> Result<()> {
    #[derive(Clone, Copy)]
    enum Fail {
        InitGlobal,
        InitLocal,
        ExecPanic,
    }

    struct Failing(Fail);

    impl DataSourceCallbacks for Failing {
        type BindData = ();
        type GlobalState = ();
        type LocalState = ();

        fn exec(
            &self,
            _: &Context,
            _: DataSourceExecInput<'_, Self>,
            _: Option<&mut ()>,
            _: &mut DataChunk<'_>,
        ) -> Result<()> {
            match self.0 {
                Fail::ExecPanic => panic!("exec panicked"),
                _ => Ok(()),
            }
        }
    }

    impl DataSourceInitGlobalCallbacks for Failing {
        fn init_global(&self, _: &Context, _: DataSourceInitGlobalInput<'_, Self>) -> Result<()> {
            match self.0 {
                Fail::InitGlobal => Err(Error::invalid_input("init global failed")),
                _ => Ok(()),
            }
        }
    }

    impl DataSourceInitLocalCallbacks for Failing {
        fn init_local(&self, _: &Context, _: DataSourceInitLocalInput<'_, Self>) -> Result<()> {
            match self.0 {
                Fail::InitLocal => Err(Error::invalid_input("init local failed")),
                _ => Ok(()),
            }
        }
    }

    for (name, fail, message) in [
        ("fail_global", Fail::InitGlobal, "init global failed"),
        ("fail_local", Fail::InitLocal, "init local failed"),
        ("fail_exec", Fail::ExecPanic, "Panic occurred: exec panicked"),
    ] {
        let (_env, conn) = connect()?;
        let host = Host {
            columns: 1,
            projection_pushdown: false,
            source: Box::new(move || {
                DataSourceBuilder::new(Failing(fail))
                    .with_init_global()
                    .with_init_local()
            }),
            bind: Box::new(|| ()),
        };
        attach(&conn, name, host)?;
        let error = query_i64(&conn, &format!("SELECT c0 FROM {name}.t")).unwrap_err();
        assert!(error.message.contains(message), "{name}: {error}");
    }
    Ok(())
}
