use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock, PoisonError,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    },
};

use crate::{
    DuckDBType, Parameters, Result,
    connection::{Connection, Context},
    data_chunk::DataChunk,
    data_source::{DataSourceBuilder, DataSourceCallbacks, DataSourceInitGlobalCallbacks, ExecInfo, InitGlobalInfo},
    environment::{Environment, StorageLocation},
    error::{DuckDBError, Error},
    table_function::OrderPreservation,
    virtual_catalog::{
        AttachHandle, EntryKind, ScanBindHandle, Schema, SchemaCreateHandle, SchemaDropHandle, SchemaFindHandle,
        SchemaListHandle, Table, TableBuilder, TableCreateHandle, TableDropHandle, TableFindHandle, TableListHandle,
        TableScan, TableScanBuilder, TransactionBeginHandle, View, ViewBuilder, ViewCreateHandle, ViewDropHandle,
        VirtualCatalogBuilder, VirtualCatalogCallbacks, VirtualCatalogCreateSchemaCallbacks,
        VirtualCatalogCreateTableCallbacks, VirtualCatalogCreateViewCallbacks, VirtualCatalogDropSchemaCallbacks,
        VirtualCatalogDropTableCallbacks, VirtualCatalogDropViewCallbacks, VirtualCatalogListCallbacks,
        VirtualCatalogScanCallbacks, VirtualCatalogTransactionCallbacks,
    },
};

/// What the virtual catalog saw, for the test to assert on once a statement returned.
#[derive(Debug, Default)]
struct Observed {
    attached_name: String,
    attached_path: String,
    attached_read_only: bool,
    option_rows: Option<i64>,
    user_data_tag: String,

    live_databases: i64,
    live_transactions: i64,
    live_tables: i64,
    begins: usize,
    commits: usize,
    rollbacks: usize,
    read_only_begins: usize,
    auto_commit_begins: usize,
    lookups_in_transaction: usize,
    table_lists: usize,
    view_lists: usize,
    scan_binds: usize,
    scanned_columns: usize,

    created_columns: Vec<String>,
    built_columns: Vec<String>,
    created_constraints: Vec<String>,
    created_view_query: String,
    created_view_aliases: Vec<String>,
    cascade_drops: usize,
}

#[derive(Debug, Clone, Default)]
struct Shared(Arc<Mutex<Observed>>);

impl Shared {
    fn get(&self) -> MutexGuard<'_, Observed> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn connect() -> Result<Connection> {
    Environment::new()?.open(StorageLocation::InMemory)?.connect()
}

fn query_i64(conn: &Connection, sql: &str) -> Result<i64> {
    let chunk = conn.query(sql, Parameters::None)?.next_chunk()?.expect("a row");
    let value = *chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.expect("a value");
    Ok(value)
}

fn execute(conn: &Connection, sql: &str) -> Result<()> {
    conn.execute(sql, Parameters::None).map(|_| ())
}

#[track_caller]
fn assert_fails(conn: &Connection, sql: &str, message: &str) -> Error {
    let error = conn.execute(sql, Parameters::None).expect_err(sql);
    assert!(
        error.message.contains(message),
        "{sql}: expected `{message}` in `{}`",
        error.message
    );
    error
}

// --- The scan: every column is BIGINT, and column c of row r carries base + r + c. ---

#[derive(Debug, Clone, PartialEq)]
struct MemScanData {
    base: i64,
    count: i64,
}

const MEM_BATCH_ROWS: i64 = 2;

struct MemSource {
    observed: Shared,
}

impl DataSourceCallbacks for MemSource {
    type BindData = MemScanData;
    type GlobalState = AtomicI64;
    type LocalState = ();

    fn exec(
        &self,
        _context: &Context,
        bind_data: &MemScanData,
        _local_state: Option<&mut ()>,
        global_state: Option<&AtomicI64>,
        output: &mut DataChunk<'_>,
        exec_info: ExecInfo<'_>,
    ) -> Result<()> {
        self.observed.get().scanned_columns = output.col_count();
        let position = global_state.unwrap().fetch_add(MEM_BATCH_ROWS, Ordering::Relaxed);
        let produced = (bind_data.count - position).clamp(0, MEM_BATCH_ROWS);
        // An empty chunk ends the scan, also of a created table, whose columns need not be BIGINT.
        if produced == 0 {
            return Ok(());
        }
        for column in 0..output.col_count() {
            let declared = exec_info.get_column_index(column)?.declared().unwrap() as i64;
            let mut vector = output.get_vector_at_mut::<i64>(column)?;
            vector.set_size(produced as usize)?;
            let mut writer = vector.writer()?;
            for row in 0..produced {
                writer.set(row as usize, &(bind_data.base + position + row + declared))?;
            }
        }
        Ok(())
    }
}

impl DataSourceInitGlobalCallbacks for MemSource {
    fn init_global(
        &self,
        _context: &Context,
        _bind_data: &MemScanData,
        _info: InitGlobalInfo<'_>,
    ) -> Result<AtomicI64> {
        Ok(AtomicI64::new(0))
    }
}

// --- A database type that implements everything ---

struct Mem {
    observed: Shared,
    tag: String,
}

struct MemDatabase {
    observed: Shared,
    scan: TableScan<Mem>,
    schemas: Mutex<BTreeMap<String, Schema<Mem>>>,
}

impl Drop for MemDatabase {
    fn drop(&mut self) {
        self.observed.get().live_databases -= 1;
    }
}

struct MemTransaction {
    observed: Shared,
    lookups: AtomicUsize,
}

impl MemTransaction {
    fn lookup(&self) -> usize {
        self.lookups.fetch_add(1, Ordering::Relaxed) + 1
    }
}

impl Drop for MemTransaction {
    fn drop(&mut self) {
        self.observed.get().live_transactions -= 1;
    }
}

#[derive(Default)]
struct MemSchema {
    tables: Mutex<BTreeMap<String, Table<Mem>>>,
    views: Mutex<BTreeMap<String, View<Mem>>>,
}

struct MemTable {
    observed: Shared,
    base: i64,
    rows: i64,
}

impl MemTable {
    fn new(observed: &Shared, base: i64, rows: i64) -> Self {
        observed.get().live_tables += 1;
        Self {
            observed: observed.clone(),
            base,
            rows,
        }
    }
}

impl Drop for MemTable {
    fn drop(&mut self) {
        self.observed.get().live_tables -= 1;
    }
}

fn bigint(context: &Context) -> Result<crate::logical_type::LogicalType> {
    i64::logical_type(context)
}

impl VirtualCatalogCallbacks for Mem {
    type CatalogState = MemDatabase;
    type TransactionState = MemTransaction;
    type SchemaState = MemSchema;
    type TableState = MemTable;
    type ViewState = ();

    fn attach(&self, context: &Context, handle: AttachHandle<'_, Self>) -> Result<MemDatabase> {
        {
            let mut observed = self.observed.get();
            observed.attached_name = handle.name()?.to_owned();
            observed.attached_path = handle.path()?.to_owned();
            observed.attached_read_only = handle.is_read_only()?;
            observed.user_data_tag = self.tag.clone();
        }

        let rows = match handle.option("rows")? {
            Some(value) => {
                let rows = value.cast(context, &bigint(context)?)?.get::<i64>()?.unwrap();
                self.observed.get().option_rows = Some(rows);
                rows
            }
            None => 3,
        };
        if rows > 1000 {
            return Err(Error::invalid_input("the mem database holds at most 1000 rows"));
        }
        if let Some(name) = handle.option("default_schema")? {
            handle.set_default_schema(&name.get::<String>()?.unwrap())?;
        }
        let pushdown = handle
            .option("pushdown")?
            .map(|value| value.get::<bool>())
            .transpose()?;

        let database = handle.database();
        let source = MemSource {
            observed: self.observed.clone(),
        };
        let scan = TableScanBuilder::new(DataSourceBuilder::new(source).with_init_global())
            .set_name("mem_scan")
            .with_projection_pushdown(pushdown.flatten().unwrap_or(false))
            .build(context, &database)?;

        let main = Schema::new(&database, "main", MemSchema::default())?;
        let observed = &self.observed;
        let tables = [
            TableBuilder::new("numbers")
                .add_column("value", bigint(context)?)
                .set_scan(&scan)
                .set_column_default(0, "5")
                .add_constraint("PRIMARY KEY (value)")
                .set_comment("some numbers")
                .set_column_comment(0, "the value")
                .build(&main, MemTable::new(observed, 10, rows))?,
            TableBuilder::new("pairs")
                .add_column("a", bigint(context)?)
                .add_column("b", bigint(context)?)
                .set_scan(&scan)
                .build(&main, MemTable::new(observed, 100, rows))?,
            // Without a scan, as a table that cannot be read.
            TableBuilder::new("opaque")
                .add_column("value", bigint(context)?)
                .build(&main, MemTable::new(observed, 0, 0))?,
        ];
        let views = [
            ViewBuilder::new("doubled", "SELECT value * 2 AS twice FROM numbers")
                .set_comment("twice the numbers")
                .build(&main, ())?,
            ViewBuilder::from_sql("CREATE VIEW renamed (first) AS SELECT a FROM pairs").build(&main, ())?,
        ];
        for table in tables {
            main.state()
                .tables
                .lock()
                .unwrap()
                .insert(table.name()?.to_owned(), table);
        }
        for view in views {
            main.state().views.lock().unwrap().insert(view.name()?.to_owned(), view);
        }

        // Counted once built: an attach that fails drops no database.
        self.observed.get().live_databases += 1;
        Ok(MemDatabase {
            observed: self.observed.clone(),
            scan,
            schemas: Mutex::new(BTreeMap::from([("main".to_owned(), main)])),
        })
    }

    fn find_schema(&self, _context: &Context, handle: SchemaFindHandle<'_, Self>) -> Result<()> {
        if let Some(schema) = handle.catalog_state().schemas.lock().unwrap().get(handle.name()?) {
            handle.set(schema)?;
        }
        Ok(())
    }

    fn find_table(&self, _context: &Context, handle: TableFindHandle<'_, Self>) -> Result<()> {
        let lookups = handle.transaction_state().unwrap().lookup();
        self.observed.get().lookups_in_transaction = lookups;

        let name = handle.name()?;
        if name == "broken" {
            return Err(Error::invalid_input("the mem schema refused to look"));
        }
        let schema = handle.schema().state();
        if let Some(table) = schema.tables.lock().unwrap().get(name) {
            handle.set_table(table)?;
        } else if let Some(view) = schema.views.lock().unwrap().get(name) {
            handle.set_view(view)?;
        }
        Ok(())
    }
}

impl VirtualCatalogTransactionCallbacks for Mem {
    fn begin(&self, _catalog_state: &MemDatabase, handle: TransactionBeginHandle<'_>) -> Result<MemTransaction> {
        let mut observed = self.observed.get();
        observed.begins += 1;
        observed.read_only_begins += usize::from(handle.is_read_only()?);
        observed.auto_commit_begins += usize::from(handle.is_auto_commit()?);
        observed.live_transactions += 1;
        Ok(MemTransaction {
            observed: self.observed.clone(),
            lookups: AtomicUsize::new(0),
        })
    }

    fn commit(&self, _catalog_state: &MemDatabase, _transaction_state: &MemTransaction) -> Result<()> {
        self.observed.get().commits += 1;
        Ok(())
    }

    fn rollback(&self, _catalog_state: &MemDatabase, _transaction_state: &MemTransaction) -> Result<()> {
        self.observed.get().rollbacks += 1;
        Ok(())
    }
}

impl VirtualCatalogListCallbacks for Mem {
    fn list_schemas(&self, _context: &Context, handle: SchemaListHandle<'_, Self>) -> Result<()> {
        for schema in handle.catalog_state().schemas.lock().unwrap().values() {
            handle.add(schema)?;
        }
        Ok(())
    }

    fn list_tables(&self, _context: &Context, handle: TableListHandle<'_, Self>) -> Result<()> {
        let schema = handle.schema().state();
        // A listing of tables also lists the views; a listing of views needs no tables.
        if handle.kind()? == EntryKind::Table {
            self.observed.get().table_lists += 1;
            for table in schema.tables.lock().unwrap().values() {
                handle.add_table(table)?;
            }
        } else {
            self.observed.get().view_lists += 1;
        }
        for view in schema.views.lock().unwrap().values() {
            handle.add_view(view)?;
        }
        Ok(())
    }
}

impl VirtualCatalogScanCallbacks for Mem {
    type ScanData = MemScanData;

    fn bind_scan(&self, _context: &Context, handle: ScanBindHandle<'_, Self>) -> Result<MemScanData> {
        // The scan runs in the transaction of the statement.
        handle.transaction_state().unwrap().lookup();
        self.observed.get().scan_binds += 1;

        let table = handle.table().state();
        handle.set_cardinality(table.rows as usize, true)?;
        handle.set_order(OrderPreservation::Insertion)?;
        Ok(MemScanData {
            base: table.base,
            count: table.rows,
        })
    }
}

impl VirtualCatalogCreateSchemaCallbacks for Mem {
    fn create_schema(&self, _context: &Context, handle: SchemaCreateHandle<'_, Self>) -> Result<()> {
        let name = handle.name()?;
        let schema = Schema::new(&handle.database(), name, MemSchema::default())?;
        handle.set(&schema)?;
        handle
            .catalog_state()
            .schemas
            .lock()
            .unwrap()
            .insert(name.to_owned(), schema);
        Ok(())
    }
}

impl VirtualCatalogDropSchemaCallbacks for Mem {
    fn drop_schema(&self, _context: &Context, handle: SchemaDropHandle<'_, Self>) -> Result<()> {
        if handle.is_cascade()? {
            self.observed.get().cascade_drops += 1;
        }
        let mut schemas = handle.catalog_state().schemas.lock().unwrap();
        schemas.remove(handle.schema().name()?);
        Ok(())
    }
}

impl VirtualCatalogCreateTableCallbacks for Mem {
    fn create_table(&self, _context: &Context, handle: TableCreateHandle<'_, Self>) -> Result<()> {
        let name = handle.name()?;
        let mut columns = Vec::new();
        let mut builder = TableBuilder::new(name);
        for index in 0..handle.column_count()? {
            let mut column = format!(
                "{} {}",
                handle.column_name(index)?,
                handle.column_type(index)?.to_text()?
            );
            if handle.is_column_not_null(index)? {
                column += " NOT NULL";
                builder = builder.set_column_not_null(index);
            }
            if let Some(default) = handle.column_default(index)? {
                column += &format!(" DEFAULT {default}");
            }
            columns.push(column);
            builder = builder.add_column(handle.column_name(index)?, handle.column_type(index)?);
        }
        let constraints = (0..handle.constraint_count()?)
            .map(|index| handle.constraint(index).map(str::to_owned))
            .collect::<Result<Vec<_>>>()?;

        // Created tables are empty: the scan only writes BIGINT.
        let table = builder
            .set_scan(&handle.catalog_state().scan)
            .build(handle.schema(), MemTable::new(&self.observed, 0, 0))?;

        let built = (0..table.column_count()?)
            .map(|index| {
                let mut column = format!("{} {}", table.column_name(index)?, table.column_type(index)?.to_text()?);
                if table.is_column_not_null(index)? {
                    column += " NOT NULL";
                }
                Ok(column)
            })
            .collect::<Result<Vec<_>>>()?;
        {
            let mut observed = self.observed.get();
            observed.created_columns = columns;
            observed.created_constraints = constraints;
            observed.built_columns = built;
        }

        handle.set(&table)?;
        let tables = &handle.schema().state().tables;
        tables.lock().unwrap().insert(name.to_owned(), table);
        Ok(())
    }
}

impl VirtualCatalogDropTableCallbacks for Mem {
    fn drop_table(&self, _context: &Context, handle: TableDropHandle<'_, Self>) -> Result<()> {
        if handle.is_cascade()? {
            self.observed.get().cascade_drops += 1;
        }
        let tables = &handle.schema().state().tables;
        tables.lock().unwrap().remove(handle.table().name()?);
        Ok(())
    }
}

impl VirtualCatalogCreateViewCallbacks for Mem {
    fn create_view(&self, _context: &Context, handle: ViewCreateHandle<'_, Self>) -> Result<()> {
        let name = handle.name()?;
        let mut builder = ViewBuilder::new(name, handle.query()?);
        let mut aliases = Vec::new();
        for index in 0..handle.column_alias_count()? {
            aliases.push(handle.column_alias(index)?.to_owned());
            builder = builder.add_column_alias(handle.column_alias(index)?);
        }
        {
            let mut observed = self.observed.get();
            observed.created_view_query = handle.query()?.to_owned();
            observed.created_view_aliases = aliases;
        }

        let view = builder.build(handle.schema(), ())?;
        handle.set(&view)?;
        let views = &handle.schema().state().views;
        views.lock().unwrap().insert(name.to_owned(), view);
        Ok(())
    }
}

impl VirtualCatalogDropViewCallbacks for Mem {
    fn drop_view(&self, _context: &Context, handle: ViewDropHandle<'_, Self>) -> Result<()> {
        let views = &handle.schema().state().views;
        views.lock().unwrap().remove(handle.view().name()?);
        Ok(())
    }
}

fn register_mem(conn: &Connection) -> Result<Shared> {
    let observed = Shared::default();
    let mem = Mem {
        observed: observed.clone(),
        tag: "shared".to_owned(),
    };
    VirtualCatalogBuilder::new("vmem", mem)
        .with_transactions()
        .with_list()
        .with_create_schema()
        .with_drop_schema()
        .with_create_table()
        .with_drop_table()
        .with_create_view()
        .with_drop_view()
        .register(conn)?;
    Ok(observed)
}

// --- A database type that implements only what it must ---

struct Bare;

struct BareDatabase {
    main: Schema<Bare>,
}

#[derive(Default)]
struct BareSchema {
    plain: OnceLock<Table<Bare>>,
}

impl VirtualCatalogCallbacks for Bare {
    type CatalogState = BareDatabase;
    type TransactionState = ();
    type SchemaState = BareSchema;
    type TableState = ();
    type ViewState = ();

    fn attach(&self, context: &Context, handle: AttachHandle<'_, Self>) -> Result<BareDatabase> {
        let main = Schema::new(&handle.database(), "main", BareSchema::default())?;
        let plain = TableBuilder::new("plain")
            .add_column("value", bigint(context)?)
            .build(&main, ())?;
        let _ = main.state().plain.set(plain);
        Ok(BareDatabase { main })
    }

    fn find_schema(&self, _context: &Context, handle: SchemaFindHandle<'_, Self>) -> Result<()> {
        assert!(handle.transaction_state().is_none());
        if handle.name()? == "main" {
            handle.set(&handle.catalog_state().main)?;
        }
        Ok(())
    }

    fn find_table(&self, _context: &Context, handle: TableFindHandle<'_, Self>) -> Result<()> {
        match handle.schema().state().plain.get() {
            Some(plain) if handle.name()? == "plain" => handle.set_table(plain),
            _ => Ok(()),
        }
    }
}

impl VirtualCatalogListCallbacks for Bare {
    fn list_schemas(&self, _context: &Context, handle: SchemaListHandle<'_, Self>) -> Result<()> {
        // A schema added twice is listed once.
        handle.add(&handle.catalog_state().main)?;
        handle.add(&handle.catalog_state().main)
    }

    fn list_tables(&self, _context: &Context, handle: TableListHandle<'_, Self>) -> Result<()> {
        match handle.schema().state().plain.get() {
            Some(plain) => handle.add_table(plain),
            None => Ok(()),
        }
    }
}

// --- Tests ---

#[test]
fn test_attach_and_scan() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;

    execute(&conn, "ATTACH 'somewhere' AS mem (TYPE vmem, rows 5)")?;
    {
        let observed = observed.get();
        assert_eq!(observed.live_databases, 1);
        assert_eq!(observed.attached_name, "mem");
        assert_eq!(observed.attached_path, "somewhere");
        assert!(!observed.attached_read_only);
        assert_eq!(observed.option_rows, Some(5));
        assert_eq!(observed.user_data_tag, "shared");
    }

    // 10 + 11 + 12 + 13 + 14
    assert_eq!(query_i64(&conn, "SELECT sum(value)::BIGINT FROM mem.main.numbers")?, 60);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 5);
    // Column c of row r carries base + r + c.
    assert_eq!(query_i64(&conn, "SELECT sum(b - a)::BIGINT FROM mem.main.pairs")?, 5);
    assert_eq!(query_i64(&conn, "SELECT min(a) FROM mem.main.pairs")?, 100);

    // Views bind against the tables of their schema.
    assert_eq!(
        query_i64(&conn, "SELECT sum(twice)::BIGINT FROM mem.main.doubled")?,
        120
    );
    assert_eq!(
        query_i64(&conn, "SELECT sum(first)::BIGINT FROM mem.main.renamed")?,
        510
    );

    // The type prefix of a path selects the database type too.
    execute(&conn, "ATTACH 'vmem:prefixed' AS by_prefix")?;
    assert_eq!(observed.get().attached_path, "prefixed");
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM by_prefix.numbers")?, 3);

    assert_fails(&conn, "SELECT * FROM mem.main.opaque", "has no scan");
    assert_fails(&conn, "SELECT * FROM mem.main.broken", "the mem schema refused to look");
    assert_fails(&conn, "SELECT * FROM mem.main.missing", "does not exist");
    assert_fails(&conn, "SELECT * FROM mem.missing.numbers", "does not exist");

    execute(&conn, "DETACH mem")?;
    execute(&conn, "DETACH by_prefix")?;
    let observed = observed.get();
    assert_eq!(observed.live_databases, 0);
    assert_eq!(observed.live_transactions, 0);
    // The schemas, and with them their tables, are gone with the catalog state.
    assert_eq!(observed.live_tables, 0);
    Ok(())
}

#[test]
fn test_attach_failures() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;

    assert_fails(
        &conn,
        "ATTACH 'x' AS bad (TYPE vmem, rows 5000)",
        "holds at most 1000 rows",
    );
    // An option no call asked for.
    assert_fails(&conn, "ATTACH 'x' AS bad (TYPE vmem, colour 'red')", "colour");
    assert_eq!(observed.get().live_databases, 0);
    assert_eq!(observed.get().live_tables, 0);

    observed.get().option_rows = None;
    execute(&conn, "ATTACH 'x' AS ro (TYPE vmem, READ_ONLY)")?;
    assert!(observed.get().attached_read_only);
    assert_eq!(observed.get().option_rows, None);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM ro.numbers")?, 3);

    // The default schema is the one a name without a schema refers to.
    execute(&conn, "ATTACH 'x' AS other (TYPE vmem, default_schema 'extra')")?;
    execute(&conn, "CREATE SCHEMA other.extra")?;
    execute(&conn, "CREATE TABLE other.extra.only_here (i BIGINT)")?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM other.only_here")?, 0);
    assert_fails(&conn, "SELECT * FROM other.numbers", "does not exist");
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM other.main.numbers")?, 3);

    // The name is taken once registered, and DuckDB's own cannot be used.
    let again = VirtualCatalogBuilder::new("vmem", Bare).register(&conn).unwrap_err();
    assert_eq!(again.code, DuckDBError::InputInvalid);
    assert!(again.message.contains("already registered"), "{}", again.message);
    let own = VirtualCatalogBuilder::new("duckdb", Bare).register(&conn).unwrap_err();
    assert!(own.message.contains("DuckDB's own"), "{}", own.message);
    Ok(())
}

#[test]
fn test_transactions() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    let (begins, commits, rollbacks) = {
        let observed = observed.get();
        (observed.begins, observed.commits, observed.rollbacks)
    };

    execute(&conn, "BEGIN")?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 3);
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.pairs")?, 3);
    {
        // Both statements ran in one transaction, whose state counted their lookups and binds.
        let observed = observed.get();
        assert_eq!(observed.begins, begins + 1);
        assert!(
            observed.lookups_in_transaction >= 3,
            "{}",
            observed.lookups_in_transaction
        );
        assert_eq!(observed.live_transactions, 1);
    }
    execute(&conn, "COMMIT")?;
    assert_eq!(observed.get().commits, commits + 1);
    assert_eq!(observed.get().live_transactions, 0);

    execute(&conn, "BEGIN")?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 3);
    execute(&conn, "ROLLBACK")?;
    assert_eq!(observed.get().rollbacks, rollbacks + 1);
    assert_eq!(observed.get().live_transactions, 0);

    let read_only = observed.get().read_only_begins;
    execute(&conn, "BEGIN TRANSACTION READ ONLY")?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 3);
    execute(&conn, "COMMIT")?;
    assert_eq!(observed.get().read_only_begins, read_only + 1);

    // A statement outside BEGIN commits on its own, one inside does not.
    let auto_commit = observed.get().auto_commit_begins;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 3);
    assert_eq!(observed.get().auto_commit_begins, auto_commit + 1);
    execute(&conn, "BEGIN")?;
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.numbers")?, 3);
    execute(&conn, "COMMIT")?;
    assert_eq!(observed.get().auto_commit_begins, auto_commit + 1);
    assert!(observed.get().scan_binds >= 6);
    Ok(())
}

#[test]
fn test_create_and_drop_schemas() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;
    let schemas = "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'";

    execute(&conn, "CREATE SCHEMA mem.extra")?;
    assert_eq!(query_i64(&conn, schemas)?, 2);
    execute(&conn, "CREATE SCHEMA IF NOT EXISTS mem.extra")?;
    assert_fails(&conn, "CREATE SCHEMA mem.extra", "already exists");
    execute(&conn, "CREATE OR REPLACE SCHEMA mem.extra")?;
    assert_eq!(query_i64(&conn, schemas)?, 2);

    execute(&conn, "DROP SCHEMA mem.extra CASCADE")?;
    assert_eq!(observed.get().cascade_drops, 1);
    assert_eq!(query_i64(&conn, schemas)?, 1);
    execute(&conn, "DROP SCHEMA IF EXISTS mem.extra")?;

    // main is internal: it is neither dropped nor replaced, and no callback runs.
    for statement in [
        "DROP SCHEMA mem.main",
        "DROP SCHEMA mem.main CASCADE",
        "CREATE OR REPLACE SCHEMA mem.main",
    ] {
        assert_fails(&conn, statement, "because it is an internal system entry");
    }
    assert_eq!(observed.get().cascade_drops, 1);
    assert_eq!(query_i64(&conn, "SELECT sum(value)::BIGINT FROM mem.main.numbers")?, 33);
    Ok(())
}

#[test]
fn test_create_and_drop_tables() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    execute(
        &conn,
        "CREATE TABLE mem.main.made (id BIGINT NOT NULL DEFAULT 7, name VARCHAR, PRIMARY KEY (id))",
    )?;
    {
        let observed = observed.get();
        assert_eq!(
            observed.created_columns,
            ["id BIGINT NOT NULL DEFAULT 7", "name VARCHAR"]
        );
        assert_eq!(observed.created_constraints, ["PRIMARY KEY(id)"]);
        // The built table reports its columns, and carries the NOT NULL it was given.
        assert_eq!(observed.built_columns, ["id BIGINT NOT NULL", "name VARCHAR"]);
    }
    assert_eq!(query_i64(&conn, "SELECT count(*) FROM mem.main.made")?, 0);
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM pragma_table_info('mem.main.made') WHERE \"notnull\""
        )?,
        1
    );

    execute(&conn, "CREATE TABLE IF NOT EXISTS mem.main.made (other INTEGER)")?;
    assert_eq!(observed.get().created_columns.len(), 2);
    execute(&conn, "CREATE OR REPLACE TABLE mem.main.made (other INTEGER)")?;
    assert_eq!(observed.get().created_columns, ["other INTEGER"]);

    execute(&conn, "CREATE TABLE mem.main.deferred_key (id BIGINT UNIQUE DEFERRED)")?;
    assert_eq!(observed.get().created_constraints, ["UNIQUE(id) DEFERRED"]);

    execute(&conn, "DROP TABLE mem.main.made")?;
    assert_fails(&conn, "SELECT * FROM mem.main.made", "does not exist");
    execute(&conn, "DROP TABLE IF EXISTS mem.main.made")?;
    // A table is not a view.
    assert_fails(&conn, "DROP VIEW mem.main.numbers", "trying to drop type");
    assert_fails(
        &conn,
        "CREATE TABLE mem.main.generated (a BIGINT, b BIGINT AS (a + 1))",
        "Generated columns are not supported",
    );
    Ok(())
}

#[test]
fn test_create_and_drop_views() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    execute(
        &conn,
        "CREATE VIEW mem.main.tripled (thrice) AS SELECT value * 3 FROM numbers",
    )?;
    {
        let observed = observed.get();
        assert_eq!(observed.created_view_aliases, ["thrice"]);
        // The query arrives as DuckDB renders it.
        assert_eq!(observed.created_view_query, "SELECT (\"value\" * 3) FROM numbers");
    }
    // 30 + 33 + 36
    assert_eq!(
        query_i64(&conn, "SELECT sum(thrice)::BIGINT FROM mem.main.tripled")?,
        99
    );

    execute(&conn, "DROP VIEW mem.main.tripled")?;
    assert_fails(&conn, "SELECT * FROM mem.main.tripled", "does not exist");

    observed.get().created_view_query.clear();
    assert_fails(
        &conn,
        "CREATE SECURE VIEW mem.main.hidden AS SELECT 1",
        "secure views is not supported",
    );
    assert!(observed.get().created_view_query.is_empty());
    Ok(())
}

#[test]
fn test_dropped_entries_are_destroyed() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;
    let live = observed.get().live_tables;

    execute(&conn, "DROP TABLE mem.main.numbers")?;
    assert_eq!(observed.get().live_tables, live - 1);
    execute(&conn, "CREATE OR REPLACE TABLE mem.main.pairs (i BIGINT)")?;
    assert_eq!(observed.get().live_tables, live - 1);

    // A dropped schema takes its tables along.
    execute(&conn, "CREATE SCHEMA mem.extra")?;
    execute(&conn, "CREATE TABLE mem.extra.t (i BIGINT)")?;
    assert_eq!(observed.get().live_tables, live);
    execute(&conn, "DROP SCHEMA mem.extra CASCADE")?;
    assert_eq!(observed.get().live_tables, live - 1);

    execute(&conn, "DETACH mem")?;
    assert_eq!(observed.get().live_tables, 0);
    Ok(())
}

#[test]
fn test_lists_by_kind() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'mem'"
        )?,
        1
    );

    // duckdb_views() asks for the views only.
    let (tables, views) = {
        let observed = observed.get();
        (observed.table_lists, observed.view_lists)
    };
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem'"
        )?,
        3
    );
    assert_eq!(observed.get().table_lists, tables + 1);
    assert_eq!(observed.get().view_lists, views);
    assert_eq!(
        query_i64(&conn, "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem'")?,
        2
    );
    assert_eq!(observed.get().view_lists, views + 1);
    assert_eq!(observed.get().table_lists, tables + 1);

    // A listing of tables includes the views, so their columns are listed too.
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem' AND table_name = 'doubled'"
        )?,
        1
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem'"
        )?,
        6
    );
    Ok(())
}

#[test]
fn test_table_metadata() -> Result<()> {
    let conn = connect()?;
    register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    for (sql, expected) in [
        (
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'mem' AND comment = 'some numbers'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_columns() WHERE database_name = 'mem' AND column_name = 'value' \
             AND comment = 'the value' AND column_default = '5'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_constraints() WHERE database_name = 'mem' \
             AND constraint_type = 'PRIMARY KEY'",
            1,
        ),
        (
            "SELECT count(*) FROM duckdb_views() WHERE database_name = 'mem' AND comment = 'twice the numbers'",
            1,
        ),
        // A primary key declares its column NOT NULL.
        (
            "SELECT count(*) FROM pragma_table_info('mem.main.numbers') WHERE \"notnull\" AND pk",
            1,
        ),
    ] {
        assert_eq!(query_i64(&conn, sql)?, expected, "{sql}");
    }

    // DML is refused by the catalog.
    for statement in [
        "INSERT INTO mem.main.numbers VALUES (1)",
        "DELETE FROM mem.main.numbers",
        "UPDATE mem.main.numbers SET value = value + 1",
        "CREATE INDEX idx ON mem.main.numbers (value)",
    ] {
        let error = assert_fails(&conn, statement, "not supported");
        assert_eq!(error.code, DuckDBError::QueryNotImplemented, "{statement}");
    }
    Ok(())
}

#[test]
fn test_scans_of_different_tables_stay_apart() -> Result<()> {
    let conn = connect()?;
    register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS mem (TYPE vmem)")?;

    // Two tables of one layout, read by the same scan.
    execute(&conn, "CREATE TABLE mem.main.empty_numbers (value BIGINT)")?;
    let sums = "(SELECT sum(value)::BIGINT FROM mem.main.numbers UNION ALL \
                SELECT sum(value)::BIGINT FROM mem.main.empty_numbers) sums(s)";
    assert_eq!(
        query_i64(&conn, &format!("SELECT count(*) FROM {sums} WHERE s IS NULL"))?,
        1
    );
    assert_eq!(query_i64(&conn, &format!("SELECT sum(s)::BIGINT FROM {sums}"))?, 33);

    // The same table name in two databases of one type.
    execute(&conn, "ATTACH 'y' AS none (TYPE vmem, rows 0)")?;
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM (SELECT value FROM mem.main.numbers EXCEPT SELECT value FROM none.main.numbers)"
        )?,
        3
    );
    Ok(())
}

#[test]
fn test_unsupported_without_optional_callbacks() -> Result<()> {
    let conn = connect()?;
    VirtualCatalogBuilder::new("vbare", Bare).with_list().register(&conn)?;
    execute(&conn, "ATTACH 'x' AS bare (TYPE vbare)")?;

    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_schemas() WHERE database_name = 'bare'"
        )?,
        1
    );
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'bare'"
        )?,
        1
    );

    for (statement, message) in [
        ("CREATE SCHEMA bare.extra", "Creating schemas is not supported"),
        (
            "CREATE TABLE bare.main.t (i INTEGER)",
            "Creating tables is not supported",
        ),
        ("CREATE VIEW bare.main.v AS SELECT 1", "Creating views is not supported"),
        ("DROP TABLE bare.main.plain", "Dropping tables is not supported"),
        ("DROP SCHEMA bare.main", "because it is an internal system entry"),
        ("SELECT * FROM bare.main.plain", "has no scan"),
    ] {
        assert_fails(&conn, statement, message);
    }

    // Without listing, a database lists nothing.
    VirtualCatalogBuilder::new("vunlisted", Bare).register(&conn)?;
    execute(&conn, "ATTACH 'x' AS unlisted (TYPE vunlisted)")?;
    assert_eq!(
        query_i64(
            &conn,
            "SELECT count(*) FROM duckdb_tables() WHERE database_name = 'unlisted'"
        )?,
        0
    );
    assert_fails(&conn, "SELECT * FROM unlisted.main.plain", "has no scan");
    Ok(())
}

fn query_strings(conn: &Connection, sql: &str, column: usize) -> Result<Vec<String>> {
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
fn test_scan_name_cardinality_and_projection_pushdown() -> Result<()> {
    let conn = connect()?;
    let observed = register_mem(&conn)?;
    execute(&conn, "ATTACH 'x' AS whole (TYPE vmem)")?;
    execute(&conn, "ATTACH 'x' AS pushed (TYPE vmem, pushdown true)")?;

    // 101 + 102 + 103
    assert_eq!(query_i64(&conn, "SELECT sum(b)::BIGINT FROM whole.main.pairs")?, 306);
    assert_eq!(observed.get().scanned_columns, 2);
    assert_eq!(query_i64(&conn, "SELECT sum(b)::BIGINT FROM pushed.main.pairs")?, 306);
    assert_eq!(observed.get().scanned_columns, 1);

    let plan = query_strings(&conn, "EXPLAIN SELECT * FROM whole.main.pairs", 1)?.join("\n");
    // The plan names the scan, and estimates the rows bind_scan reported.
    assert!(plan.contains("MEM_SCAN") && plan.contains("~3 rows"), "{plan}");
    Ok(())
}
