//! Links an extension into the test binary through `duckdb_register_static_extension`.
//!
//! The registration is process-wide, so every instance opened by this binary loads the extension.
#![cfg(feature = "build-extension-static")]

use std::sync::atomic::{AtomicBool, Ordering};

use duckdb_loadable_macros::duckdb_entrypoint_c_api_v2;
use duckdb_neo::{
    DuckDBType, Parameters,
    connection::{Connection, Context, FunctionRegistrar},
    copy_function::{CopyDataSourceBuilder, CopyFromBuilder, CopyFunctionBuilder},
    data_chunk::DataChunk,
    data_source::{
        DataSourceCallbacks, DataSourceExecInput, DataSourceInitGlobalInput, DataSourceInitLocalInput, DataSourceResult,
    },
    environment::{Environment, StorageLocation},
    extension::{Extension, register_static_extension},
    scalar::MicroScalar,
    signature::{FunctionParameter, SignatureBuilder},
    table_function::{TableBindInput, TableFunctionCallbacks},
    vector::Vector,
};

#[duckdb_entrypoint_c_api_v2(extension_name = "neo_static_demo", api_version = "v2.0.1")]
fn entrypoint(extension: &Extension) -> duckdb_neo::Result<()> {
    let mut chunk = DataChunk::create(extension, [i32::logical_type(extension)?], true)?;
    let mut vector = chunk.get_vector_at_mut::<i32>(0)?;
    vector.set_size(1)?;
    vector.writer()?.set(0, &10)?;
    let factor = *chunk
        .get_vector_at::<i32>(0)?
        .reader()?
        .get(0)?
        .expect("factor was written");

    MicroScalar::create(
        "neo_static_times_ten",
        move |_ctx, input: Vector<'_, i32>, mut output: Vector<'_, i32>| {
            let mut writer = output.writer()?;
            for (i, item) in input.reader()?.iter().enumerate() {
                writer.set_option(i, item.map(|value| value * factor).as_ref())?;
            }
            Ok(())
        },
    )
    .register(extension)?;

    CopyFunctionBuilder::with_from(
        "neo_static_rows",
        CopyFromBuilder::new(
            "read_neo_static_rows",
            SignatureBuilder::new().param(FunctionParameter::new::<String>("path")),
            CopyDataSourceBuilder::default(),
        ),
        SingleRow(42),
    )
    .register(extension)?;

    register_negate(extension, "neo_static_negate_extension")
}

/// Reads one row holding its value, whatever the file.
struct SingleRow(i32);

impl DataSourceCallbacks for SingleRow {
    type BindData = ();
    type LocalState = ();
    type GlobalState = AtomicBool;

    fn init_global(
        &self,
        _context: &Context,
        _input: DataSourceInitGlobalInput<'_, Self>,
    ) -> duckdb_neo::Result<AtomicBool> {
        Ok(AtomicBool::new(false))
    }

    fn init_local(&self, _: &Context, _: DataSourceInitLocalInput<'_, Self>) -> duckdb_neo::Result<()> {
        Ok(())
    }

    fn exec(
        &self,
        _context: &Context,
        input: DataSourceExecInput<'_, Self>,
        _local_state: &mut (),
        output: &mut DataChunk<'_>,
    ) -> duckdb_neo::Result<DataSourceResult> {
        let done = input.global_state()?;
        let mut vector = output.get_vector_at_mut::<i32>(0)?;
        if done.swap(true, Ordering::Relaxed) {
            vector.set_size(0)?;
            return Ok(DataSourceResult::Implicit);
        }
        vector.set_size(1)?;
        vector.writer()?.set(0, &self.0)?;
        Ok(DataSourceResult::Implicit)
    }
}

impl TableFunctionCallbacks for SingleRow {
    fn bind(&self, _context: &Context, input: TableBindInput<'_>) -> duckdb_neo::Result<()> {
        for (name, logical_type) in input.expected_columns()? {
            input.add_result_column(name, &logical_type)?;
        }
        Ok(())
    }
}

fn register_negate(link: &impl FunctionRegistrar, name: &str) -> duckdb_neo::Result<()> {
    MicroScalar::create(name, |_ctx, input: Vector<'_, i32>, mut output: Vector<'_, i32>| {
        let mut writer = output.writer()?;
        for (i, item) in input.reader()?.iter().enumerate() {
            writer.set_option(i, item.map(|value| -value).as_ref())?;
        }
        Ok(())
    })
    .register(link)
}

fn connect() -> duckdb_neo::Result<Connection> {
    // SAFETY: the describe function comes from `#[duckdb_entrypoint_c_api_v2]`.
    unsafe { register_static_extension(duckdb_extension_neo_static_demo_describe)? };
    Environment::new()?.open(StorageLocation::InMemory)?.connect()
}

fn query_string(connection: &Connection, sql: &str) -> duckdb_neo::Result<Option<String>> {
    let mut result = connection.query(sql, Parameters::None)?;
    let chunk = result.next_chunk()?.expect("query should return a chunk");
    Ok(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?.map(str::to_owned))
}

#[test]
fn test_static_extension_loads_at_startup() -> duckdb_neo::Result<()> {
    let connection = connect()?;

    let mut result = connection.query("SELECT neo_static_times_ten(4)", Parameters::None)?;
    let chunk = result.next_chunk()?.expect("query should return a chunk");
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&40));
    drop(result);

    // DuckDB does not record the version of a static C API extension yet, so only check how it was loaded.
    assert_eq!(
        query_string(
            &connection,
            "SELECT concat_ws('|', loaded, install_mode) \
             FROM duckdb_extensions() WHERE extension_name = 'neo_static_demo'",
        )?
        .as_deref(),
        Some("true|STATICALLY_LINKED")
    );
    Ok(())
}

#[test]
fn test_static_extension_load_resolves_to_linked() -> duckdb_neo::Result<()> {
    // Registering the same describe function again is a no-op, not a duplicate.
    connect()?;
    let connection = connect()?;
    // Already loaded at startup, and must not go looking for a file.
    connection.execute("LOAD neo_static_demo", Parameters::None)?;
    assert_eq!(
        query_string(
            &connection,
            "SELECT count(*)::VARCHAR FROM duckdb_extensions() WHERE extension_name = 'neo_static_demo'",
        )?
        .as_deref(),
        Some("1")
    );
    Ok(())
}

#[test]
fn test_static_extension_registers_through_function_registrar() -> duckdb_neo::Result<()> {
    let connection = connect()?;
    register_negate(&connection, "neo_static_negate_connection")?;

    let mut result = connection.query(
        "SELECT neo_static_negate_extension(3) + neo_static_negate_connection(4)",
        Parameters::None,
    )?;
    let chunk = result.next_chunk()?.expect("query should return a chunk");
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&-7));
    Ok(())
}

#[test]
fn test_static_extension_registers_copy_from() -> duckdb_neo::Result<()> {
    let connection = connect()?;
    connection.execute("CREATE TABLE t(i INTEGER)", Parameters::None)?;
    connection.execute("COPY t FROM 'unused' (FORMAT neo_static_rows)", Parameters::None)?;
    assert_eq!(
        query_string(&connection, "SELECT string_agg(i::VARCHAR, ',') FROM t")?.as_deref(),
        Some("42")
    );
    Ok(())
}
