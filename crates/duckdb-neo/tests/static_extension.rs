//! Links an extension into the test binary through `duckdb_register_static_extension`.
//!
//! The registration is process-wide, so every instance opened by this binary loads the extension.
#![cfg(feature = "build-extension-static")]

use duckdb_loadable_macros::duckdb_entrypoint_c_api_v2;
use duckdb_neo::{
    DuckDBType, Parameters,
    connection::{Connection, FunctionRegistrar},
    data_chunk::DataChunk,
    environment::{Environment, StorageLocation},
    extension::{Extension, register_static_extension},
    scalar::MicroScalar,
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

    register_negate(extension, "neo_static_negate_extension")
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
