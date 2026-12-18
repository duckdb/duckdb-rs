use std::thread;

use duckdb_neo::{
    Parameters,
    environment::{Environment, StorageLocation},
    instance::Instance,
};

#[test]
fn test_connection_outlives_instance_and_environment() -> duckdb_neo::Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("data.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    let connection = env.open(location.clone())?.connect()?;
    assert_eq!(env.instance_count()?, 0);
    connection.execute("CREATE TABLE test AS SELECT 42 AS value", Parameters::None)?;
    drop(env);

    let mut result = connection.query("SELECT value FROM test", Parameters::None)?;
    let chunk = result.next_chunk()?.expect("query should return a chunk");
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    drop(chunk);
    drop(result);
    drop(connection);

    let env = Environment::new()?;
    let connection = env.open(location.clone())?.connect()?;
    // The connection keeps its database attached until it closes.
    assert!(Instance::new(&env)?.attach(location.clone()).is_err());
    drop(connection);
    let instance = Instance::new(&env)?;
    instance.attach(location)?;
    assert_eq!(
        instance
            .connect()?
            .execute("DELETE FROM data.test WHERE value = 42", Parameters::None)?,
        1
    );
    Ok(())
}

#[test]
fn test_send_between_threads() -> duckdb_neo::Result<()> {
    let connection = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;

    let connection = thread::spawn(move || {
        connection
            .execute("CREATE TABLE test(value INTEGER)", Parameters::None)
            .expect("connection should execute SQL on another thread");
        connection
            .execute("INSERT INTO test VALUES (42)", Parameters::None)
            .expect("connection should retain its database on another thread");

        connection
    })
    .join()
    .expect("connection thread should complete");

    let mut result = connection.query("SELECT value FROM test", Parameters::None)?;
    let chunk = result.next_chunk()?.expect("query should return a chunk");
    let values = chunk
        .get_vector_at::<i32>(0)?
        .reader()?
        .iter()
        .map(|value| value.copied())
        .collect::<Vec<_>>();
    assert_eq!(values, vec![Some(42)]);
    assert!(result.next_chunk()?.is_none());
    drop(result);

    assert_eq!(
        connection.execute("DELETE FROM test WHERE value = 42", Parameters::None)?,
        1
    );

    Ok(())
}

#[test]
fn test_handles_do_not_keep_connection_open() -> duckdb_neo::Result<()> {
    use duckdb_neo::query_progress::QueryProgressTracker;

    let instance = Environment::new()?.open(StorageLocation::InMemory)?;
    let other = instance.connect()?;
    other.execute("CREATE TABLE t(i INTEGER)", Parameters::None)?;
    other.execute("INSERT INTO t VALUES (1)", Parameters::None)?;

    let first = instance.connect()?;
    first.execute("BEGIN", Parameters::None)?;
    first.execute("UPDATE t SET i = 2", Parameters::None)?;
    let interrupt = first.interrupt_handle();
    let tracker = QueryProgressTracker::new(&first)?;
    drop(first);

    // Closing the connection rolls back its transaction, so the row is no longer locked.
    assert_eq!(other.execute("UPDATE t SET i = 3", Parameters::None)?, 1);
    assert!(!interrupt.is_alive());
    interrupt.interrupt()?;
    assert!(tracker.snapshot()?.is_none());
    Ok(())
}
