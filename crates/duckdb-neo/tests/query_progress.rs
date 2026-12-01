use duckdb_neo::{
    Parameters,
    environment::{Environment, StorageLocation},
    query_progress::{QueryProgress, QueryProgressTracker},
};

#[test]
fn test_owned_progress_snapshots() -> duckdb_neo::Result<()> {
    let connection = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
    assert!(QueryProgress::new(&connection)?.is_none());
    let tracker = QueryProgressTracker::new(&connection)?;
    assert!(tracker.snapshot()?.is_none());

    connection.execute("CREATE TABLE data AS SELECT * FROM range(10000)", Parameters::None)?;
    let mut result = connection.query("SELECT * FROM data AS a, data AS b", Parameters::None)?;
    assert!(result.next_chunk()?.is_some());
    let progress = tracker.snapshot()?.expect("query should publish progress");
    assert_eq!(progress.rows_processed, 12_048);
    assert_eq!(progress.total_rows, 20_000);
    assert!((progress.percentage - 60.24).abs() < 0.01);
    for _ in 0..32 {
        assert_eq!(tracker.snapshot()?, Some(progress));
    }
    Ok(())
}

#[test]
fn test_progress_snapshot_from_other_thread() -> duckdb_neo::Result<()> {
    let connection = Environment::new()?.open(StorageLocation::InMemory)?.connect()?;
    let tracker = QueryProgressTracker::new(&connection)?;

    connection.execute("CREATE TABLE data AS SELECT * FROM range(10000)", Parameters::None)?;
    let mut result = connection.query("SELECT * FROM data AS a, data AS b", Parameters::None)?;
    assert!(result.next_chunk()?.is_some());

    let progress = std::thread::spawn(move || tracker.snapshot()).join().unwrap()?;
    assert!(progress.is_some_and(|p| p.rows_processed > 0));
    Ok(())
}
