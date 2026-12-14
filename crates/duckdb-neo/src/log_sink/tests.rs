use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use crate::{
    Parameters,
    environment::{Environment, StorageLocation},
    log::Log,
};

use super::*;

const LOG_TYPE: &str = "RsLogSinkTest";

/// One record seen by [`GlobalSink`].
#[derive(Debug, Clone, PartialEq)]
struct Collected {
    message: String,
    level: LogLevel,
    scope: LogScope,
    has_connection_id: bool,
    timestamp: i64,
}

// Filled by the sink while DuckDB logs and read back by the test afterwards.
static COLLECTED: Mutex<Vec<Collected>> = Mutex::new(Vec::new());
static FLUSHES: AtomicUsize = AtomicUsize::new(0);

/// A sink without state of its own that records into [`COLLECTED`].
struct GlobalSink;

impl LogSinkCallbacks for GlobalSink {
    fn flush(&self, _input: LogSinkFlushInput<'_>) -> Result<()> {
        FLUSHES.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    fn write(&self, input: LogSinkWriteInput<'_>) -> Result<()> {
        // DuckDB logs records of its own too.
        if input.log_type()? != LOG_TYPE {
            return Ok(());
        }
        COLLECTED.lock().unwrap().push(Collected {
            message: input.message()?.into(),
            level: input.log_level()?,
            scope: input.log_scope()?,
            has_connection_id: input.connection_id()?.is_some(),
            timestamp: input.timestamp(),
        });
        Ok(())
    }
}

#[test]
fn test_log_sink_writes_to_global() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    LogSinkBuilder::new("rs_global_store", GlobalSink).register(&instance)?;

    conn.execute("CALL enable_logging()", Parameters::None)?;
    // Sink names are case-insensitive.
    conn.execute("SET logging_storage = 'RS_GLOBAL_STORE'", Parameters::None)?;
    conn.execute(
        "SELECT write_log('first', level := 'warning', log_type := 'RsLogSinkTest')",
        Parameters::None,
    )?;
    Log::log_on_connection(&conn, LogLevel::Error, "second", LOG_TYPE)?;
    Log::log_on_instance(&instance, LogLevel::Info, "third", LOG_TYPE)?;
    conn.execute("SET logging_storage = 'memory'", Parameters::None)?;

    let collected = COLLECTED.lock().unwrap().clone();
    let summary = collected
        .iter()
        .map(|c| (c.message.as_str(), c.level, c.scope, c.has_connection_id))
        .collect::<Vec<_>>();
    assert_eq!(
        summary,
        [
            ("first", LogLevel::Warn, LogScope::Connection, true),
            ("second", LogLevel::Error, LogScope::Connection, true),
            // Instance records belong to no connection.
            ("third", LogLevel::Info, LogScope::Database, false),
        ]
    );
    assert!(collected.iter().all(|c| c.timestamp > 0));
    // The end of every query flushes the log.
    assert!(FLUSHES.load(Ordering::SeqCst) > 0);

    Ok(())
}
