use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use super::*;
use crate::{
    Parameters,
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    pragma_function::{PragmaExecCallbacks, PragmaExecInput, PragmaFunctionBuilder},
    signature::SignatureBuilder,
};

const KEY: &str = "duckdb_neo.test";
const OTHER: &str = "duckdb_neo.other";

fn open() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    Ok((env, conn))
}

/// Counts its drops.
struct Tracked(Arc<AtomicUsize>);

impl Drop for Tracked {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn test_get_or_create_runs_once() -> Result<()> {
    let (_env, conn) = open()?;
    let state = conn.state();
    assert!(state.get::<u64>(KEY)?.is_none());

    let mut calls = 0;
    let first = state.get_or_create(
        KEY,
        StateBuilder::from_fn(|_| {
            calls += 1;
            Ok(7_u64)
        }),
    )?;
    let second = state.get_or_create(
        KEY,
        StateBuilder::from_fn(|_| {
            calls += 1;
            Ok(0_u64)
        }),
    )?;
    assert_eq!(calls, 1);
    assert_eq!((*first, *second), (7, 7));
    assert!(std::ptr::eq(first, second), "both share the data");
    assert!(std::ptr::eq(state.get::<u64>(KEY)?.unwrap(), first));
    Ok(())
}

#[test]
fn test_type_mismatch_is_an_error() -> Result<()> {
    let (_env, conn) = open()?;
    let state = conn.state();
    state.get_or_create(KEY, StateBuilder::from_fn(|_| Ok(1_u32)))?;

    let error = state.get::<u64>(KEY).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert_eq!(
        error.message,
        "connection state 'duckdb_neo.test' does not hold a `u64`"
    );
    let error = state
        .get_or_create(KEY, StateBuilder::from_fn(|_| Ok(1_i32)))
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert_eq!(state.get::<u32>(KEY)?, Some(&1));
    Ok(())
}

#[test]
fn test_remove_and_connection_drop_release_data() -> Result<()> {
    let (_env, conn) = open()?;
    let drops = Arc::new(AtomicUsize::new(0));
    let state = conn.state();

    state.get_or_create(KEY, StateBuilder::from_fn(|_| Ok(Tracked(drops.clone()))))?;
    // SAFETY: no reference to the state's data is kept.
    unsafe { state.remove(KEY) }?;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    assert!(state.get::<Tracked>(KEY)?.is_none());
    // SAFETY: as above.
    unsafe { state.remove("never there") }?;

    state.get_or_create(KEY, StateBuilder::from_fn(|_| Ok(Tracked(drops.clone()))))?;
    drop(conn);
    assert_eq!(drops.load(Ordering::SeqCst), 2);
    Ok(())
}

#[test]
fn test_states_belong_to_one_connection() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let (first, second) = (instance.connect()?, instance.connect()?);
    first.state().get_or_create(KEY, StateBuilder::from_fn(|_| Ok(1_u8)))?;
    assert!(second.state().get::<u8>(KEY)?.is_none());
    assert_eq!(
        second.state().get_or_create(KEY, StateBuilder::from_fn(|_| Ok(2_u8)))?,
        &2
    );
    assert_eq!(first.state().get::<u8>(KEY)?, Some(&1));
    Ok(())
}

#[test]
fn test_failing_init_leaves_no_state() -> Result<()> {
    let (_env, conn) = open()?;
    let state = conn.state();

    let error = state
        .get_or_create::<u64, _>(
            KEY,
            StateBuilder::from_fn(|_| Err(Error::invalid_input("cannot create"))),
        )
        .unwrap_err();
    assert!(error.message.contains("cannot create"), "{error}");
    assert!(state.get::<u64>(KEY)?.is_none());

    let error = state
        .get_or_create::<u64, _>(KEY, StateBuilder::from_fn(|_| panic!("init panicked")))
        .unwrap_err();
    assert!(error.message.contains("init panicked"), "{error}");
    assert!(state.get::<u64>(KEY)?.is_none());

    assert_eq!(state.get_or_create(KEY, StateBuilder::from_fn(|_| Ok(5_u64)))?, &5);
    Ok(())
}

#[test]
fn test_init_may_use_state() -> Result<()> {
    let (_env, conn) = open()?;
    let value = conn.state().get_or_create(
        KEY,
        StateBuilder::from_fn(|context| {
            let other = context
                .state()
                .get_or_create(OTHER, StateBuilder::from_fn(|_| Ok(1_u64)))?;
            Ok(*other + 1)
        }),
    )?;
    assert_eq!(*value, 2);
    assert_eq!(conn.state().get::<u64>(OTHER)?, Some(&1));
    Ok(())
}

/// Derives its value from the state under [`OTHER`], creating that first.
struct Derived(u64);

impl StateInitCallbacks for Derived {
    fn init(context: &Context) -> Result<Self> {
        let other = context
            .state()
            .get_or_create(OTHER, StateBuilder::from_fn(|_| Ok(1_u64)))?;
        Ok(Derived(*other + 1))
    }
}

#[test]
fn test_trait_init_creates_the_data() -> Result<()> {
    let (_env, conn) = open()?;
    let state = conn.state();
    let first = state.get_or_create(KEY, StateBuilder::<Derived>::new())?;
    let second = state.get_or_create(KEY, StateBuilder::from_fn(|_| Ok(Derived(0))))?;
    assert_eq!(first.0, 2);
    assert!(std::ptr::eq(first, second), "the trait and the closure share the key");
    assert_eq!(state.get::<u64>(OTHER)?, Some(&1));
    Ok(())
}

/// `PRAGMA rs_read_state` reads the state through its context, and creates [`OTHER`] there.
struct ReadState(Arc<AtomicUsize>);

impl PragmaExecCallbacks for ReadState {
    fn exec(&self, context: &Context, _input: PragmaExecInput<'_>) -> Result<()> {
        let state = context.state();
        let value = *state.get::<usize>(KEY)?.expect("created through the connection");
        self.0.store(value, Ordering::SeqCst);
        state.get_or_create(OTHER, StateBuilder::from_fn(|_| Ok(value * 2)))?;
        Ok(())
    }
}

#[test]
fn test_context_and_connection_share_states() -> Result<()> {
    let (_env, conn) = open()?;
    conn.state()
        .get_or_create(KEY, StateBuilder::from_fn(|_| Ok(3_usize)))?;
    let seen = Arc::new(AtomicUsize::new(0));
    PragmaFunctionBuilder::exec("rs_read_state", SignatureBuilder::new(), ReadState(seen.clone())).register(&conn)?;
    conn.execute("PRAGMA rs_read_state", Parameters::None)?;
    assert_eq!(seen.load(Ordering::SeqCst), 3);
    assert_eq!(conn.state().get::<usize>(OTHER)?, Some(&6));
    Ok(())
}

unsafe extern "C" fn drop_i32(data: *mut c_void) {
    // SAFETY: `raw_init` boxed an `i32`.
    drop(unsafe { Box::from_raw(data.cast::<i32>()) });
}

/// Sets the state's user data to the `i32` behind `user_data`, or none if it is NULL.
unsafe extern "C" fn raw_init(
    _context: ffi::duckdb_v2_context_handle,
    user_data: *mut c_void,
    state: ffi::duckdb_v2_context_state_handle,
    _err: *mut ffi::duckdb_v2_error_info_handle,
) {
    // SAFETY: the tests pass NULL or a live `i32`.
    let Some(&value) = (unsafe { user_data.cast::<i32>().as_ref() }) else {
        return;
    };
    let mut data = ffi::duckdb_v2_opaque {
        ptr: Box::into_raw(Box::new(value)).cast(),
        equals: None,
        destroy: Some(drop_i32),
    };
    // SAFETY: DuckDB passes a state handle valid during the call.
    unsafe { ffi::duckdb_v2_context_state_set_user_data(state, &raw mut data, ptr::null_mut()) };
}

#[test]
fn test_raw_states() -> Result<()> {
    let (_env, conn) = open()?;
    assert!(conn.get_state_raw(KEY)?.is_none());

    let mut value = 42_i32;
    // SAFETY: `raw_init` reads the `i32` passed with it.
    let data = unsafe { conn.get_or_create_state_raw(KEY, Some(raw_init), (&raw mut value).cast()) }?;
    assert_eq!(conn.get_state_raw(KEY)?, Some(data));
    // SAFETY: `raw_init` stored an `i32`, and the state is still registered.
    assert_eq!(unsafe { *data.cast::<i32>() }, 42);

    // A state without user data is found, but holds no data for the typed methods.
    // SAFETY: `raw_init` sets no data for a NULL pointer.
    let data = unsafe { conn.get_or_create_state_raw(OTHER, Some(raw_init), ptr::null_mut()) }?;
    assert!(data.is_null());
    assert_eq!(conn.get_state_raw(OTHER)?, Some(ptr::null_mut()));
    let error = conn.state().get::<i32>(OTHER).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert_eq!(error.message, "connection state 'duckdb_neo.other' holds no data");

    // SAFETY: no pointer to the states' data is used afterwards.
    unsafe {
        conn.remove_state(KEY)?;
        conn.remove_state(OTHER)?;
    }
    assert!(conn.get_state_raw(KEY)?.is_none());

    // The typed data of a state is behind its raw pointer too.
    let typed = conn.state().get_or_create(KEY, StateBuilder::from_fn(|_| Ok(1_u8)))?;
    assert!(!conn.get_state_raw(KEY)?.unwrap().is_null());
    assert_eq!(*typed, 1);
    Ok(())
}

/// Records the events its hooks see, and rejects the begin events on demand.
#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<String>>,
    reject_query: AtomicBool,
    reject_transaction: AtomicBool,
}

impl Recorder {
    fn push(&self, event: impl Into<String>) {
        self.events.lock().unwrap().push(event.into());
    }

    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.events.lock().unwrap())
    }
}

impl StateInitCallbacks for Recorder {
    fn init(_context: &Context) -> Result<Self> {
        Ok(Recorder::default())
    }
}

impl StateQueryBeginCallbacks for Recorder {
    fn query_begin(&self, _context: &Context) -> Result<()> {
        self.push("query_begin");
        match self.reject_query.load(Ordering::SeqCst) {
            true => Err(Error::invalid_input("query refused by the state")),
            false => Ok(()),
        }
    }
}

impl StateQueryEndCallbacks for Recorder {
    fn query_end(&self, _context: &Context, error: Option<&str>) -> Result<()> {
        self.push(error.map_or("query_end".into(), |error| format!("query_end: {error}")));
        Ok(())
    }
}

impl StateTransactionBeginCallbacks for Recorder {
    fn transaction_begin(&self, _context: &Context) -> Result<()> {
        self.push("transaction_begin");
        match self.reject_transaction.load(Ordering::SeqCst) {
            true => Err(Error::invalid_input("transaction refused by the state")),
            false => Ok(()),
        }
    }
}

impl StateTransactionCommitCallbacks for Recorder {
    fn transaction_commit(&self, _context: &Context) -> Result<()> {
        self.push("commit");
        Ok(())
    }
}

impl StateTransactionRollbackCallbacks for Recorder {
    fn transaction_rollback(&self, _context: &Context) -> Result<()> {
        self.push("rollback");
        Ok(())
    }
}

impl StateProfilingCallbacks for Recorder {
    fn profile(&self, profile: &StateProfile<'_>) -> Result<()> {
        self.push("profile");
        profile.write("duckdb_neo state profile\n")
    }
}

fn recording() -> StateBuilder<Recorder> {
    StateBuilder::new()
        .with_query_begin()
        .with_query_end()
        .with_transaction_begin()
        .with_transaction_commit()
        .with_transaction_rollback()
        .with_profiling()
}

#[test]
fn test_hooks_follow_queries_and_transactions() -> Result<()> {
    let (_env, conn) = open()?;
    let recorder = conn.state().get_or_create(KEY, recording())?;
    assert!(recorder.take().is_empty(), "creating the state runs no hook");

    conn.execute("SELECT 42", Parameters::None)?;
    assert_eq!(
        recorder.take(),
        ["transaction_begin", "query_begin", "commit", "query_end"]
    );

    conn.execute("BEGIN", Parameters::None)?;
    conn.execute("SELECT 1", Parameters::None)?;
    conn.execute("COMMIT", Parameters::None)?;
    let events = recorder.take();
    assert_eq!(
        events.iter().filter(|event| *event == "transaction_begin").count(),
        1,
        "{events:?}"
    );
    assert_eq!(
        events.iter().filter(|event| *event == "commit").count(),
        1,
        "{events:?}"
    );
    assert_eq!(
        events.iter().filter(|event| *event == "query_end").count(),
        3,
        "{events:?}"
    );

    conn.execute("BEGIN", Parameters::None)?;
    conn.execute("ROLLBACK", Parameters::None)?;
    let events = recorder.take();
    assert!(
        events.contains(&"rollback".into()) && !events.contains(&"commit".into()),
        "{events:?}"
    );

    conn.execute("SELECT * FROM duckdb_neo_missing", Parameters::None)
        .unwrap_err();
    let events = recorder.take();
    assert!(events.contains(&"rollback".into()), "{events:?}");
    let end = events.last().expect("the query ended");
    assert!(
        end.starts_with("query_end: ") && end.contains("duckdb_neo_missing"),
        "{events:?}"
    );
    Ok(())
}

#[test]
fn test_rejecting_query_begin_fails_the_query() -> Result<()> {
    let (_env, conn) = open()?;
    let recorder = conn.state().get_or_create(KEY, recording())?;
    recorder.reject_query.store(true, Ordering::SeqCst);

    let error = conn.execute("SELECT 1", Parameters::None).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("query refused by the state"), "{error}");
    let events = recorder.take();
    assert!(events.contains(&"rollback".into()), "{events:?}");
    let end = events.last().expect("the query ended");
    assert!(end.contains("query refused by the state"), "{events:?}");

    recorder.reject_query.store(false, Ordering::SeqCst);
    conn.execute("SELECT 1", Parameters::None)?;
    Ok(())
}

#[test]
fn test_rejecting_transaction_begin_rolls_back() -> Result<()> {
    let (_env, conn) = open()?;
    let recorder = conn.state().get_or_create(KEY, recording())?;
    recorder.reject_transaction.store(true, Ordering::SeqCst);

    let error = conn.execute("SELECT 1", Parameters::None).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("transaction refused by the state"), "{error}");
    let events = recorder.take();
    assert!(
        events.contains(&"rollback".into()) && !events.contains(&"commit".into()),
        "{events:?}"
    );

    recorder.reject_transaction.store(false, Ordering::SeqCst);
    conn.execute("SELECT 1", Parameters::None)?;
    assert!(recorder.take().contains(&"commit".into()));
    Ok(())
}

/// Counts its query ends, and fails or panics in every hook that cannot fail an event.
#[derive(Default)]
struct FailingEnds(AtomicUsize);

impl StateQueryEndCallbacks for FailingEnds {
    fn query_end(&self, _context: &Context, _error: Option<&str>) -> Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(Error::invalid_input("query end failed"))
    }
}

impl StateTransactionCommitCallbacks for FailingEnds {
    fn transaction_commit(&self, _context: &Context) -> Result<()> {
        panic!("commit hook panicked")
    }
}

impl StateTransactionRollbackCallbacks for FailingEnds {
    fn transaction_rollback(&self, _context: &Context) -> Result<()> {
        Err(Error::invalid_input("rollback failed"))
    }
}

impl StateProfilingCallbacks for FailingEnds {
    fn profile(&self, _profile: &StateProfile<'_>) -> Result<()> {
        Err(Error::invalid_input("profile failed"))
    }
}

#[test]
fn test_end_hook_failures_are_dropped() -> Result<()> {
    let (_env, conn) = open()?;
    let ends = conn.state().get_or_create(
        KEY,
        StateBuilder::from_fn(|_| Ok(FailingEnds::default()))
            .with_query_end()
            .with_transaction_commit()
            .with_transaction_rollback()
            .with_profiling(),
    )?;
    conn.execute("SELECT 1", Parameters::None)?;
    conn.execute("BEGIN", Parameters::None)?;
    conn.execute("ROLLBACK", Parameters::None)?;
    conn.execute("EXPLAIN ANALYZE SELECT 1", Parameters::None)?;
    assert_eq!(ends.0.load(Ordering::SeqCst), 4);
    Ok(())
}

fn explain_analyze(conn: &Connection, sql: &str) -> Result<String> {
    let mut result = conn.query(format!("EXPLAIN ANALYZE {sql}"), Parameters::None)?;
    let mut text = String::new();
    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<String>(1)?.reader()?;
        for row in 0..reader.len() {
            text.push_str(reader.get(row)?.unwrap_or_default());
        }
    }
    Ok(text)
}

#[test]
fn test_profiling_adds_to_the_profile() -> Result<()> {
    let (_env, conn) = open()?;
    let recorder = conn.state().get_or_create(KEY, recording())?;
    let profile = explain_analyze(&conn, "SELECT 42")?;
    assert!(profile.contains("duckdb_neo state profile"), "{profile}");
    assert!(recorder.take().contains(&"profile".into()));
    Ok(())
}

#[test]
fn test_hooks_of_existing_state_are_kept() -> Result<()> {
    let (_env, conn) = open()?;
    let state = conn.state();
    let recorder = state.get_or_create(KEY, StateBuilder::<Recorder>::new())?;
    assert!(std::ptr::eq(state.get_or_create(KEY, recording())?, recorder));
    conn.execute("SELECT 1", Parameters::None)?;
    assert!(
        recorder.take().is_empty(),
        "the later builder's hooks are dropped unused"
    );
    Ok(())
}

/// Counts the query begins it sees, and checks that it is the state its hook is called with.
struct Watched {
    begins: Arc<AtomicUsize>,
    _tracked: Tracked,
}

impl StateQueryBeginCallbacks for Watched {
    fn query_begin(&self, context: &Context) -> Result<()> {
        let found = context.state().get::<Watched>(KEY)?.expect("the state is registered");
        assert!(std::ptr::eq(found, self), "the hook gets the state's data");
        self.begins.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn test_hooks_see_the_state_and_stop_on_removal() -> Result<()> {
    let (_env, conn) = open()?;
    let drops = Arc::new(AtomicUsize::new(0));
    let begins = Arc::new(AtomicUsize::new(0));
    let watched = conn.state().get_or_create(
        KEY,
        StateBuilder::from_fn(|_| {
            Ok(Watched {
                begins: begins.clone(),
                _tracked: Tracked(drops.clone()),
            })
        })
        .with_query_begin(),
    )?;
    assert!(std::ptr::eq(conn.state().get::<Watched>(KEY)?.unwrap(), watched));
    conn.execute("SELECT 1", Parameters::None)?;
    assert_eq!(begins.load(Ordering::SeqCst), 1);

    // SAFETY: `watched` is not used afterwards.
    unsafe { conn.state().remove(KEY) }?;
    assert_eq!(drops.load(Ordering::SeqCst), 1);
    conn.execute("SELECT 1", Parameters::None)?;
    assert_eq!(begins.load(Ordering::SeqCst), 1);
    assert_eq!(Arc::strong_count(&begins), 1, "removing the state drops it");
    Ok(())
}
