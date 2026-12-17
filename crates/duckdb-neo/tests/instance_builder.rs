use std::cell::{Cell, RefCell};

use duckdb_neo::{
    Error, FromValue, Parameters, Result,
    connection::{Connection, SettingScope},
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    instance::{AttachBuilder, Instance, InstanceBuilder},
};

fn current_database(connection: &Connection) -> Result<Option<String>> {
    let chunk = connection
        .query("SELECT current_database()", Parameters::None)?
        .next_chunk()?
        .unwrap();
    Ok(chunk.get_vector_at::<String>(0)?.reader()?.get(0)?.map(str::to_owned))
}

#[test]
fn new_creates_empty_instance() -> Result<()> {
    let env = Environment::new()?;
    let instance = Instance::new(&env)?;
    assert_eq!(env.instance_count()?, 1);
    let connection = instance.connect()?;
    let chunk = connection
        .query(
            "SELECT count(*) FROM duckdb_databases() WHERE NOT internal",
            Parameters::None,
        )?
        .next_chunk()?
        .unwrap();
    assert_eq!(chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?, Some(&0));
    assert!(
        connection
            .execute("CREATE TABLE example (id INTEGER)", Parameters::None)
            .is_err()
    );
    drop(chunk);
    drop(connection);
    drop(instance);
    assert_eq!(env.instance_count()?, 0);
    Ok(())
}

#[test]
fn instance_builder_applies_startup_options() -> Result<()> {
    let env = Environment::new()?;
    let builder = InstanceBuilder::new()
        .option("threads", "1")
        .options([("THREADS".to_owned(), "2".to_owned())])
        .option("allow_unsigned_extensions", "true");
    assert_eq!(env.instance_count()?, 0);
    let first = builder.clone().build(&env)?;
    let instance = builder.build(&env)?;
    assert_eq!(env.instance_count()?, 2);
    for instance in [&first, &instance] {
        let (threads, _) = instance.config()?.get_value("threads")?;
        assert_eq!(i64::from_value(&threads)?, Some(2));
        let (unsigned, _) = instance.config()?.get_value("allow_unsigned_extensions")?;
        assert_eq!(bool::from_value(&unsigned)?, Some(true));
    }
    instance.attach(
        AttachBuilder::new(StorageLocation::InMemory)
            .alias("main2")
            .make_default(),
    )?;
    assert_eq!(current_database(&instance.connect()?)?.as_deref(), Some("main2"));
    Ok(())
}

#[test]
fn instance_keeps_owned_and_borrowed_environments_alive() -> Result<()> {
    let env = Environment::new()?;
    let instance = Instance::new(&env)?;
    drop(env);
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).make_default())?;
    let connection = instance.connect()?;
    drop(instance);
    connection.execute("CREATE TABLE example (id INTEGER)", Parameters::None)?;

    let instance = Instance::new(Environment::new()?)?;
    instance.attach(StorageLocation::InMemory)?;
    instance.connect()?.execute("SELECT 42", Parameters::None)?;

    let instance = InstanceBuilder::default().build(Environment::new()?)?;
    instance.attach(StorageLocation::InMemory)?;
    instance.connect()?.execute("SELECT 42", Parameters::None)?;
    Ok(())
}

#[test]
fn bare_attachment_does_not_select_default() -> Result<()> {
    let env = Environment::new()?;
    let instance = Instance::new(&env)?;
    instance.attach(StorageLocation::InMemory)?;
    let connection = instance.connect()?;
    assert!(
        connection
            .execute("CREATE TABLE example (id INTEGER)", Parameters::None)
            .is_err()
    );
    connection.execute("CREATE TABLE memory.example (id INTEGER)", Parameters::None)?;
    instance.set_default("memory")?;
    // Existing connections retain the default they started with.
    assert!(
        connection
            .execute("CREATE TABLE second (id INTEGER)", Parameters::None)
            .is_err()
    );
    let connection = instance.connect()?;
    assert_eq!(current_database(&connection)?.as_deref(), Some("memory"));
    connection.execute("CREATE TABLE second (id INTEGER)", Parameters::None)?;
    Ok(())
}

#[test]
fn attachment_builder_is_independent_of_instance() -> Result<()> {
    let builder = AttachBuilder::new(StorageLocation::InMemory)
        .option("read_only", "true")
        .options(vec![("READ_ONLY".to_owned(), "false".to_owned())])
        .alias("unused")
        .alias("main\"2'; --".to_owned())
        .make_default();
    let env = Environment::new()?;
    assert_eq!(env.instance_count()?, 0);
    let first = Instance::new(&env)?;
    let second = Instance::new(&env)?;
    assert!(std::ptr::eq(first.attach(builder.clone())?, &first));
    second.attach(builder)?;
    for instance in [&first, &second] {
        let connection = instance.connect()?;
        assert_eq!(current_database(&connection)?.as_deref(), Some("main\"2'; --"));
        connection.execute("CREATE TABLE example (id INTEGER)", Parameters::None)?;
        drop(connection);
        instance.detach("main\"2'; --")?;
        assert!(instance.detach("main\"2'; --").is_err());
    }
    Ok(())
}

#[test]
fn multiple_attachments_share_instance() -> Result<()> {
    let env = Environment::new()?;
    let instance = Instance::new(&env)?;
    instance.attach(
        AttachBuilder::new(StorageLocation::InMemory)
            .alias("main2")
            .make_default(),
    )?;
    instance.attach(StorageLocation::InMemory)?;
    let extra: AttachBuilder = StorageLocation::InMemory.into();
    assert!(instance.attach(extra).is_err());
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).alias("extra"))?;
    assert_eq!(env.instance_count()?, 1);
    let connection = instance.connect()?;
    assert_eq!(current_database(&connection)?.as_deref(), Some("main2"));
    connection.execute("CREATE TABLE example AS SELECT 42 AS id", Parameters::None)?;
    connection.execute("CREATE TABLE memory.example AS SELECT 84 AS id", Parameters::None)?;
    connection.execute("CREATE TABLE extra.example AS SELECT 126 AS id", Parameters::None)?;
    let chunk = connection
        .query(
            "SELECT a.id + b.id + c.id AS total FROM example a, memory.example b, extra.example c",
            Parameters::None,
        )?
        .next_chunk()?
        .unwrap();
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&252));
    drop(chunk);
    instance.set_default("extra")?;
    assert_eq!(current_database(&connection)?.as_deref(), Some("main2"));
    assert_eq!(current_database(&instance.connect()?)?.as_deref(), Some("extra"));
    drop(connection);
    instance.detach("main2")?;
    instance.detach("memory")?;
    instance.connect()?.execute("SELECT * FROM example", Parameters::None)?;
    Ok(())
}

#[test]
fn default_only_affects_new_connections() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let connection = instance.connect()?;
    let name = "extra\"'; --";
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).alias(name).make_default())?;
    assert_eq!(env.instance_count()?, 1);
    assert_eq!(current_database(&connection)?.as_deref(), Some("memory"));
    assert_eq!(current_database(&instance.connect()?)?.as_deref(), Some(name));
    instance.set_default("memory")?;
    instance.detach(name)?;
    Ok(())
}

#[test]
fn attachment_supports_read_only_file() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("data.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    {
        let instance = env.open(location.clone())?;
        instance
            .connect()?
            .execute("CREATE TABLE example AS SELECT 42 AS id", Parameters::None)?;
    }
    let instance = env.open(StorageLocation::InMemory)?;
    instance.attach(
        AttachBuilder::new(location)
            .options([("read_only", "false"), ("READ_ONLY", "true")])
            .alias("analytics"),
    )?;
    assert_eq!(env.instance_count()?, 1);
    let connection = instance.connect()?;
    assert_eq!(current_database(&connection)?.as_deref(), Some("memory"));
    let chunk = connection
        .query("SELECT id FROM analytics.example", Parameters::None)?
        .next_chunk()?
        .unwrap();
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    let error = connection
        .execute("INSERT INTO analytics.example VALUES (43)", Parameters::None)
        .unwrap_err();
    assert!(error.to_string().contains("read-only"));
    drop(chunk);
    drop(connection);
    instance.detach("analytics")?;
    Ok(())
}

#[test]
fn invalid_startup_options_release_instance() -> Result<()> {
    let env = Environment::new()?;
    for (key, value) in [("not_a_duckdb_option", "true"), ("threads", "not_an_integer")] {
        let builder = InstanceBuilder::new().option(key, value);
        assert_eq!(env.instance_count()?, 0);
        assert!(builder.build(&env).is_err());
        assert_eq!(env.instance_count()?, 0);
    }
    Instance::new(&env)?.connect()?.execute("SELECT 42", Parameters::None)?;
    Ok(())
}

#[test]
fn failed_attachment_preserves_instance_and_default() -> Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let connection = instance.connect()?;
    connection.execute("CREATE TABLE example AS SELECT 42 AS id", Parameters::None)?;
    for (key, value) in [
        ("not_an_attach_option", "true"),
        ("read_only", "not_a_boolean"),
        ("threads", "2"),
        ("allow_unsigned_extensions", "true"),
    ] {
        let attachment = AttachBuilder::new(StorageLocation::InMemory)
            .alias("extra")
            .make_default()
            .option(key, value);
        assert!(instance.attach(attachment).is_err());
        assert_eq!(env.instance_count()?, 1);
        assert_eq!(current_database(&instance.connect()?)?.as_deref(), Some("memory"));
    }
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().to_str().unwrap().to_owned());
    assert!(instance.attach(location).is_err());
    assert!(instance.attach(StorageLocation::InMemory).is_err());
    instance.attach(AttachBuilder::new(StorageLocation::InMemory).alias("extra"))?;
    let chunk = connection
        .query("SELECT id FROM example", Parameters::None)?
        .next_chunk()?
        .unwrap();
    assert_eq!(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    Ok(())
}

#[test]
fn attachment_file_conflicts_within_environment() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("data.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    let first = Instance::new(&env)?;
    let second = Instance::new(&env)?;
    first.attach(location.clone())?;
    assert!(second.attach(location.clone()).is_err());
    assert_eq!(env.instance_count()?, 2);
    first.detach("data")?;
    second.attach(location)?;
    second.detach("data")?;
    Ok(())
}

fn select_i32(connection: &Connection, sql: &str) -> Result<Option<i32>> {
    let chunk = connection.query(sql, Parameters::None)?.next_chunk()?.unwrap();
    Ok(chunk.get_vector_at::<i32>(0)?.reader()?.get(0)?.copied())
}

#[test]
fn open_shared_shares_one_instance_per_file() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("shared.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    {
        let builder = InstanceBuilder::new().option("threads", "2");
        let first = builder.clone().open_shared(&env, location.clone())?;
        // Equivalent settings, written differently, share the instance.
        let second = InstanceBuilder::new()
            .option("worker_threads", "02")
            .open_shared(&env, location.clone())?;
        assert_eq!(env.instance_count()?, 2);
        first
            .connect()?
            .execute("CREATE TABLE example AS SELECT 42 AS id", Parameters::None)?;
        assert_eq!(select_i32(&second.connect()?, "SELECT id FROM example")?, Some(42));

        let error = InstanceBuilder::new()
            .option("threads", "3")
            .open_shared(&env, location.clone())
            .unwrap_err();
        assert_eq!(error.code, DuckDBError::ResourceInUse);
        assert!(Instance::new(&env)?.attach(location.clone()).is_err());

        let memory = InstanceBuilder::new().open_shared(&env, StorageLocation::InMemory)?;
        memory
            .connect()?
            .execute("CREATE TABLE example AS SELECT 1 AS id", Parameters::None)?;
        let other = InstanceBuilder::new().open_shared(&env, StorageLocation::InMemory)?;
        assert!(
            other
                .connect()?
                .execute("SELECT * FROM example", Parameters::None)
                .is_err()
        );
    }
    assert_eq!(env.instance_count()?, 0);

    // Once the file is closed, other startup options may open it.
    let instance = InstanceBuilder::new()
        .option("threads", "1")
        .open_shared(&env, location)?;
    assert_eq!(select_i32(&instance.connect()?, "SELECT id FROM example")?, Some(42));
    Ok(())
}

#[test]
fn open_shared_init_runs_once_per_new_instance() -> Result<()> {
    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("init.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    let calls = Cell::new(0);
    let kept = RefCell::new(None);
    let init = |instance: &Instance| {
        calls.set(calls.get() + 1);
        let connection = instance.connect()?;
        connection.execute(
            "CREATE TABLE IF NOT EXISTS example AS SELECT 42 AS id",
            Parameters::None,
        )?;
        instance
            .config()?
            .set_text("enable_external_access", "false", SettingScope::Global)?;
        // A connection may outlive the borrowed instance it was created from.
        *kept.borrow_mut() = Some(connection);
        Ok(())
    };
    {
        let first = InstanceBuilder::new().open_shared_init(&env, location.clone(), init)?;
        assert_eq!(calls.get(), 1);
        let second = InstanceBuilder::new().open_shared_init(&env, location.clone(), init)?;
        assert_eq!(calls.get(), 1);
        assert_eq!(env.instance_count()?, 2);
        let connection = second.connect()?;
        assert_eq!(select_i32(&connection, "SELECT id FROM example")?, Some(42));
        let (access, _) = first.config()?.get_value("enable_external_access")?;
        assert_eq!(bool::from_value(&access)?, Some(false));
        let kept = kept.borrow_mut().take().unwrap();
        assert_eq!(select_i32(&kept, "SELECT id FROM example")?, Some(42));
    }
    assert_eq!(env.instance_count()?, 0);

    let error = InstanceBuilder::new()
        .open_shared_init(&env, location.clone(), |_| Err(Error::invalid_input("init refused")))
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("init refused"));
    assert_eq!(env.instance_count()?, 0);

    let _instance = InstanceBuilder::new().open_shared_init(&env, location, init)?;
    assert_eq!(calls.get(), 2);
    Ok(())
}

#[cfg(feature = "r2d2")]
#[test]
fn open_shared_init_instance_is_unusable_after_init() -> Result<()> {
    use r2d2::ManageConnection;

    let directory = tempfile::tempdir().unwrap();
    let location = StorageLocation::OnDisk(directory.path().join("lent.duckdb").to_str().unwrap().to_owned());
    let env = Environment::new()?;
    let manager = RefCell::new(None);
    let instance = InstanceBuilder::new().open_shared_init(&env, location, |instance| {
        let pool = duckdb_neo::r2d2::ConnectionManager::new(instance);
        assert_eq!(select_i32(&pool.connect()?, "SELECT 7")?, Some(7));
        *manager.borrow_mut() = Some(pool);
        Ok(())
    })?;
    // DuckDB freed the borrowed handle when the callback returned.
    assert!(manager.borrow().as_ref().unwrap().connect().is_err());
    assert_eq!(select_i32(&instance.connect()?, "SELECT 7")?, Some(7));
    Ok(())
}
