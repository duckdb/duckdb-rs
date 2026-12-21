use std::collections::BTreeMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};

use crate::{
    DuckDBType, FromValue, Parameters, ToValue,
    connection::{Connection, Context},
    environment::{Environment, StorageLocation},
    error::{DuckDBError, Error},
};

use super::*;

fn connect() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    Ok((env, conn))
}

fn query_strings(conn: &Connection, sql: &str) -> Result<Vec<Option<String>>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let reader = chunk.get_vector_at::<String>(0)?.reader()?;
        for row in 0..reader.len() {
            rows.push(reader.get(row)?.map(str::to_owned));
        }
    }
    Ok(rows)
}

fn error_code<T>(result: Result<T>) -> DuckDBError {
    match result {
        Ok(_) => panic!("expected an error"),
        Err(error) => error.code,
    }
}

/// Everything a secret holds, with its values rendered as text.
#[derive(Debug, Default, Clone, PartialEq)]
struct Record {
    secret_type: String,
    provider: String,
    name: String,
    storage: String,
    persist_type: String,
    scopes: Vec<String>,
    values: BTreeMap<String, String>,
    redacted: Vec<String>,
}

fn record(secret: &Secret<'_>) -> Result<Record> {
    let mut values = BTreeMap::new();
    let mut redacted = Vec::new();
    for key in secret.keys() {
        let key = key?;
        let value = secret.value(key)?.expect("a listed key has a value");
        values.insert(key.to_owned(), value.to_string());
        if secret.is_redacted(key)? {
            redacted.push(key.to_owned());
        }
    }
    Ok(Record {
        secret_type: secret.property(Property::Type)?.to_owned(),
        provider: secret.property(Property::Provider)?.to_owned(),
        name: secret.property(Property::Name)?.to_owned(),
        storage: secret.property(Property::Storage)?.to_owned(),
        persist_type: secret.property(Property::PersistType)?.to_owned(),
        scopes: secret
            .scopes()
            .map(|scope| scope.map(str::to_owned))
            .collect::<Result<_>>()?,
        values,
        redacted,
    })
}

fn string_option(secret: &Secret<'_>, key: &str) -> Result<Option<String>> {
    match secret.value(key)? {
        Some(value) => String::from_value(&value),
        None => Ok(None),
    }
}

/// The `demo` provider: copies its options into the secret, redacting `token`, and scopes it to `demo://` unless
/// the statement scoped it. It refuses a `fail` option.
struct Demo {
    calls: Arc<AtomicUsize>,
}

impl SecretFunctionCallbacks for Demo {
    fn create(&self, _context: &Context, input: SecretCreateInput<'_>, output: &mut Secret<'_>) -> Result<()> {
        let input = input.statement();
        self.calls.fetch_add(1, Ordering::SeqCst);
        if input.value("fail")?.is_some() {
            return Err(Error::invalid_input("demo secret refused"));
        }
        for key in input.keys() {
            let key = key?;
            if let Some(value) = input.value(key)? {
                output.set_value(key, &value)?;
            }
        }
        output.add_redacted_key("token")?;
        if output.scope_count()? == 0 {
            output.add_scope("demo://")?;
        }
        Ok(())
    }
}

#[derive(Debug, Default)]
struct ProbeLog {
    input_type: String,
    set_property_on_output: Option<DuckDBError>,
    found: Option<(Record, i64)>,
    by_name: Option<Record>,
    vended: Option<Record>,
}

/// The `probe` provider: reads secrets through its context and logs what it saw. `path` looks up the best `demo`
/// secret for a path, `by_name` fetches a secret by name, `vend` creates a `demo` transaction secret.
struct Probe {
    log: Arc<Mutex<ProbeLog>>,
}

impl SecretFunctionCallbacks for Probe {
    fn create(&self, context: &Context, input: SecretCreateInput<'_>, output: &mut Secret<'_>) -> Result<()> {
        let input = input.statement();
        let mut log = ProbeLog {
            input_type: input.property(Property::Type)?.to_owned(),
            set_property_on_output: output.set_property(Property::Name, "other").err().map(|e| e.code),
            ..ProbeLog::default()
        };
        if let Some(path) = string_option(input, "path")? {
            log.found = match Secret::lookup(context, &path, "demo")? {
                Some((secret, score)) => Some((record(&secret)?, score)),
                None => None,
            };
        }
        if let Some(name) = string_option(input, "by_name")? {
            log.by_name = Secret::find(context, &name)?.as_ref().map(record).transpose()?;
        }
        if let Some(name) = string_option(input, "vend")? {
            let mut request = Secret::new(context)?;
            request.set_property(Property::Type, "demo")?;
            request.set_property(Property::Name, &name)?;
            request.set_property(Property::PersistType, "transaction")?;
            request.add_scope("txn://")?;
            request.set_value("region", &"vended".value(context)?)?;
            log.vended = Secret::create(context, &request, OnConflict::Replace)?
                .as_ref()
                .map(record)
                .transpose()?;
        }
        *self.log.lock().unwrap() = log;
        Ok(())
    }
}

/// Swaps an owned secret into the output, which must neither crash nor free DuckDB's output.
struct Swapper;

impl SecretFunctionCallbacks for Swapper {
    fn create(&self, context: &Context, _input: SecretCreateInput<'_>, output: &mut Secret<'_>) -> Result<()> {
        let mut owned = Secret::new(context)?;
        owned.set_value("ignored", &1_i32.value(context)?)?;
        std::mem::swap(output, &mut owned);
        Ok(())
    }
}

struct Panicking;

impl SecretFunctionCallbacks for Panicking {
    fn create(&self, _context: &Context, _input: SecretCreateInput<'_>, _output: &mut Secret<'_>) -> Result<()> {
        panic!("the secret provider panicked")
    }
}

fn register_providers(conn: &Connection) -> Result<(Arc<AtomicUsize>, Arc<Mutex<ProbeLog>>)> {
    let calls = Arc::new(AtomicUsize::new(0));
    let varchar = || String::logical_type(conn);
    SecretFunctionBuilder::new(Demo { calls: calls.clone() }, "demo", "config")
        .default_provider()
        .parameter("region", varchar()?)
        .parameter("token", varchar()?)
        .parameter("port", i32::logical_type(conn)?)
        .parameter("fail", varchar()?)
        .register(conn)?;

    let log = Arc::new(Mutex::new(ProbeLog::default()));
    SecretFunctionBuilder::new(Probe { log: log.clone() }, "probe", "config")
        .default_provider()
        .parameters([("path", varchar()?), ("by_name", varchar()?), ("vend", varchar()?)])
        .register(conn)?;
    Ok((calls, log))
}

fn probe(conn: &Connection, log: &Mutex<ProbeLog>, options: &str) -> Result<ProbeLog> {
    conn.execute(
        format!("CREATE OR REPLACE SECRET probe_secret (TYPE probe, {options})").as_str(),
        Parameters::None,
    )?;
    Ok(std::mem::take(&mut *log.lock().unwrap()))
}

#[test]
fn test_provider_creates_secrets_from_sql() -> Result<()> {
    let (_env, conn) = connect()?;
    let (calls, log) = register_providers(&conn)?;

    // The default provider is used when the statement names none, and named parameters are cast.
    conn.execute(
        "CREATE SECRET s1 (TYPE demo, region 'eu', token 'shh', port '5')",
        Parameters::None,
    )?;
    conn.execute(
        "CREATE SECRET s2 (TYPE demo, PROVIDER config, region 'us', SCOPE 'demo://special')",
        Parameters::None,
    )?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);

    let seen = probe(&conn, &log, "path 'demo://bucket/key', by_name 's2'")?;
    assert_eq!(seen.input_type, "probe");
    assert_eq!(seen.set_property_on_output, Some(DuckDBError::InputInvalid));
    let (s1, default_score) = seen.found.expect("s1 matches every demo:// path");
    assert_eq!(
        s1,
        Record {
            secret_type: "demo".into(),
            provider: "config".into(),
            name: "s1".into(),
            storage: "memory".into(),
            persist_type: "temporary".into(),
            scopes: vec!["demo://".into()],
            values: [("port", "5"), ("region", "eu"), ("token", "shh")]
                .into_iter()
                .map(|(k, v)| (k.into(), v.into()))
                .collect(),
            redacted: vec!["token".into()],
        }
    );
    assert_eq!(seen.by_name.expect("s2 exists").values["region"], "us");

    // The longest matching scope wins, with a higher score.
    let seen = probe(&conn, &log, "path 'demo://special/key'")?;
    let (s2, score) = seen.found.expect("s2 matches");
    assert_eq!((s2.name.as_str(), s2.scopes), ("s2", vec!["demo://special".to_owned()]));
    assert!(score > default_score, "{score} > {default_score}");

    // No match and no such name are not errors.
    let seen = probe(&conn, &log, "path 'other://x', by_name 'missing'")?;
    assert!(seen.found.is_none());
    assert!(seen.by_name.is_none());

    // Displaying the secret hides the redacted key.
    let shown = query_strings(&conn, "SELECT secret_string FROM duckdb_secrets() WHERE name = 's1'")?;
    let shown = shown[0].as_deref().unwrap();
    assert!(shown.contains("token=redacted"), "{shown}");
    assert!(shown.contains("region=eu"), "{shown}");
    Ok(())
}

#[test]
fn test_statement_errors() -> Result<()> {
    let (_env, conn) = connect()?;
    register_providers(&conn)?;

    // A callback error fails the statement and creates no secret.
    let error = conn
        .execute("CREATE SECRET bad (TYPE demo, fail 'yes')", Parameters::None)
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("demo secret refused"), "{error}");
    assert!(Secret::find(&conn, "bad")?.is_none());

    let run = |sql: &str| error_code(conn.execute(sql, Parameters::None));
    assert_eq!(run("CREATE SECRET x (TYPE demo, bogus 1)"), DuckDBError::QueryBinder);
    assert_eq!(
        run("CREATE SECRET x (TYPE demo, port 'not a number')"),
        DuckDBError::QueryBinder
    );
    assert_eq!(
        run("CREATE SECRET x (TYPE demo, PROVIDER nope)"),
        DuckDBError::InputInvalid
    );
    Ok(())
}

#[test]
fn test_redeclared_parameter_takes_the_last_type() -> Result<()> {
    let (_env, conn) = connect()?;
    let calls = Arc::new(AtomicUsize::new(0));
    SecretFunctionBuilder::new(Demo { calls: calls.clone() }, "redeclared", "config")
        .default_provider()
        .parameter("port", String::logical_type(&conn)?)
        .parameter("PORT", i32::logical_type(&conn)?)
        .register(&conn)?;
    assert_eq!(
        error_code(conn.execute("CREATE SECRET r (TYPE redeclared, port 'abc')", Parameters::None)),
        DuckDBError::QueryBinder
    );
    conn.execute("CREATE SECRET r (TYPE redeclared, port '7')", Parameters::None)?;
    let secret = Secret::find(&conn, "r")?.expect("created");
    assert_eq!(i32::from_value(&secret.value("port")?.expect("set"))?, Some(7));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    Ok(())
}

#[test]
fn test_callback_panic() -> Result<()> {
    let (_env, conn) = connect()?;
    SecretFunctionBuilder::new(Panicking, "panicking", "config")
        .default_provider()
        .register(&conn)?;
    let error = conn
        .execute("CREATE SECRET (TYPE panicking)", Parameters::None)
        .unwrap_err();
    assert!(error.message.contains("the secret provider panicked"), "{error}");
    Ok(())
}

#[test]
fn test_registration_errors() -> Result<()> {
    let (_env, conn) = connect()?;
    let (calls, _log) = register_providers(&conn)?;
    let demo = |provider: &str| SecretFunctionBuilder::new(Demo { calls: calls.clone() }, "demo", provider.to_owned());

    // One function per type and provider, and only the function defining a type can be its default.
    assert_eq!(error_code(demo("config").register(&conn)), DuckDBError::InputInvalid);
    assert_eq!(
        error_code(demo("other").default_provider().register(&conn)),
        DuckDBError::InputInvalid
    );
    demo("other").register(&conn)?;
    conn.execute("CREATE SECRET y (TYPE demo, PROVIDER other)", Parameters::None)?;
    assert_eq!(
        Secret::find(&conn, "y")?.unwrap().property(Property::Provider)?,
        "other"
    );

    // A function needs a type and a provider.
    assert_eq!(
        error_code(SecretFunctionBuilder::new(Swapper, "", "config").register(&conn)),
        DuckDBError::InputInvalid
    );
    assert_eq!(
        error_code(SecretFunctionBuilder::new(Swapper, "no_provider", "").register(&conn)),
        DuckDBError::InputInvalid
    );
    Ok(())
}

#[test]
fn test_connection_lookup_find_and_create() -> Result<()> {
    let (_env, conn) = connect()?;
    let (calls, _log) = register_providers(&conn)?;
    conn.execute(
        "CREATE SECRET s1 (TYPE demo, region 'eu', token 'shh')",
        Parameters::None,
    )?;

    let (s1, _score) = Secret::lookup(&conn, "demo://x", "demo")?.expect("s1 matches");
    let s1 = record(&s1)?;
    assert_eq!((s1.name.as_str(), s1.values["region"].as_str()), ("s1", "eu"));
    assert_eq!(s1.redacted, ["token"]);
    assert!(Secret::lookup(&conn, "other://x", "demo")?.is_none());
    assert!(Secret::lookup(&conn, "demo://x", "no_such_type")?.is_none());
    assert!(Secret::find(&conn, "s1")?.is_some());
    assert!(Secret::find(&conn, "nope")?.is_none());

    // A built secret is created through its provider: its keys are the provider's named parameters.
    let mut request = Secret::new(&conn)?;
    request.set_property(Property::Type, "demo")?;
    request.set_property(Property::Name, "s2")?;
    request.add_scope("made://")?;
    request.set_value("port", &7_i32.value(&conn)?)?;
    let created = record(&Secret::create(&conn, &request, OnConflict::Error)?.expect("created"))?;
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        (
            created.name.as_str(),
            created.provider.as_str(),
            created.values["port"].as_str()
        ),
        ("s2", "config", "7")
    );
    assert_eq!(created.scopes, ["made://"]);

    // The same name again: the conflict behavior decides.
    request.set_value("port", &8_i32.value(&conn)?)?;
    assert_eq!(
        error_code(Secret::create(&conn, &request, OnConflict::Error)),
        DuckDBError::InputInvalid
    );
    let kept = Secret::create(&conn, &request, OnConflict::Ignore)?.expect("the existing secret");
    assert_eq!(record(&kept)?.values["port"], "7");
    let replaced = Secret::create(&conn, &request, OnConflict::Replace)?.expect("the new secret");
    assert_eq!(record(&replaced)?.values["port"], "8");
    assert!(Secret::lookup(&conn, "made://x", "demo")?.is_some());

    // A request needs a type.
    request.set_property(Property::Type, "")?;
    assert_eq!(
        error_code(Secret::create(&conn, &request, OnConflict::Replace)),
        DuckDBError::InputInvalid
    );
    Ok(())
}

#[test]
fn test_unnamed_secret_gets_the_default_name() -> Result<()> {
    let (_env, conn) = connect()?;
    register_providers(&conn)?;
    let mut request = Secret::new(&conn)?;
    request.set_property(Property::Type, "demo")?;
    let created = Secret::create(&conn, &request, OnConflict::Error)?.expect("created");
    assert_eq!(created.property(Property::Name)?, "__default_demo");
    assert_eq!(
        error_code(Secret::create(&conn, &request, OnConflict::Error)),
        DuckDBError::InputInvalid
    );
    Ok(())
}

#[test]
fn test_context_creates_transaction_secrets() -> Result<()> {
    let (_env, conn) = connect()?;
    let (_calls, log) = register_providers(&conn)?;

    conn.execute("BEGIN", Parameters::None)?;
    let vended = probe(&conn, &log, "vend 'vended_1'")?.vended.expect("created");
    assert_eq!(
        (vended.name.as_str(), vended.persist_type.as_str()),
        ("vended_1", "transaction")
    );
    // Visible inside the transaction, by path and by name, with the values the provider stored.
    let seen = probe(&conn, &log, "path 'txn://a', by_name 'vended_1'")?;
    let (found, _) = seen.found.expect("visible by path");
    assert_eq!(
        (found.name.as_str(), found.values["region"].as_str()),
        ("vended_1", "vended")
    );
    assert!(seen.by_name.is_some());
    conn.execute("COMMIT", Parameters::None)?;

    let seen = probe(&conn, &log, "path 'txn://a', by_name 'vended_1'")?;
    assert!(seen.found.is_none());
    assert!(seen.by_name.is_none());
    Ok(())
}

#[test]
fn test_connection_transaction_secrets() -> Result<()> {
    let (_env, conn) = connect()?;
    register_providers(&conn)?;
    let create = || -> Result<()> {
        let mut request = Secret::new(&conn)?;
        request.set_property(Property::Type, "demo")?;
        request.set_property(Property::PersistType, "TRANSACTION")?;
        request.add_scope("txn://")?;
        Secret::create(&conn, &request, OnConflict::Error)?;
        Ok(())
    };
    let visible = || Secret::lookup(&conn, "txn://x", "demo").map(|found| found.is_some());

    conn.execute("BEGIN", Parameters::None)?;
    create()?;
    assert!(visible()?);
    conn.execute("COMMIT", Parameters::None)?;
    assert!(!visible()?);

    // Outside an explicit transaction it ends with the implicit one.
    create()?;
    assert!(!visible()?);
    Ok(())
}

#[test]
fn test_built_secret_accessors() -> Result<()> {
    let (_env, conn) = connect()?;
    let mut secret = Secret::new(&conn)?;

    for property in [Property::Type, Property::Provider, Property::Name, Property::Storage] {
        assert_eq!(secret.property(property)?, "");
    }
    assert_eq!(secret.property(Property::PersistType)?, "default");
    assert_eq!(
        error_code(secret.set_property(Property::PersistType, "bogus")),
        DuckDBError::InputInvalid
    );
    secret.set_property(Property::PersistType, "TEMPORARY")?;
    assert_eq!(secret.property(Property::PersistType)?, "temporary");

    assert_eq!(secret.scope_count()?, 0);
    secret.add_scope("a://")?;
    secret.add_scope("b://")?;
    assert_eq!(secret.scopes().collect::<Result<Vec<_>>>()?, ["a://", "b://"]);
    assert_eq!(error_code(secret.scope(2)), DuckDBError::InputOutOfRange);
    secret.clear_scopes()?;
    assert_eq!(secret.scope_count()?, 0);

    // Keys match case-insensitively and keep their first casing; a missing key is `None`, not a NULL value.
    assert_eq!(secret.key_count()?, 0);
    secret.set_value("Key", &"one".value(&conn)?)?;
    secret.set_value("KEY", &"two".value(&conn)?)?;
    assert_eq!(secret.keys().collect::<Result<Vec<_>>>()?, ["Key"]);
    assert_eq!(string_option(&secret, "key")?.as_deref(), Some("two"));
    assert_eq!(error_code(secret.key(1)), DuckDBError::InputOutOfRange);
    assert!(secret.value("missing")?.is_none());

    // A key can be redacted before it holds a value, but only reads as redacted once it does.
    assert!(!secret.is_redacted("key")?);
    secret.add_redacted_key("KEY")?;
    secret.add_redacted_key("later")?;
    assert!(secret.is_redacted("key")?);
    assert!(!secret.is_redacted("later")?);
    secret.set_value("later", &"three".value(&conn)?)?;
    assert!(secret.is_redacted("later")?);
    assert!(!secret.is_redacted("missing")?);
    Ok(())
}

#[test]
fn test_swapped_output_is_not_freed() -> Result<()> {
    let (_env, conn) = connect()?;
    SecretFunctionBuilder::new(Swapper, "swap", "config")
        .default_provider()
        .register(&conn)?;
    for _ in 0..20 {
        conn.execute("CREATE OR REPLACE SECRET swapped (TYPE swap)", Parameters::None)?;
    }
    // DuckDB keeps the output it handed out, untouched by the swapped-in secret.
    let secret = Secret::find(&conn, "swapped")?.expect("created");
    assert_eq!(secret.property(Property::Type)?, "swap");
    assert_eq!(secret.key_count()?, 0);
    Ok(())
}

#[test]
fn test_owned_secrets_outlive_the_connection_and_are_send() -> Result<()> {
    fn assert_send<T: Send>() {}
    assert_send::<Secret<'static>>();

    let secret = {
        let (_env, conn) = connect()?;
        register_providers(&conn)?;
        conn.execute("CREATE SECRET s (TYPE demo, region 'eu')", Parameters::None)?;
        Secret::find(&conn, "s")?.expect("created")
    };
    let region = std::thread::spawn(move || string_option(&secret, "region"))
        .join()
        .unwrap()?;
    assert_eq!(region.as_deref(), Some("eu"));
    Ok(())
}
