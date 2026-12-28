use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
};

use super::*;
use crate::{
    AsRaw, Error, Parameters, ToValue, check_api_call,
    connection::Connection,
    enums::{FileFlag, FileType},
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    file::{FileBuilder, FileListing, FileMetadata, FileSystem},
    raw::RawExt,
};

#[derive(Default)]
struct Files {
    contents: BTreeMap<String, Vec<u8>>,
    directories: BTreeSet<String>,
}

#[derive(Default)]
struct Store {
    files: Mutex<Files>,
    opens: AtomicUsize,
    opens_with_context: AtomicUsize,
    file_calls_with_context: AtomicUsize,
    closes: AtomicUsize,
    aborts: AtomicUsize,
    syncs: AtomicUsize,
    truncates: AtomicUsize,
    hint: Mutex<Option<i32>>,
}

impl Store {
    fn with(files: &[(&str, &str)]) -> Arc<Self> {
        let store = Arc::new(Self::default());
        for (path, text) in files {
            store.files().contents.insert((*path).into(), text.as_bytes().to_vec());
        }
        store
    }

    fn files(&self) -> MutexGuard<'_, Files> {
        self.files.lock().unwrap()
    }

    fn paths(&self) -> Vec<String> {
        self.files().contents.keys().cloned().collect()
    }
}

fn count(counter: &AtomicUsize) -> usize {
    counter.load(Ordering::Relaxed)
}

fn bump(counter: &AtomicUsize) {
    counter.fetch_add(1, Ordering::Relaxed);
}

fn not_found(path: &str) -> Error {
    Error {
        code: DuckDBError::IoFileNotFound,
        message: format!("mem: no such file: {path}"),
    }
}

fn sized(size: usize) -> Result<FileMetadata> {
    let mut metadata = FileMetadata::new()?;
    metadata.set_size(size)?;
    Ok(metadata)
}

/// Supports a single `*`, which is all the tests use.
fn matches(pattern: &str, path: &str) -> bool {
    match pattern.split_once('*') {
        Some((prefix, suffix)) => {
            path.len() >= prefix.len() + suffix.len() && path.starts_with(prefix) && path.ends_with(suffix)
        }
        None => pattern == path,
    }
}

struct MemFs(Arc<Store>);

struct MemFile {
    path: String,
}

impl VirtualFileSystemCallbacks for MemFs {
    type File = MemFile;

    fn file_open(&self, input: VFSFileOpenInput<'_>) -> Result<OpenedFile<MemFile>> {
        bump(&self.0.opens);
        if input.context()?.is_some() {
            bump(&self.0.opens_with_context);
        }
        *self.0.hint.lock().unwrap() = match input.metadata().value("mem_hint")? {
            Some(value) => value.get()?,
            None => None,
        };

        let path = input.path();
        let contents = &mut self.0.files().contents;
        match contents.get_mut(path) {
            Some(_) if input.has_flag(FileFlag::ExclusiveCreate) => {
                return Err(Error {
                    code: DuckDBError::IoFileExists,
                    message: format!("mem: file exists: {path}"),
                });
            }
            Some(data) if input.has_flag(FileFlag::CreateNew) => data.clear(),
            Some(_) => {}
            None if input.has_flag(FileFlag::Create) || input.has_flag(FileFlag::CreateNew) => {
                contents.insert(path.into(), Vec::new());
            }
            None => return Err(not_found(path)),
        }

        Ok(OpenedFile::new(MemFile { path: path.into() }))
    }

    fn file_read_at(
        &self,
        input: VFSFileReadAtInput<'_>,
        file: &MemFile,
        output: &mut VFSReadBuffer<'_>,
    ) -> Result<()> {
        // SAFETY: the handle is only compared.
        assert!(!unsafe { input.get_raw() }.is_null());
        if input.context()?.is_some() {
            bump(&self.0.file_calls_with_context);
        }
        let files = self.0.files();
        let data = files.contents[&file.path].get(input.location()..).unwrap_or_default();
        // Short reads, so DuckDB has to ask again.
        output.write(&data[..data.len().min(1000)]);
        Ok(())
    }

    fn file_sync(&self, _input: VFSFileSyncInput<'_>, _file: &MemFile) -> Result<()> {
        bump(&self.0.syncs);
        Ok(())
    }

    fn file_close(&self, _input: VFSFileCloseInput<'_>, _file: &mut MemFile) -> Result<()> {
        bump(&self.0.closes);
        Ok(())
    }
}

impl VirtualFileSystemWriteCallback for MemFs {
    fn file_write_at(&self, input: VFSFileWriteAtInput<'_>, file: &MemFile) -> Result<usize> {
        // Short writes, so DuckDB has to write the rest.
        let data = &input.data()[..input.data().len().min(1000)];
        let end = input.location() + data.len();
        let mut files = self.0.files();
        let contents = files.contents.get_mut(&file.path).unwrap();
        if contents.len() < end {
            contents.resize(end, 0);
        }
        contents[input.location()..end].copy_from_slice(data);
        Ok(data.len())
    }
}

impl VirtualFileSystemAbortCallback for MemFs {
    fn file_abort(&self, _input: VFSFileAbortInput<'_>, file: &mut MemFile) -> Result<()> {
        bump(&self.0.aborts);
        self.0.files().contents.remove(&file.path);
        Ok(())
    }
}

impl VirtualFileSystemFileStatCallback for MemFs {
    fn file_stat(&self, _input: VFSFileStatInput<'_>, file: &MemFile) -> Result<FileMetadata> {
        sized(self.0.files().contents[&file.path].len())
    }
}

impl VirtualFileSystemTruncateCallback for MemFs {
    fn file_truncate(&self, input: VFSFileTruncateInput<'_>, file: &MemFile) -> Result<()> {
        bump(&self.0.truncates);
        let mut files = self.0.files();
        files.contents.get_mut(&file.path).unwrap().truncate(input.size());
        Ok(())
    }
}

impl VirtualFileSystemStatCallback for MemFs {
    fn stat(&self, input: VFSStatInput<'_>) -> Result<Option<FileMetadata>> {
        let files = self.0.files();
        if let Some(data) = files.contents.get(input.path()) {
            return sized(data.len()).map(Some);
        }
        if files.directories.contains(input.path()) {
            let mut metadata = FileMetadata::new()?;
            metadata.set_type(FileType::Directory)?;
            return Ok(Some(metadata));
        }
        Ok(None)
    }
}

impl VirtualFileSystemListCallback for MemFs {
    fn list(&self, input: VFSListInput<'_>) -> Result<FileListing> {
        let prefix = format!("{}/", input.path());
        let files = self.0.files();
        let mut listing = FileListing::new()?;
        for (paths, file_type) in [
            (files.contents.keys().collect::<Vec<_>>(), FileType::Regular),
            (files.directories.iter().collect(), FileType::Directory),
        ] {
            for name in paths.into_iter().filter_map(|path| path.strip_prefix(&prefix)) {
                if !name.contains('/') {
                    listing.add_entry(name, file_type, None)?;
                }
            }
        }
        Ok(listing)
    }
}

impl VirtualFileSystemGlobCallback for MemFs {
    fn glob(&self, input: VFSGlobInput<'_>) -> Result<FileListing> {
        let mut listing = FileListing::new()?;
        for (path, data) in &self.0.files().contents {
            if matches(input.pattern(), path) {
                listing.add_entry(path, FileType::Regular, Some(sized(data.len())?.as_view()?))?;
            }
        }
        Ok(listing)
    }
}

impl VirtualFileSystemRemoveFileCallback for MemFs {
    fn remove_file(&self, input: VFSRemoveFileInput<'_>) -> Result<()> {
        match self.0.files().contents.remove(input.path()) {
            Some(_) => Ok(()),
            None => Err(not_found(input.path())),
        }
    }
}

impl VirtualFileSystemCreateDirectoryCallback for MemFs {
    fn create_directory(&self, input: VFSCreateDirectoryInput<'_>) -> Result<()> {
        self.0.files().directories.insert(input.path().into());
        Ok(())
    }
}

impl VirtualFileSystemRemoveDirectoryCallback for MemFs {
    fn remove_directory(&self, input: VFSRemoveDirectoryInput<'_>) -> Result<()> {
        let inside = |path: &String| {
            path.strip_prefix(input.path())
                .is_some_and(|rest| rest.starts_with('/'))
        };
        let mut files = self.0.files();
        files.contents.retain(|path, _| !inside(path));
        files.directories.retain(|path| path != input.path() && !inside(path));
        Ok(())
    }
}

impl VirtualFileSystemMoveCallback for MemFs {
    fn move_file(&self, input: VFSMoveInput<'_>) -> Result<()> {
        let mut files = self.0.files();
        let data = files
            .contents
            .remove(input.source())
            .ok_or_else(|| not_found(input.source()))?;
        files.contents.insert(input.target().into(), data);
        Ok(())
    }
}

fn mem(store: &Arc<Store>) -> VirtualFileSystemBuilder<MemFs> {
    VirtualFileSystemBuilder::new("mem", MemFs(store.clone()))
        .add_prefix("mem://")
        .with_write()
        .with_abort()
        .with_file_stat()
        .with_truncate()
        .with_stat()
        .with_list()
        .with_glob()
        .with_remove_file()
        .with_create_directory()
        .with_remove_directory()
        .with_move()
}

fn connect() -> Result<Connection> {
    Environment::new()?.open(StorageLocation::InMemory)?.connect()
}

fn query_i64(conn: &Connection, sql: &str) -> Result<Vec<i64>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut values = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        let vector = chunk.get_vector_at::<i64>(0)?;
        let reader = vector.reader()?;
        for row in 0..chunk.row_count()? {
            values.push(*reader.get(row)?.unwrap());
        }
    }
    Ok(values)
}

#[test]
fn reads_and_globs() -> Result<()> {
    let store = Store::with(&[
        ("mem://data/a.csv", "i,s\n1,one\n2,two\n"),
        ("mem://data/b.csv", "i,s\n3,three\n"),
        ("mem://data/notes.txt", "not a csv"),
    ]);
    let conn = connect()?;
    mem(&store).register(&conn)?;

    assert_eq!(
        query_i64(&conn, "SELECT i FROM read_csv('mem://data/*.csv') ORDER BY i")?,
        [1, 2, 3]
    );
    assert_eq!(
        FileSystem::new(&conn)?.glob("mem://data/*.csv")?,
        ["mem://data/a.csv", "mem://data/b.csv"]
    );

    assert!(count(&store.opens) > 0);
    assert_eq!(count(&store.opens_with_context), count(&store.opens));
    assert_eq!(count(&store.file_calls_with_context), 0);
    assert_eq!(count(&store.closes), count(&store.opens));
    Ok(())
}

#[test]
fn closed_file_reaches_no_callback() -> Result<()> {
    let store = Store::with(&[("mem://a.txt", "duck")]);
    let conn = connect()?;
    mem(&store).register(&conn)?;

    let file = FileBuilder::new(&FileSystem::new(&conn)?, "mem://a.txt")?
        .read()
        .open()?;
    file.close()?;
    file.close()?;
    file.abort()?;
    assert!(file.read(1).is_err());
    assert!(file.stat().is_err());
    drop(file);

    assert_eq!(count(&store.closes), 1);
    assert_eq!(count(&store.aborts), 0);
    Ok(())
}

#[test]
fn copies_and_manages_files() -> Result<()> {
    let store = Store::with(&[]);
    let conn = connect()?;
    mem(&store).register(&conn)?;

    conn.execute(
        "COPY (SELECT range AS i FROM range(10000)) TO 'mem://x.csv'",
        Parameters::None,
    )?;
    assert_eq!(
        query_i64(&conn, "SELECT sum(i)::BIGINT FROM read_csv('mem://x.csv')")?,
        [49995000]
    );

    let fs = FileSystem::new(&conn)?;
    assert!(fs.exists("mem://x.csv")?);
    assert!(!fs.exists("mem://missing.csv")?);
    fs.move_item("mem://x.csv", "mem://y.csv")?;
    assert_eq!(store.paths(), ["mem://y.csv"]);
    let error = fs.move_item("mem://x.csv", "mem://z.csv").unwrap_err();
    assert_eq!(error.code, DuckDBError::IoFileNotFound);
    assert!(fs.remove("mem://y.csv")?);
    assert!(!fs.remove("mem://y.csv")?);
    Ok(())
}

#[test]
fn writes_partitions_into_directories() -> Result<()> {
    let store = Store::with(&[]);
    let conn = connect()?;
    mem(&store).register(&conn)?;
    let copy = |rows: i32, options: &str| {
        conn.execute(
            format!(
                "COPY (SELECT range AS i, range % 2 AS p FROM range({rows})) TO 'mem://out' \
                 (FORMAT csv, PARTITION_BY (p){options})"
            ),
            Parameters::None,
        )
    };

    copy(4, "")?;
    assert!(store.files().directories.contains("mem://out/p=1"));
    // Listing the directory shows that it is not empty.
    assert!(copy(4, "").is_err());

    // Overwriting removes the files, but keeps the directories.
    copy(1, ", OVERWRITE")?;
    assert_eq!(store.paths().len(), 1);

    let fs = FileSystem::new(&conn)?;
    check_api_call!(
        ffi::duckdb_v2_file_system_remove_directory,
        fs.raw(),
        c"mem://out".as_ptr(),
        "mem://out".len() as u64
    )?;
    assert!(store.paths().is_empty());
    assert!(store.files().directories.is_empty());
    Ok(())
}

#[test]
fn attaches_a_database() -> Result<()> {
    let store = Store::with(&[]);
    {
        let conn = connect()?;
        mem(&store).register(&conn)?;
        for sql in [
            "ATTACH 'mem://test.db' AS db",
            "CREATE TABLE db.t AS SELECT range AS i FROM range(10)",
            "CHECKPOINT db",
            "CREATE TABLE db.big AS SELECT hash(range) AS i FROM range(500000)",
            "CHECKPOINT db",
            "DROP TABLE db.big",
            "CHECKPOINT db",
            // Blocks freed by one checkpoint are cut off by the next.
            "INSERT INTO db.t VALUES (10)",
            "CHECKPOINT db",
            "DETACH db",
        ] {
            conn.execute(sql, Parameters::None)?;
        }
    }
    assert!(count(&store.opens_with_context) < count(&store.opens));
    assert!(count(&store.syncs) > 0);
    assert!(count(&store.truncates) > 0);

    let conn = connect()?;
    mem(&store).register(&conn)?;
    conn.execute("ATTACH 'mem://test.db' AS db (READ_ONLY)", Parameters::None)?;
    assert_eq!(query_i64(&conn, "SELECT sum(i)::BIGINT FROM db.t")?, [55]);
    Ok(())
}

const FAILING_COPY: &str = "COPY (SELECT CASE WHEN range = 90000 THEN error('stop') ELSE range::VARCHAR END \
                            FROM range(100000)) TO 'mem://x.csv' (FORMAT csv, USE_TMP_FILE false)";

#[test]
fn aborts_a_failed_write() -> Result<()> {
    let store = Store::with(&[]);
    let conn = connect()?;
    mem(&store).register(&conn)?;

    assert!(conn.execute(FAILING_COPY, Parameters::None).is_err());
    assert_eq!(count(&store.aborts), 1);
    assert_eq!(count(&store.closes), 0);
    assert!(store.paths().is_empty());
    Ok(())
}

#[test]
fn reports_open_errors_and_hints() -> Result<()> {
    let store = Store::with(&[("mem://v.txt", "x")]);
    let conn = connect()?;
    mem(&store).register(&conn)?;
    let fs = FileSystem::new(&conn)?;

    let error = FileBuilder::new(&fs, "mem://missing")?.read().open().unwrap_err();
    assert_eq!(error.code, DuckDBError::IoFileNotFound);
    assert!(error.message.contains("mem: no such file"), "{}", error.message);

    let error = FileBuilder::new(&fs, "mem://v.txt")?
        .write()
        .exclusive_create()
        .open()
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::IoFileExists);

    FileBuilder::new(&fs, "mem://v.txt")?
        .read()
        .set_value("mem_hint", &42_i32.value(&conn)?)?
        .open()?;
    assert_eq!(*store.hint.lock().unwrap(), Some(42));
    Ok(())
}

/// Implements only what is required, and optionally reports the size when opening.
struct Minimal {
    report_size: bool,
    opens: Arc<AtomicUsize>,
    closes: Arc<AtomicUsize>,
}

impl Minimal {
    fn new(report_size: bool) -> Self {
        Self {
            report_size,
            opens: Arc::default(),
            closes: Arc::default(),
        }
    }
}

const TEXT: &[u8] = b"hello";

impl VirtualFileSystemCallbacks for Minimal {
    type File = ();

    fn file_open(&self, _input: VFSFileOpenInput<'_>) -> Result<OpenedFile<()>> {
        bump(&self.opens);
        let opened = OpenedFile::new(());
        Ok(if self.report_size {
            opened.metadata(sized(TEXT.len())?)
        } else {
            opened
        })
    }

    fn file_read_at(&self, input: VFSFileReadAtInput<'_>, _file: &(), output: &mut VFSReadBuffer<'_>) -> Result<()> {
        output.write(TEXT.get(input.location()..).unwrap_or_default());
        Ok(())
    }

    fn file_close(&self, _input: VFSFileCloseInput<'_>, _file: &mut ()) -> Result<()> {
        bump(&self.closes);
        Ok(())
    }
}

impl VirtualFileSystemWriteCallback for Minimal {
    fn file_write_at(&self, input: VFSFileWriteAtInput<'_>, _file: &()) -> Result<usize> {
        Ok(input.data().len())
    }
}

impl VirtualFileSystemClaimCallback for Minimal {
    fn claim(&self, input: VFSClaimInput<'_>) -> Result<bool> {
        Ok(input.path().ends_with(".mini"))
    }
}

impl VirtualFileSystemGlobCallback for Minimal {
    fn glob(&self, input: VFSGlobInput<'_>) -> Result<FileListing> {
        let mut listing = FileListing::new()?;
        listing.add_entry(input.pattern(), FileType::Regular, Some(sized(TEXT.len())?.as_view()?))?;
        Ok(listing)
    }
}

fn minimal(report_size: bool) -> VirtualFileSystemBuilder<Minimal> {
    VirtualFileSystemBuilder::new("minimal", Minimal::new(report_size)).add_prefix("min://")
}

#[test]
fn open_reports_metadata() -> Result<()> {
    for report_size in [true, false] {
        let conn = connect()?;
        minimal(report_size).register(&conn)?;
        let fs = FileSystem::new(&conn)?;
        let file = FileBuilder::new(&fs, "min://file")?.read().open()?;

        assert_eq!(file.size().ok(), report_size.then_some(5));
        assert_eq!(file.read(10)?, TEXT);
    }
    Ok(())
}

#[test]
fn open_without_metadata_keeps_what_the_listing_reported() -> Result<()> {
    let conn = connect()?;
    minimal(false).with_glob().register(&conn)?;

    assert_eq!(
        query_i64(
            &conn,
            "SELECT size::BIGINT FROM read_text('min://file') WHERE content = 'hello'"
        )?,
        [5]
    );
    Ok(())
}

#[test]
fn claims_paths() -> Result<()> {
    let conn = connect()?;
    minimal(true).with_claim().register(&conn)?;
    let fs = FileSystem::new(&conn)?;

    assert_eq!(FileBuilder::new(&fs, "anything.mini")?.read().open()?.read(10)?, TEXT);
    let error = FileBuilder::new(&fs, "/missing/anything.txt")?
        .read()
        .open()
        .unwrap_err();
    assert_eq!(error.code, DuckDBError::IoFileNotFound);
    Ok(())
}

#[test]
fn needs_write_callbacks_to_write() -> Result<()> {
    let conn = connect()?;
    minimal(true).register(&conn)?;
    assert!(
        conn.execute("COPY (SELECT 1) TO 'min://x.csv'", Parameters::None)
            .is_err()
    );
    Ok(())
}

#[test]
fn failed_write_closes_without_abort_callback() -> Result<()> {
    let conn = connect()?;
    let fs = Minimal::new(true);
    let (opens, closes) = (fs.opens.clone(), fs.closes.clone());
    VirtualFileSystemBuilder::new("minimal", fs)
        .add_prefix("mem://")
        .with_write()
        .register(&conn)?;

    assert!(conn.execute(FAILING_COPY, Parameters::None).is_err());
    assert!(count(&opens) > 0);
    assert_eq!(count(&closes), count(&opens));
    Ok(())
}

/// Forwards `over://x` to `mem://x`.
struct Overlay;

impl VirtualFileSystemCallbacks for Overlay {
    type File = Mutex<crate::file::File>;

    fn file_open(&self, input: VFSFileOpenInput<'_>) -> Result<OpenedFile<Self::File>> {
        let path = input.path().replace("over://", "mem://");
        let file = FileBuilder::new(&input.file_system()?, &path)?.read().open()?;
        let mut metadata = FileMetadata::new()?;
        metadata.copy(&input.metadata())?;
        metadata.set_size(file.size()? as usize)?;
        Ok(OpenedFile::new(Mutex::new(file)).metadata(metadata))
    }

    fn file_read_at(
        &self,
        input: VFSFileReadAtInput<'_>,
        file: &Self::File,
        output: &mut VFSReadBuffer<'_>,
    ) -> Result<()> {
        let file = file.lock().unwrap();
        file.seek(input.location())?;
        output.write_with(|buffer| file.read_into(buffer))?;
        Ok(())
    }
}

#[test]
fn delegates_to_another_file_system() -> Result<()> {
    let store = Store::with(&[("mem://a.csv", "i\n1\n2\n")]);
    let conn = connect()?;
    mem(&store).register(&conn)?;
    VirtualFileSystemBuilder::new("overlay", Overlay)
        .add_prefix("over://")
        .register(&conn)?;

    assert_eq!(query_i64(&conn, "SELECT i FROM read_csv('over://a.csv')")?, [1, 2]);
    assert_eq!(count(&store.closes), count(&store.opens));
    Ok(())
}

#[test]
fn validates_registration_and_drops_the_implementation() -> Result<()> {
    let store = Store::with(&[]);
    {
        let conn = connect()?;
        let builder = |name: &str| VirtualFileSystemBuilder::new(name, MemFs(store.clone()));

        assert!(builder("mem").register(&conn).is_err());
        assert!(builder("").add_prefix("mem://").register(&conn).is_err());
        assert!(builder("mem").add_prefix("").register(&conn).is_err());
        drop(builder("mem"));
        assert_eq!(Arc::strong_count(&store), 1);

        builder("mem").add_prefix("mem://").register(&conn)?;
        assert_eq!(Arc::strong_count(&store), 2);
        assert!(builder("mem").add_prefix("other://").register(&conn).is_err());
        assert_eq!(Arc::strong_count(&store), 2);
    }
    assert_eq!(Arc::strong_count(&store), 1);
    Ok(())
}

#[test]
fn read_buffer_counts_what_is_written() -> Result<()> {
    let mut bytes = [0; 6];
    let mut buffer = VFSReadBuffer::new(&mut bytes);

    assert_eq!(buffer.write(b"ab"), 2);
    assert_eq!(
        buffer.write_with(|space| {
            space[0] = b'c';
            Ok(1)
        })?,
        1
    );
    assert_eq!((buffer.written(), buffer.remaining()), (3, 3));

    assert!(buffer.write_with(|space| Ok(space.len() + 1)).is_err());
    assert!(buffer.write_with(|_| Err(Error::api_error("failed"))).is_err());
    assert_eq!(buffer.written(), 3);

    assert_eq!(buffer.write(b"defgh"), 3);
    assert_eq!(buffer.write(b"i"), 0);
    assert_eq!(&bytes, b"abcdef");
    Ok(())
}
