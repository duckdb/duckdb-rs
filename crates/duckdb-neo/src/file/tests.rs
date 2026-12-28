use std::path::{Path, PathBuf};

use crate::{
    Parameters, ToValue,
    enums::FileType,
    environment::{Environment, StorageLocation},
    error::DuckDBError,
    file::{File, FileBuilder, FileListing, FileMetadata, FileSystem},
};

#[test]
fn test_file_builder_flags() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("flags.txt");
    let path = path.to_str().unwrap();
    let builder = || FileBuilder::new(&fs, path);

    assert!(builder()?.open().is_err());
    assert!(!std::path::Path::new(path).exists());

    let file = builder()?.write().read().exclusive_create().open()?;
    assert_eq!(file.write(b"ok")?, 2);
    file.seek(0)?;
    assert_eq!(file.read(2)?, b"ok");
    Ok(())
}

#[test]
fn test_file_external_cache() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("cached.txt");
    std::fs::write(&path, b"cached bytes").unwrap();

    let file = FileBuilder::new(&fs, path.to_str().unwrap())?
        .read()
        .external_file_cache()
        .open()?;
    assert_eq!(file.read(12)?, b"cached bytes");
    Ok(())
}

#[test]
fn test_file_read_into() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read-into.txt");
    std::fs::write(&path, b"abcdef").unwrap();
    let file = FileBuilder::new(&fs, path.to_str().unwrap())?.read().open()?;

    let mut buffer = [0; 4];
    assert_eq!(file.read_into(&mut buffer)?, 4);
    assert_eq!(&buffer, b"abcd");
    assert_eq!(file.read_into(&mut buffer)?, 2);
    assert_eq!(&buffer, b"efcd");
    assert_eq!(file.read_into(&mut buffer)?, 0);
    assert_eq!(file.read_into(&mut [])?, 0);
    assert_eq!(file.tell()?, 6);

    let position: usize = 1;
    file.read_exact_at(position, &mut buffer)?;
    assert_eq!(&buffer, b"bcde");
    assert_eq!(file.tell()?, 6);
    assert!(file.read_exact_at(4, &mut buffer).is_err());
    Ok(())
}

#[test]
fn test_file_read() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;

    let fs = FileSystem::new(&conn)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("read.txt");

    let file = FileBuilder::new(&fs, path.to_str().unwrap())?
        .write()
        .create_new()
        .read()
        .open()?;

    file.write("HELLO RUST CLIENT!".as_bytes())?;
    file.write_at(11, "DUCKDB".as_bytes())?;

    file.sync()?;

    file.seek(6)?;

    let res = file.read(4)?;

    let res = String::from_utf8(res).unwrap();

    assert_eq!(res, "RUST");

    assert_eq!(file.tell()?, 10);

    assert_eq!(file.size()?, 18);

    assert_eq!(String::from_utf8(file.read_at(11, 6)?).unwrap(), "DUCKDB");

    file.close()?;

    Ok(())
}

#[test]
fn test_connection_file_keeps_connection_alive() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("keep-alive.txt");

    let file = {
        let fs = FileSystem::new(&conn)?;
        FileBuilder::new(&fs, path.to_str().unwrap())?
            .read()
            .write()
            .create()
            .open()?
    };

    drop(conn);
    drop(instance);
    drop(env);

    file.write(b"DuckDB")?;
    file.seek(0)?;
    assert_eq!(file.read(6)?, b"DuckDB");

    Ok(())
}

#[test]
fn test_instance_file_keeps_instance_alive() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("instance-keep-alive.txt");
    let file = {
        let fs = FileSystem::new(&instance)?;
        FileBuilder::new(&fs, path.to_str().unwrap())?
            .read()
            .write()
            .create()
            .open()?
    };

    drop(instance);
    assert_eq!(env.instance_count()?, 1);
    file.write(b"alive")?;
    assert_eq!(file.read_at(0, 5)?, b"alive");
    drop(file);
    assert_eq!(env.instance_count()?, 0);
    Ok(())
}

#[test]
fn test_connection_chunk_copy_keeps_database_alive() -> crate::Result<()> {
    use crate::{DuckDBType, data_chunk::DataChunk};

    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    let copy = {
        let mut chunk = DataChunk::create(&conn, [i32::logical_type(&conn)?], true)?;
        let mut vector = chunk.get_vector_at_mut::<i32>(0)?;
        vector.set_size(1)?;
        vector.writer()?.set(0, &42)?;
        chunk.copy(&conn)?
    };

    drop(conn);
    drop(instance);
    drop(env);
    assert_eq!(copy.row_count()?, 1);
    assert_eq!(copy.get_vector_at::<i32>(0)?.reader()?.get(0)?, Some(&42));
    Ok(())
}

#[test]
fn test_file_system_paths() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;

    let dir = tempfile::tempdir().unwrap();
    let path = |name: &str| dir.path().join(name).to_str().unwrap().to_string();

    for name in ["a.txt", "b.txt", "c.csv"] {
        FileBuilder::new(&fs, &path(name))?.write().create().open()?;
    }
    assert!(fs.exists(&path("a.txt"))?);
    assert!(!fs.exists(&path("missing.txt"))?);
    // A directory is not a file.
    assert!(!fs.exists(dir.path().to_str().unwrap())?);

    let mut matched = fs.glob(&path("*.txt"))?;
    matched.sort();
    assert_eq!(matched, [path("a.txt"), path("b.txt")]);
    assert!(fs.glob(&path("*.json"))?.is_empty());

    fs.move_item(&path("a.txt"), &path("moved.txt"))?;
    assert!(!fs.exists(&path("a.txt"))?);
    assert!(fs.exists(&path("moved.txt"))?);

    assert!(fs.remove(&path("moved.txt"))?);
    // Removing a missing file is not an error.
    assert!(!fs.remove(&path("moved.txt"))?);

    assert!(!fs.is_remote(&path("b.txt"))?);
    assert!(fs.is_remote("s3://bucket/data.parquet")?);

    Ok(())
}

#[test]
fn test_file_open_modes_and_hints() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    let fs = FileSystem::new(&conn)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("modes.txt");
    let path = path.to_str().unwrap();
    assert!(FileBuilder::new(&fs, path)?.read().open().is_err());

    let file = FileBuilder::new(&fs, path)?.write().exclusive_create().open()?;
    file.write(b"abc")?;
    drop(file);
    assert!(FileBuilder::new(&fs, path)?.write().exclusive_create().open().is_err());

    let file = FileBuilder::new(&fs, path)?
        .write()
        .append()
        .set_value("unknown_hint", &42_i32.value(&conn)?)?
        .open()?;
    file.write(b"def")?;
    drop(file);
    assert_eq!(std::fs::read(path).unwrap(), b"abcdef");

    let file = FileBuilder::new(&fs, path)?.read().write().parallel_access().open()?;
    file.write_at(2, b"XY")?;
    assert_eq!(file.read_at(1, 4)?, b"bXYe");
    assert_eq!(file.tell()?, 0);
    assert!(file.read_at(6, 1).is_err());
    file.seek(6)?;
    assert!(file.read(1)?.is_empty());
    Ok(())
}

#[test]
fn test_file_stat_and_truncate() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat.txt");

    let file = FileBuilder::new(&fs, &path)?.read().write().create().open()?;
    assert_eq!(file.stat()?.size()?, Some(0));
    file.write(b"DuckDB")?;

    let metadata = file.stat()?;
    assert_eq!(metadata.file_type()?, FileType::Regular);
    assert_eq!(metadata.size()?, Some(6));
    assert!(metadata.last_modified()?.is_some());

    file.truncate(4)?;
    assert_eq!(file.size()?, 4);
    assert_eq!(file.stat()?.size()?, Some(4));
    assert_eq!(file.read_at(0, 4)?, b"Duck");
    assert!(file.read_at(0, 5).is_err());
    file.close()?;
    assert_eq!(std::fs::read(&path).unwrap(), b"Duck");

    let read_only = FileBuilder::new(&fs, &path)?.read().open()?;
    assert!(read_only.truncate(0).is_err());
    assert_eq!(std::fs::read(&path).unwrap(), b"Duck");
    Ok(())
}

#[test]
fn test_file_abort_removes_exclusively_created_file() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("abort.txt");
    let create = || -> crate::Result<_> {
        let file = FileBuilder::new(&fs, &path)?.write().exclusive_create().open()?;
        file.write(b"partial")?;
        Ok(file)
    };

    create()?.abort()?;
    assert!(!path.exists());

    create()?.close()?;
    assert_eq!(std::fs::read(&path).unwrap(), b"partial");
    Ok(())
}

#[test]
fn test_file_abort_after_close() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();

    let path = dir.path().join("exclusive.txt");
    let file = FileBuilder::new(&fs, &path)?.write().exclusive_create().open()?;
    file.close()?;
    assert!(path.exists());
    file.abort()?;
    assert!(!path.exists());

    let path = dir.path().join("created.txt");
    let file = FileBuilder::new(&fs, &path)?.write().create().open()?;
    file.write(b"DuckDB")?;
    file.close()?;
    file.abort()?;
    assert_eq!(std::fs::read(&path).unwrap(), b"DuckDB");
    Ok(())
}

#[test]
fn test_file_operations_after_close() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("closed.txt");

    for finish in [File::close, File::abort] {
        let file = FileBuilder::new(&fs, &path)?.read().write().create().open()?;
        finish(&file)?;

        assert!(file.read(1).is_err());
        assert!(file.read_at(0, 1).is_err());
        assert!(file.write(b"x").is_err());
        assert!(file.write_at(0, b"x").is_err());
        // Windows only records the seek position, so it succeeds after close.
        #[cfg(not(windows))]
        assert!(file.seek(0).is_err());
        #[cfg(windows)]
        assert!(file.seek(0).is_ok());
        assert!(file.sync().is_err());
        file.close()?;
    }
    Ok(())
}

#[test]
fn test_file_system_stat() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stat.txt");

    assert!(fs.stat(&path)?.is_none());

    std::fs::write(&path, b"DuckDB").unwrap();
    let metadata = fs.stat(&path)?.expect("file exists");
    assert_eq!(metadata.file_type()?, FileType::Regular);
    assert_eq!(metadata.size()?, Some(6));
    assert!(metadata.last_modified()?.is_some());

    let metadata = fs.stat(dir.path())?.expect("directory exists");
    assert_eq!(metadata.file_type()?, FileType::Directory);
    Ok(())
}

#[test]
fn test_file_system_directories() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let parent = dir.path().join("parent");
    let nested = parent.join("nested");

    fs.create_directory(&nested)?;
    assert!(nested.is_dir());
    fs.create_directory(&nested)?;
    std::fs::write(parent.join("a.txt"), b"a").unwrap();
    std::fs::write(nested.join("b.txt"), b"b").unwrap();

    // Only direct children: `a.txt` and `nested`.
    let listing = fs.list_directory(&parent)?;
    let mut entries = (0..listing.entry_count()?)
        .map(|index| Ok((listing.entry_path::<str>(index)?, listing.entry_type(index)?)))
        .collect::<crate::Result<Vec<_>>>()?;
    entries.sort_by_key(|(name, _)| *name);
    assert_eq!(entries, [("a.txt", FileType::Regular), ("nested", FileType::Directory)]);

    fs.remove_directory(&parent)?;
    assert!(!parent.exists());
    assert_eq!(
        fs.remove_directory(&parent).unwrap_err().code,
        DuckDBError::IoFileNotFound
    );
    assert_eq!(
        fs.list_directory(&parent).unwrap_err().code,
        DuckDBError::IoFileNotFound
    );
    Ok(())
}

#[test]
fn test_file_listing_entries() -> crate::Result<()> {
    let mut metadata = FileMetadata::new()?;
    metadata.set_size(6)?;
    let mut listing = FileListing::new()?;
    assert_eq!(listing.entry_count()?, 0);
    listing.add_entry("s3://bucket/a.csv", FileType::Regular, Some(metadata.as_view()?))?;
    listing.add_entry("nested", FileType::Directory, None)?;
    drop(metadata);

    let url: &str = listing.entry_path(0)?;
    let path: &Path = listing.entry_path(0)?;
    let known = listing.entry_metadata(0)?;
    assert_eq!(url, "s3://bucket/a.csv");
    assert_eq!(path, Path::new("s3://bucket/a.csv"));
    assert_eq!(known.size()?, Some(6));

    // What is read borrows from the listing, not from the temporary view.
    let url: &str = listing.as_view()?.entry_path(0)?;
    assert_eq!(url, "s3://bucket/a.csv");

    let view = listing.as_view()?;
    assert_eq!(view.entry_count()?, 2);
    assert_eq!(view.entry_type(0)?, FileType::Regular);
    assert_eq!(view.entry_type(1)?, FileType::Directory);
    assert_eq!(view.entry_metadata(1)?.size()?, None);

    assert!(view.entry_path::<str>(2).is_err());
    assert!(view.entry_type(2).is_err());
    assert!(view.entry_metadata(2).is_err());
    Ok(())
}

// macOS file systems reject names that are not valid UTF-8.
#[cfg(target_os = "linux")]
#[test]
fn test_list_directory_non_utf8_name() -> crate::Result<()> {
    use std::os::unix::ffi::OsStrExt;

    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;
    let dir = tempfile::tempdir().unwrap();
    let name = Path::new(std::ffi::OsStr::from_bytes(b"\xff.txt"));
    std::fs::write(dir.path().join(name), b"duck").unwrap();

    let listing = fs.list_directory(dir.path())?;
    assert_eq!(listing.entry_path::<Path>(0)?, name);

    let mut copy = FileListing::new()?;
    copy.add_entry(name, listing.entry_type(0)?, Some(listing.entry_metadata(0)?))?;
    assert_eq!(copy.entry_path::<Path>(0)?, name);

    let error = listing.entry_path::<str>(0).unwrap_err();
    assert_eq!(error.code, DuckDBError::InputInvalid);
    assert!(error.message.contains("not valid UTF-8"), "{}", error.message);
    Ok(())
}

#[test]
fn test_file_metadata_fields() -> crate::Result<()> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;

    let mut metadata = FileMetadata::new()?;
    assert_eq!(metadata.file_type()?, FileType::Regular);
    assert_eq!(metadata.size()?, None);
    assert_eq!(metadata.last_modified()?, None);
    assert_eq!(metadata.version_tag()?, None);
    assert!(metadata.value("generation")?.is_none());

    metadata.set_type(FileType::Directory)?;
    metadata.set_size(6)?;
    metadata.set_last_modified(1_000_000)?;
    metadata.set_version_tag("v1")?;
    metadata.set_value("generation", &42_i32.value(&conn)?)?;

    let mut copy = FileMetadata::new()?;
    copy.copy(&metadata.as_view()?)?;
    drop(metadata);
    assert_eq!(copy.file_type()?, FileType::Directory);
    assert_eq!(copy.size()?, Some(6));
    assert_eq!(copy.last_modified()?, Some(1_000_000));
    assert_eq!(copy.version_tag()?, Some("v1"));
    let generation = copy.value("generation")?.expect("value was set");
    assert_eq!(generation.get::<i32>()?, Some(42));
    Ok(())
}

#[test]
fn test_glob_callback_error() -> crate::Result<()> {
    use crate::{
        error::{Error, check_api_call_no_err},
        ffi,
    };

    let mut error = std::ptr::null_mut();
    // SAFETY: the byte argument and output slot are valid; invalid UTF-8 creates an owned error handle.
    let code = unsafe { ffi::duckdb_v2_validate_utf8(b"\xff".as_ptr().cast(), 1, &mut error) };
    assert_ne!(code, ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE);
    assert!(!error.is_null());
    // SAFETY: the callback rejects null inputs before dereferencing them; error is live.
    unsafe { super::file_system::copy_glob_callback(std::ptr::null(), 0, std::ptr::null_mut(), &mut error) };
    let mut code = ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_NONE;
    check_api_call_no_err!(ffi::duckdb_v2_error_info_get_code, error, &mut code)?;
    assert_eq!(code, ffi::DUCKDB_V2_ERROR::DUCKDB_V2_ERROR_API);
    // SAFETY: this test transfers ownership of the live error handle.
    let result = unsafe { Error::from_code_and_handle(code, &mut error) };
    assert!(result.message.contains("NULL value in copy_glob_callback"));
    Ok(())
}

#[test]
fn test_file_system_expand() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    conn.execute("SET home_directory = '/duck/home'", Parameters::None)?;
    let fs = FileSystem::new(&conn)?;

    assert_eq!(fs.expand("~/data.csv")?, "/duck/home/data.csv");
    assert_eq!(fs.expand("/plain/data.csv")?, "/plain/data.csv");
    Ok(())
}

#[test]
fn test_file_system_path_types() -> crate::Result<()> {
    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let conn = instance.connect()?;
    conn.execute("SET home_directory = '/duck/home'", Parameters::None)?;
    let fs = FileSystem::new(&conn)?;

    let dir = tempfile::tempdir().unwrap();
    let (first, second) = (dir.path().join("first.txt"), dir.path().join("second.txt"));
    FileBuilder::new(&fs, &first)?.write().create().open()?;
    assert!(fs.exists(first.as_path())?);

    // Each path picks its own type.
    fs.move_item(&first, second.to_str().unwrap())?;
    let matched: Vec<PathBuf> = fs.glob(&dir.path().join("*.txt"))?;
    assert_eq!(matched, [second]);
    assert!(fs.remove(&matched[0])?);

    let expanded: PathBuf = fs.expand(Path::new("~/data.csv"))?;
    assert_eq!(expanded, Path::new("/duck/home/data.csv"));

    // A reference to a reference works too.
    let url = "s3://bucket/data.parquet";
    assert!(fs.is_remote(&url)?);
    let expanded: String = fs.expand(url)?;
    assert_eq!(expanded, url);
    Ok(())
}

// macOS file systems reject names that are not valid UTF-8.
#[cfg(target_os = "linux")]
#[test]
fn test_glob_non_utf8_name() -> crate::Result<()> {
    use std::os::unix::ffi::OsStrExt;

    let env = Environment::new()?;
    let instance = env.open(StorageLocation::InMemory)?;
    let fs = FileSystem::new(&instance)?;

    let dir = tempfile::tempdir().expect("failed to create test dir");
    let path = dir.path().join(std::ffi::OsStr::from_bytes(b"\xff.txt"));
    std::fs::write(&path, b"duck").expect("failed to write file");
    let pattern = dir.path().join("*.txt");

    let matched = fs.glob(&pattern)?;
    assert_eq!(matched, [path]);
    assert!(fs.exists(&matched[0])?);
    assert_eq!(FileBuilder::new(&fs, &matched[0])?.read().open()?.read(4)?, b"duck");

    let error = fs.glob(pattern.to_str().unwrap()).unwrap_err();
    assert_eq!(error.code, crate::error::DuckDBError::InputInvalid);
    assert!(error.message.contains("not valid UTF-8"), "{}", error.message);
    Ok(())
}
