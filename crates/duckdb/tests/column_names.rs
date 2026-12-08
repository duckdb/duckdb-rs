use duckdb::{Connection, Result};

#[test]
fn test_column_names_before_query_and_by_name() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let mut stmt = db.prepare("SELECT 11 AS z, 22 AS a")?;

    let names = stmt.column_names();
    assert_eq!(names, vec!["z", "a"]);

    let mut rows = stmt.query([])?;
    assert_eq!(rows.as_ref().unwrap().column_names(), names);
    let row = rows.next()?.unwrap();
    assert_eq!(row.get::<_, i32>(names[0].as_str())?, 11);
    assert_eq!(row.get::<_, i32>(names[1].as_str())?, 22);
    Ok(())
}

#[test]
fn test_column_names_for_zero_row_query() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let mut stmt = db.prepare("SELECT 11 AS z, 22 AS a WHERE false")?;

    let names = stmt.column_names();
    assert_eq!(names, vec!["z", "a"]);
    let mut rows = stmt.query([])?;
    assert_eq!(rows.as_ref().unwrap().column_names(), names);
    assert!(rows.next()?.is_none());
    Ok(())
}

#[test]
fn test_column_names_use_executed_schema_after_table_change() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.execute_batch("CREATE TABLE people (name VARCHAR); INSERT INTO people VALUES ('Ada')")?;
    let mut stmt = db.prepare("SELECT * FROM people")?;

    assert_eq!(stmt.column_names(), vec!["name"]);
    db.execute_batch("ALTER TABLE people ADD COLUMN age INTEGER")?;
    let mut rows = stmt.query([])?;

    assert_eq!(rows.as_ref().unwrap().column_names(), vec!["name", "age"]);
    let row = rows.next()?.unwrap();
    assert_eq!(row.get::<_, String>("name")?, "Ada");
    assert_eq!(row.get::<_, Option<i32>>("age")?, None);
    Ok(())
}
