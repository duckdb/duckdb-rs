use super::{flat_view, with_reader};
use crate::{
    DuckDBType, Result,
    environment::{Environment, StorageLocation},
    types::List,
};

#[test]
fn flat_view_flattens_other_storage() -> Result<()> {
    use crate::{ToValue, data_chunk::DataChunk, vector::StorageKind};

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let mut chunk = DataChunk::create(&conn, &[i64::logical_type(&conn)?, i64::logical_type(&conn)?], true)?;
    let [constant, sequence] = chunk.get_vector_array_mut([0, 1])?;
    let constant = constant.cast::<i64>()?.make_constant(7_i64.value(&conn)?, 3)?;
    let sequence = sequence.cast::<i64>()?.make_sequence(10, 2, 3)?;
    for (vector, expected) in [(constant, [7, 7, 7]), (sequence, [10, 12, 14])] {
        assert_ne!(vector.storage_kind(), StorageKind::Flat);
        let view = flat_view(vector.handle)?;
        assert!(view.sel.is_null());
        // SAFETY: the flattened view holds three BIGINT rows.
        assert_eq!(
            unsafe { std::slice::from_raw_parts(view.data.cast::<i64>(), 3) },
            expected
        );
    }
    Ok(())
}

#[test]
fn with_reader_flattens_unreadable_children() -> Result<()> {
    use crate::data_chunk::DataChunk;

    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    let mut chunk = DataChunk::create(&conn, &[List::<i64>::logical_type(&conn)?], true)?;
    let mut list = chunk.get_vector_at_mut::<List<i64>>(0)?;
    list.set_size(1)?;
    list.set_child_size(2)?;
    list.list_writer()?.set_elements(0, [Some(&0), Some(&0)])?;
    {
        let mut children = list.children_mut().unwrap();
        let child = children.get_vector_at_mut::<i64>(0)?;
        // DuckDB can hand out OTHER children, e.g. FSST fields; the safe API cannot make one.
        crate::check_api_call!(crate::ffi::duckdb_v2_vector_make_sequence, child.handle, 10, 1, 2)?;
    }
    assert!(list.list_reader().is_err());

    let mut values = Vec::new();
    with_reader(list, 1, |lists| {
        let row = crate::vector::RowReader::get(lists, 0)?.expect("non-NULL list");
        values.extend(row.iter().map(|value| value.copied()));
        Ok(())
    })?;
    assert_eq!(values, [Some(10), Some(11)]);
    Ok(())
}
