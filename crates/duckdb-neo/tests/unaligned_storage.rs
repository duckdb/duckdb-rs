//! DuckDB aligns 16-byte values to 8 bytes only: uncompressed column segments are scanned in place,
//! after a block header, so these reads and writes must not assume 16-byte alignment.

use duckdb_neo::{
    Parameters, Result,
    connection::{Connection, Context},
    data_chunk::VectorCollection,
    environment::{Environment, StorageLocation},
    scalar::{ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder, ScalarTarget, UnaryScalarCallbacks},
    signature::{FunctionParameter, SignatureBuilder},
    types::{Decimal, UuidValueRaw},
    vector::{Unknown, Vector},
};

fn execute(conn: &Connection, sql: &str) -> Result<Vec<i64>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut rows = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        if chunk.col_count() > 0 {
            rows.extend(
                chunk
                    .get_vector_at::<i64>(0)?
                    .reader()?
                    .iter()
                    .map(|value| *value.unwrap()),
            );
        }
    }
    Ok(rows)
}

/// Copies values through the typed reader and writer.
macro_rules! copy_values {
    ($name:ident, $type:ty) => {
        struct $name;

        impl UnaryScalarCallbacks for $name {
            type Input = $type;
            type Output = $type;
            type BindData = ();
            type InitData = ();

            fn invoke(
                &self,
                _: &Context,
                _: &(),
                _: &mut (),
                value: Option<&$type>,
                target: &mut ScalarTarget<'_, '_, $type>,
            ) -> Result<()> {
                target.set_option(value)
            }
        }
    };
}

copy_values!(CopyUuid, UuidValueRaw);
copy_values!(CopyDecimal, Decimal<38, 2>);

/// Copies wide decimals through their physical slots, which DuckDB aligns to 8 bytes only.
struct CopySlots;

impl ScalarCallbacks for CopySlots {
    type BindData = ();
    type InitData = ();

    fn exec(
        &self,
        _: &Context,
        _: ScalarExecInput<'_, Self>,
        _: Option<&mut ()>,
        input: &mut VectorCollection,
        output: Vector<'_, Unknown>,
    ) -> Result<()> {
        let input = input.get_vector_at::<Decimal<38, 2>>(0)?;
        let reader = input.reader()?;
        // SAFETY: the scanned column has no NULLs, so every slot is initialized.
        let slots: &[Decimal<38, 2>] = unsafe { reader.as_slice() }.expect("DECIMAL exposes its slots");
        let selection = reader.selection();
        let mut output = output.cast::<Decimal<38, 2>>()?;
        output.set_size(reader.len())?;
        let mut writer = output.writer()?;
        for row in 0..reader.len() {
            writer.set(row, &slots[selection.index(row)])?;
        }
        Ok(())
    }
}

fn register_slot_copy(conn: &Connection) -> Result<()> {
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<Decimal<38, 2>>("input"))
        .return_type(<Decimal<38, 2> as duckdb_neo::DuckDBType>::logical_type(conn)?);
    ScalarFunctionBuilder::new("copy_decimal_slots", signature, CopySlots).register(conn)
}

#[test]
fn scans_of_uncompressed_wide_values_round_trip() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("neo-unaligned-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db.duckdb").to_str().unwrap().to_owned();
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::OnDisk(path))?.connect()?;
    execute(&conn, "PRAGMA force_compression='uncompressed'")?;
    execute(
        &conn,
        "CREATE TABLE t AS SELECT uuid() AS u, (i * 1000000007)::DECIMAL(38, 2) AS d FROM range(100000) t(i)",
    )?;
    execute(&conn, "CHECKPOINT")?;
    ScalarFunctionBuilder::unary("copy_uuid", CopyUuid).register(&conn)?;
    ScalarFunctionBuilder::unary("copy_decimal", CopyDecimal).register(&conn)?;
    register_slot_copy(&conn)?;
    let counts = execute(
        &conn,
        "SELECT count(*) FILTER (copy_uuid(u) = u AND copy_decimal(d) = d AND copy_decimal_slots(d) = d)::BIGINT
         FROM t",
    )?;
    assert_eq!(counts, [100_000]);
    std::fs::remove_dir_all(&dir).ok();
    Ok(())
}
