//! Compares the vector and row-wise function APIs against DuckDB's builtin functions.
//!
//! Each benchmark times one query over 1,000,000 `DOUBLE` rows, with 0% or 10% NULLs. Aggregates run
//! `sum` (DuckDB's C++ aggregate), `vector_sum` (an [`AggregateCallbacks`] sum) and `unary_sum` (a
//! [`UnaryAggregate`] sum), all with the same state layout, in four query shapes. Scalars double every
//! value with `x * 2` (DuckDB's C++ function), `vector_double` (a [`ScalarCallbacks`] function) and
//! `unary_double` (a [`UnaryScalarCallbacks`]).

use divan::{Bencher, counter::ItemsCount};
use duckdb_neo::{
    DuckDBType, Parameters, Result,
    aggregate::{
        AggregateBindInput, AggregateCallbacks, AggregateCombineInput, AggregateFinalizeInput,
        AggregateFunctionBuilder, AggregateInitInput, AggregateTarget, AggregateUpdateInput, States, UnaryAggregate,
    },
    connection::{Connection, Context},
    data_chunk::VectorCollection,
    enums::AggregateFunctionProperty,
    environment::{Environment, StorageLocation},
    instance::{AttachBuilder, Instance, InstanceBuilder},
    scalar::{
        BinaryScalarCallbacks, ScalarCallbacks, ScalarExecInput, ScalarFunctionBuilder, ScalarTarget,
        UnaryScalarCallbacks,
    },
    signature::{FunctionParameter, SignatureBuilder},
    vector::{StorageKind, Unknown, Vector},
};

fn main() {
    divan::main();
}

#[derive(Default)]
struct SumState {
    isset: bool,
    value: f64,
}

struct VectorSum;

impl AggregateCallbacks for VectorSum {
    type BindData = ();
    type StateItem = SumState;

    fn bind(&self, _: &Context, _: AggregateBindInput<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: &AggregateInitInput<'_, Self>) -> SumState {
        SumState::default()
    }

    fn update(
        &self,
        _: AggregateUpdateInput<'_, Self>,
        data: &mut VectorCollection,
        mut states: States<'_, SumState>,
    ) -> Result<()> {
        let mut input = data.get_vector_at_mut::<f64>(0)?;
        if input.storage_kind() == StorageKind::Other {
            input.flatten()?;
        }
        for (row, value) in input.reader()?.iter().enumerate() {
            if let Some(value) = value {
                let state = &mut states[row];
                state.isset = true;
                state.value += value;
            }
        }
        Ok(())
    }

    fn combine(
        &self,
        _: AggregateCombineInput<'_, Self>,
        source: &States<'_, SumState>,
        mut target: States<'_, SumState>,
    ) -> Result<()> {
        for index in 0..target.len() {
            let (source, target) = (&source[index], &mut target[index]);
            target.isset |= source.isset;
            target.value += source.value;
        }
        Ok(())
    }

    fn finalize(
        &self,
        input: AggregateFinalizeInput<'_, Self>,
        states: &[&SumState],
        result: Vector<'_, Unknown>,
    ) -> Result<()> {
        let offset = input.result_offset();
        let mut result = result.cast::<f64>()?;
        let mut writer = result.writer()?;
        for (index, state) in states.iter().enumerate() {
            writer.set_option(offset + index, state.isset.then_some(&state.value))?;
        }
        Ok(())
    }
}

struct UnarySum;

impl UnaryAggregate for UnarySum {
    type Input = f64;
    type Output = f64;
    type BindData = ();
    type State = SumState;

    fn bind(&self, _: &Context, _: AggregateBindInput<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> SumState {
        SumState::default()
    }

    #[inline(always)]
    fn update(&self, _: Option<&()>, state: &mut SumState, value: &f64) -> Result<()> {
        state.isset = true;
        state.value += value;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &SumState, target: &mut SumState) -> Result<()> {
        target.isset |= source.isset;
        target.value += source.value;
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &SumState, target: &mut AggregateTarget<'_, '_, f64>) -> Result<()> {
        if state.isset {
            target.set(&state.value)?;
        }
        Ok(())
    }
}

struct VectorDouble;

impl ScalarCallbacks for VectorDouble {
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
        let rows = input.row_count()?;
        let mut input = input.get_vector_at_mut::<f64>(0)?;
        if input.storage_kind() == StorageKind::Other {
            input.flatten()?;
        }
        let mut output = output.cast::<f64>()?;
        // SAFETY: every row is written below.
        unsafe { output.set_size_uninit(rows)? };
        let mut writer = output.writer()?;
        for (row, value) in input.reader()?.iter().enumerate() {
            writer.set_option(row, value.map(|value| value * 2.0).as_ref())?;
        }
        Ok(())
    }
}

struct UnaryDouble;

impl UnaryScalarCallbacks for UnaryDouble {
    type Input = f64;
    type Output = f64;
    type BindData = ();
    type InitData = ();

    #[inline(always)]
    fn invoke(
        &self,
        _: &Context,
        _: &(),
        _: &mut (),
        value: Option<&f64>,
        target: &mut ScalarTarget<'_, '_, f64>,
    ) -> Result<()> {
        if let Some(value) = value {
            target.set(&(value * 2.0))?;
        }
        Ok(())
    }
}

struct VectorAdd;

impl ScalarCallbacks for VectorAdd {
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
        let rows = input.row_count()?;
        let [x, y] = input.get_vector_array_mut([0, 1])?;
        let (mut x, mut y) = (x.cast::<f64>()?, y.cast::<f64>()?);
        x.flatten()?;
        y.flatten()?;
        let mut output = output.cast::<f64>()?;
        // SAFETY: every row is written below.
        unsafe { output.set_size_uninit(rows)? };
        let mut writer = output.writer()?;
        for (row, (x, y)) in x.reader()?.iter().zip(y.reader()?.iter()).enumerate() {
            match (x, y) {
                (Some(x), Some(y)) => writer.set(row, &(x + y))?,
                _ => writer.set_null(row)?,
            }
        }
        Ok(())
    }
}

struct BinaryAdd;

impl BinaryScalarCallbacks for BinaryAdd {
    type Args = (f64, f64);
    type Output = f64;
    type BindData = ();
    type InitData = ();

    #[inline(always)]
    fn invoke(
        &self,
        _: &Context,
        _: &(),
        _: &mut (),
        x: Option<&f64>,
        y: Option<&f64>,
        target: &mut ScalarTarget<'_, '_, f64>,
    ) -> Result<()> {
        if let (Some(x), Some(y)) = (x, y) {
            target.set(&(x + y))?;
        }
        Ok(())
    }
}

struct Fixture {
    conn: Connection,
    _instance: Instance,
    _environment: Environment,
}

const ROWS: usize = 1_000_000;

fn fixture(null_percent: u32) -> Fixture {
    let environment = Environment::new().unwrap();
    let instance = InstanceBuilder::new()
        .option("threads", "1")
        .build(&environment)
        .unwrap();
    instance
        .attach(AttachBuilder::new(StorageLocation::InMemory).make_default())
        .unwrap();
    let conn = instance.connect().unwrap();
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<f64>("x"))
        .return_type(f64::logical_type(&conn).unwrap());
    let order = AggregateFunctionProperty::AggregateOrderDependent(false);
    AggregateFunctionBuilder::new("vector_sum", signature, VectorSum)
        .set_property(order)
        .register(&conn)
        .unwrap();
    AggregateFunctionBuilder::unary("unary_sum", UnarySum)
        .set_property(order)
        .register(&conn)
        .unwrap();
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<f64>("x"))
        .return_type(f64::logical_type(&conn).unwrap());
    ScalarFunctionBuilder::new("vector_double", signature, VectorDouble)
        .register(&conn)
        .unwrap();
    ScalarFunctionBuilder::unary("unary_double", UnaryDouble)
        .register(&conn)
        .unwrap();
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<f64>("x"))
        .param(FunctionParameter::new::<f64>("y"))
        .return_type(f64::logical_type(&conn).unwrap());
    ScalarFunctionBuilder::new("vector_add", signature, VectorAdd)
        .register(&conn)
        .unwrap();
    ScalarFunctionBuilder::binary("binary_add", BinaryAdd)
        .register(&conn)
        .unwrap();
    conn.execute(
        format!(
            "CREATE TABLE t AS SELECT i, (i % 1024)::INTEGER AS g,
                 CASE WHEN hash(i) % 100 < {null_percent} THEN NULL ELSE (i % 1000) * 0.5 END::DOUBLE AS x,
                 CASE WHEN hash(i + 1) % 100 < {null_percent} THEN NULL ELSE (i % 777) * 0.25 END::DOUBLE AS y
             FROM range({ROWS}) t(i)"
        )
        .as_str(),
        Parameters::None,
    )
    .unwrap();
    Fixture {
        conn,
        _instance: instance,
        _environment: environment,
    }
}

const FUNCTIONS: [&str; 3] = ["sum", "vector_sum", "unary_sum"];

const SHAPES: [(&str, &str); 4] = [
    ("ungrouped", "SELECT {f}(x) FROM t"),
    ("grouped", "SELECT {f}(x) FROM t GROUP BY g"),
    (
        "streaming_window",
        "SELECT {f}(x) OVER (ROWS UNBOUNDED PRECEDING) FROM t",
    ),
    (
        "sliding_window",
        "SELECT {f}(x) OVER (PARTITION BY g ORDER BY i ROWS BETWEEN 63 PRECEDING AND CURRENT ROW) FROM t",
    ),
];

fn checksum(conn: &Connection, sql: &str) -> (u64, u64) {
    let checked = format!("SELECT (sum(hash(r)) % 1000000007)::UBIGINT, count(r)::UBIGINT FROM ({sql}) s(r)");
    let chunk = conn
        .query(checked, Parameters::None)
        .unwrap()
        .next_chunk()
        .unwrap()
        .unwrap();
    let column = |index| {
        *chunk
            .get_vector_at::<u64>(index)
            .unwrap()
            .reader()
            .unwrap()
            .get(0)
            .unwrap()
            .unwrap()
    };
    (column(0), column(1))
}

fn bench(bencher: Bencher<'_, '_>, null_percent: u32, shape: &str, function: &str) {
    let fixture = fixture(null_percent);
    let query = SHAPES.iter().find(|(name, _)| *name == shape).unwrap().1;
    // Integer-valued halves sum exactly, so every function must agree with the builtin.
    let expected = checksum(&fixture.conn, &query.replace("{f}", "sum"));
    let sql = query.replace("{f}", function);
    assert_eq!(checksum(&fixture.conn, &sql), expected, "{sql}");
    let statement = fixture.conn.prepare(sql.as_str(), false).unwrap();
    bencher
        .counter(ItemsCount::new(ROWS))
        .bench_local(|| statement.execute(Parameters::None).unwrap().drain().unwrap());
}

macro_rules! shape {
    ($name:ident) => {
        mod $name {
            use super::*;

            #[divan::bench(args = FUNCTIONS, consts = [0, 10])]
            fn sum<const NULLS: u32>(bencher: Bencher<'_, '_>, function: &str) {
                bench(bencher, NULLS, stringify!($name), function);
            }
        }
    };
}

shape!(ungrouped);
shape!(grouped);
shape!(streaming_window);
shape!(sliding_window);

const DOUBLES: [&str; 3] = ["x * 2", "vector_double(x)", "unary_double(x)"];
const ADDS: [&str; 3] = ["x + y", "vector_add(x, y)", "binary_add(x, y)"];

fn bench_scalar(bencher: Bencher<'_, '_>, null_percent: u32, call: &str, builtin: &str) {
    let fixture = fixture(null_percent);
    let sql = format!("SELECT {call} FROM t");
    let expected = checksum(&fixture.conn, &format!("SELECT {builtin} FROM t"));
    assert_eq!(checksum(&fixture.conn, &sql), expected, "{sql}");
    let statement = fixture.conn.prepare(sql.as_str(), false).unwrap();
    bencher
        .counter(ItemsCount::new(ROWS))
        .bench_local(|| statement.execute(Parameters::None).unwrap().drain().unwrap());
}

mod scalar {
    use super::*;

    #[divan::bench(args = DOUBLES, consts = [0, 10])]
    fn double<const NULLS: u32>(bencher: Bencher<'_, '_>, call: &str) {
        bench_scalar(bencher, NULLS, call, DOUBLES[0]);
    }

    #[divan::bench(args = ADDS, consts = [0, 10])]
    fn add<const NULLS: u32>(bencher: Bencher<'_, '_>, call: &str) {
        bench_scalar(bencher, NULLS, call, ADDS[0]);
    }
}
