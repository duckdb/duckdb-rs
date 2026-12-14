use duckdb_loadable_macros::AsDuckDB;

use super::{AggregateTarget, InputRef, Unary, UnaryAggregate, flat_view, single_state, with_reader};
use crate::{
    DuckDBType, Parameters, Result,
    aggregate::{AggregateFunctionBuilder, ReturnTypeHandle},
    bind_arguments::BindArguments,
    connection::{Connection, Context},
    environment::{Environment, StorageLocation},
    error::Error,
    signature::{FunctionParameter, SignatureBuilder},
    types::{Array, List, Map, UncheckedString},
};

/// Sums `BIGINT`s, failing on overflow; a group without non-NULL rows is NULL.
struct Sum;

#[derive(Default)]
struct SumState {
    sum: i64,
    rows: u64,
}

fn overflow() -> Error {
    Error::invalid_input("sum overflowed")
}

impl UnaryAggregate for Sum {
    type Input = i64;
    type Output = i64;
    type BindData = ();
    type State = SumState;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> SumState {
        SumState::default()
    }

    fn update(&self, _: Option<&()>, state: &mut SumState, value: InputRef<'_, Self>) -> Result<()> {
        state.sum = state.sum.checked_add(*value).ok_or_else(overflow)?;
        state.rows += 1;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &SumState, target: &mut SumState) -> Result<()> {
        target.sum = target.sum.checked_add(source.sum).ok_or_else(overflow)?;
        target.rows += source.rows;
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &SumState, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
        if state.rows > 0 {
            target.set(&state.sum)?;
        }
        Ok(())
    }
}

/// XORs `BIGINT`s, which cannot overflow on DuckDB's extreme test values.
struct Xor;

impl UnaryAggregate for Xor {
    type Input = i64;
    type Output = i64;
    type BindData = ();
    type State = Option<i64>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Option<i64> {
        None
    }

    fn update(&self, _: Option<&()>, state: &mut Option<i64>, value: &i64) -> Result<()> {
        *state = Some(state.unwrap_or(0) ^ value);
        Ok(())
    }

    fn combine(&self, bind_data: Option<&()>, source: &Option<i64>, target: &mut Option<i64>) -> Result<()> {
        match source {
            Some(source) => self.update(bind_data, target, source),
            None => Ok(()),
        }
    }

    fn finalize(&self, _: Option<&()>, state: &Option<i64>, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
        target.set_option(state.as_ref())
    }
}

/// Counts NULL rows.
struct NullCount;

impl UnaryAggregate for NullCount {
    type Input = i64;
    type Output = u64;
    type BindData = ();
    type State = u64;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> u64 {
        0
    }

    fn update(&self, _: Option<&()>, _: &mut u64, _: &i64) -> Result<()> {
        Ok(())
    }

    fn update_null(&self, _: Option<&()>, state: &mut u64) -> Result<()> {
        *state += 1;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &u64, target: &mut u64) -> Result<()> {
        *target += source;
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &u64, target: &mut AggregateTarget<'_, '_, u64>) -> Result<()> {
        target.set(state)
    }
}

/// The greatest string, kept in a state that needs a drop.
struct MaxString;

impl UnaryAggregate for MaxString {
    type Input = UncheckedString;
    type Output = String;
    type BindData = ();
    type State = Option<String>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Option<String> {
        None
    }

    fn update(&self, _: Option<&()>, state: &mut Option<String>, value: &str) -> Result<()> {
        if state.as_deref().is_none_or(|max| value > max) {
            *state = Some(value.to_owned());
        }
        Ok(())
    }

    fn combine(&self, bind_data: Option<&()>, source: &Option<String>, target: &mut Option<String>) -> Result<()> {
        match source {
            Some(source) => self.update(bind_data, target, source),
            None => Ok(()),
        }
    }

    fn finalize(
        &self,
        _: Option<&()>,
        state: &Option<String>,
        target: &mut AggregateTarget<'_, '_, String>,
    ) -> Result<()> {
        target.set_option(state.as_deref())
    }
}

fn connection() -> Result<(Environment, Connection)> {
    let env = Environment::new()?;
    let conn = env.open(StorageLocation::InMemory)?.connect()?;
    AggregateFunctionBuilder::unary("unary_sum", Sum).register(&conn)?;
    AggregateFunctionBuilder::unary("unary_null_count", NullCount).register(&conn)?;
    AggregateFunctionBuilder::unary("unary_max_string", MaxString).register(&conn)?;
    // The vector callbacks of the same aggregate, as a reference for the row callbacks.
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<i64>("input"))
        .return_type(i64::logical_type(&conn)?);
    AggregateFunctionBuilder::new("vector_sum", signature, Unary(Sum)).register(&conn)?;
    AggregateFunctionBuilder::unary("unary_xor", Xor).register(&conn)?;
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<i64>("input"))
        .return_type(i64::logical_type(&conn)?);
    AggregateFunctionBuilder::new("vector_xor", signature, Unary(Xor)).register(&conn)?;
    conn.execute(
        "CREATE TABLE input AS SELECT i, i % 7 AS few, i % 1000 AS many,
             CASE WHEN i % 200 < 70 OR i % 5 = 0 THEN NULL ELSE i END::BIGINT AS x,
             CASE WHEN i % 11 = 0 THEN NULL ELSE 'string_value_' || (i * 7919 % 10007) END AS s
         FROM range(10000) t(i)",
        Parameters::None,
    )?;
    Ok((env, conn))
}

fn query_i64s(conn: &Connection, sql: &str) -> Result<Vec<Option<i64>>> {
    let mut result = conn.query(sql, Parameters::None)?;
    let mut values = Vec::new();
    while let Some(chunk) = result.next_chunk()? {
        values.extend(
            chunk
                .get_vector_at::<i64>(0)?
                .reader()?
                .iter()
                .map(|value| value.copied()),
        );
    }
    Ok(values)
}

/// Run `sql`, whose rows hold an aggregate and its reference, and return the row count.
fn assert_matches(conn: &Connection, sql: &str) -> Result<usize> {
    let checked = format!("SELECT count(*) FILTER (actual IS DISTINCT FROM expected), count(*) FROM ({sql})");
    let mut result = conn.query(checked.as_str(), Parameters::None)?;
    let chunk = result.next_chunk()?.expect("one row");
    let mismatches = *chunk.get_vector_at::<i64>(0)?.reader()?.get(0)?.unwrap();
    let rows = *chunk.get_vector_at::<i64>(1)?.reader()?.get(0)?.unwrap();
    assert_eq!(mismatches, 0, "{sql}");
    assert!(rows > 0, "{sql}");
    Ok(rows as usize)
}

#[test]
fn single_state_detects_shared_states() {
    let mut states = [0u8; 40];
    let base = states.as_mut_ptr();
    // SAFETY: every offset is within `states`.
    let at = |index: usize| unsafe { base.add(index) };
    assert_eq!(single_state::<u8>(&[]), None);
    assert_eq!(single_state(&[at(3)]), Some(at(3)));
    assert_eq!(single_state(&[at(3); 40]), Some(at(3)));
    for differing in [1, 15, 16, 17, 39] {
        let mut pointers = [at(3); 40];
        pointers[differing] = at(differing);
        assert_eq!(single_state(&pointers), None, "{differing}");
    }
}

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
fn unary_aggregate_matches_builtin_aggregates() -> Result<()> {
    let (_env, conn) = connection()?;
    for function in ["unary_sum", "vector_sum"] {
        let sum = |filter: &str, group: &str| {
            format!(
                "SELECT {function}(x) AS actual, sum(x)::BIGINT AS expected FROM input {filter} {group}",
                group = if group.is_empty() {
                    String::new()
                } else {
                    format!("GROUP BY {group}")
                }
            )
        };
        assert_eq!(assert_matches(&conn, &sum("", ""))?, 1);
        assert_eq!(assert_matches(&conn, &sum("", "few"))?, 7);
        assert_eq!(assert_matches(&conn, &sum("", "many"))?, 1000);
        // Filters slice the input into dictionary vectors.
        assert_eq!(assert_matches(&conn, &sum("WHERE i % 3 = 0", "many"))?, 1000);
        assert_eq!(assert_matches(&conn, &sum("WHERE false", ""))?, 1);

        // Every storage kind, including sequences that must be flattened.
        let xor = function.replace("sum", "xor");
        for all_flat in [false, true] {
            assert_matches(
                &conn,
                &format!(
                    "SELECT {xor}(test_vector) AS actual, bit_xor(test_vector) AS expected
                     FROM test_vector_types(NULL::BIGINT, all_flat := {all_flat})"
                ),
            )?;
        }
        assert_eq!(
            query_i64s(&conn, &format!("SELECT {function}(5) FROM range(30000)"))?,
            [Some(150000)]
        );
        assert_eq!(
            query_i64s(&conn, &format!("SELECT {function}(NULL::BIGINT) FROM range(30000)"))?,
            [None]
        );
        assert_eq!(
            query_i64s(&conn, &format!("SELECT {function}(i) FROM range(30000) t(i)"))?,
            [Some(30000 * 29999 / 2)]
        );

        // Streaming windows update and finalize one row at a time; framed windows use segment trees.
        for frame in [
            "ROWS UNBOUNDED PRECEDING",
            "PARTITION BY few ORDER BY i ROWS BETWEEN 5 PRECEDING AND CURRENT ROW",
            "PARTITION BY many ORDER BY i ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING",
            "",
        ] {
            let rows = assert_matches(
                &conn,
                &format!(
                    "SELECT {function}(x) OVER ({frame}) AS actual, sum(x) OVER ({frame})::BIGINT AS expected
                     FROM input"
                ),
            )?;
            assert_eq!(rows, 10000, "{frame}");
        }
    }
    Ok(())
}

#[test]
fn unary_aggregate_reads_nulls_and_strings() -> Result<()> {
    let (_env, conn) = connection()?;
    for group in ["", "GROUP BY few", "GROUP BY many"] {
        assert_matches(
            &conn,
            &format!(
                "SELECT unary_null_count(x)::BIGINT AS actual, count(*) - count(x) AS expected FROM input {group}"
            ),
        )?;
        assert_matches(
            &conn,
            &format!("SELECT unary_max_string(s) AS actual, max(s) AS expected FROM input {group}"),
        )?;
    }
    assert_matches(
        &conn,
        "SELECT unary_max_string(s) OVER (ROWS UNBOUNDED PRECEDING) AS actual,
                max(s) OVER (ROWS UNBOUNDED PRECEDING) AS expected FROM input",
    )?;
    assert_eq!(
        query_i64s(&conn, "SELECT unary_null_count(NULL::BIGINT)::BIGINT FROM range(100)")?,
        [Some(100)]
    );
    Ok(())
}

#[test]
fn unary_aggregate_with_plain_state_streams_running_windows() -> Result<()> {
    let (_env, conn) = connection()?;
    let plan = |call: &str| -> Result<String> {
        let mut result = conn.query(
            format!("EXPLAIN SELECT {call} OVER (ROWS UNBOUNDED PRECEDING) FROM input"),
            Parameters::None,
        )?;
        let chunk = result.next_chunk()?.expect("a plan");
        Ok(chunk.get_vector_at::<String>(1)?.reader()?.get(0)?.unwrap().to_owned())
    };
    assert!(plan("unary_sum(x)")?.contains("Streaming Window"));
    assert!(!plan("unary_max_string(s)")?.contains("Streaming Window"));
    Ok(())
}

#[test]
fn unary_aggregate_reports_errors() -> Result<()> {
    let (_env, conn) = connection()?;
    let error = |sql: &str| {
        conn.query(sql, Parameters::None)
            .and_then(|mut result| result.drain())
            .unwrap_err()
    };

    let overflow = error("SELECT unary_sum(x) FROM (VALUES (9223372036854775807), (1)) t(x)");
    assert!(overflow.message.contains("sum overflowed"), "{overflow}");

    let two = SignatureBuilder::new()
        .param(FunctionParameter::new::<i64>("a"))
        .param(FunctionParameter::new::<i64>("b"))
        .return_type(i64::logical_type(&conn)?);
    AggregateFunctionBuilder::unary_with_signature("two_args", two, Sum).register(&conn)?;
    let arguments = error("SELECT two_args(1, 2)");
    assert!(arguments.message.contains("exactly one argument"), "{arguments}");

    let integer = SignatureBuilder::new()
        .param(FunctionParameter::new::<i32>("input"))
        .return_type(i64::logical_type(&conn)?);
    AggregateFunctionBuilder::unary_with_signature("integer_sum", integer, Sum).register(&conn)?;
    let mismatch = error("SELECT integer_sum(i::INTEGER) FROM range(10) t(i)");
    assert!(mismatch.message.contains("mismatch"), "{mismatch}");

    let varchar = SignatureBuilder::new()
        .param(FunctionParameter::new::<i64>("input"))
        .return_type(String::logical_type(&conn)?);
    AggregateFunctionBuilder::unary_with_signature("varchar_sum", varchar, Sum).register(&conn)?;
    let mismatch = error("SELECT varchar_sum(i) FROM range(10) t(i)");
    assert!(mismatch.message.contains("mismatch"), "{mismatch}");
    Ok(())
}

/// Counts the non-NULL elements of `LIST` rows.
struct ElementCount;

impl UnaryAggregate for ElementCount {
    type Input = List<i64>;
    type Output = i64;
    type BindData = ();
    type State = i64;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> i64 {
        0
    }

    fn update(&self, _: Option<&()>, state: &mut i64, value: InputRef<'_, Self>) -> Result<()> {
        *state += value.iter().flatten().count() as i64;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &i64, target: &mut i64) -> Result<()> {
        *target += source;
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &i64, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
        target.set(state)
    }
}

/// Counts the entries of `MAP` rows.
struct EntryCount;

impl UnaryAggregate for EntryCount {
    type Input = Map<String, i64>;
    type Output = i64;
    type BindData = ();
    type State = i64;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> i64 {
        0
    }

    fn update(&self, _: Option<&()>, state: &mut i64, value: InputRef<'_, Self>) -> Result<()> {
        *state += value.len() as i64;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &i64, target: &mut i64) -> Result<()> {
        *target += source;
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &i64, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
        target.set(state)
    }
}

#[derive(AsDuckDB)]
#[duckdb(reader)]
struct Point {
    x: Option<i64>,
    y: Option<i64>,
}

/// Sums `x * y` over `STRUCT` rows whose fields are both set.
struct DotSum;

impl UnaryAggregate for DotSum {
    type Input = Point;
    type Output = i64;
    type BindData = ();
    type State = Option<i64>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Option<i64> {
        None
    }

    fn update(&self, _: Option<&()>, state: &mut Option<i64>, value: InputRef<'_, Self>) -> Result<()> {
        if let (Some(x), Some(y)) = (value.x, value.y) {
            *state = Some(state.unwrap_or(0) + x * y);
        }
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &Option<i64>, target: &mut Option<i64>) -> Result<()> {
        if let Some(source) = source {
            *target = Some(target.unwrap_or(0) + source);
        }
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &Option<i64>, target: &mut AggregateTarget<'_, '_, i64>) -> Result<()> {
        target.set_option(state.as_ref())
    }
}

#[test]
fn unary_aggregate_reads_nested_inputs() -> Result<()> {
    let (_env, conn) = connection()?;
    AggregateFunctionBuilder::unary("element_count", ElementCount).register(&conn)?;
    AggregateFunctionBuilder::unary("entry_count", EntryCount).register(&conn)?;
    AggregateFunctionBuilder::unary("dot_sum", DotSum).register(&conn)?;
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<List<i64>>("input"))
        .return_type(i64::logical_type(&conn)?);
    AggregateFunctionBuilder::new("vector_element_count", signature, Unary(ElementCount)).register(&conn)?;
    conn.execute(
        "CREATE TABLE nested AS SELECT i % 7 AS few, i % 1000 AS many,
             CASE WHEN i % 13 = 0 THEN NULL WHEN i % 11 = 0 THEN []::BIGINT[]
                  ELSE [i, CASE WHEN i % 3 = 0 THEN NULL ELSE i * 2 END] END AS l,
             CASE WHEN i % 17 = 0 THEN NULL ELSE MAP {'a': i, 'k' || (i % 3): NULL::BIGINT} END AS m,
             CASE WHEN i % 19 = 0 THEN NULL
                  ELSE {'x': CASE WHEN i % 5 = 0 THEN NULL ELSE i END, 'y': i % 10} END AS p
         FROM range(10000) t(i)",
        Parameters::None,
    )?;
    for group in ["", "GROUP BY few", "GROUP BY many"] {
        for (actual, expected) in [
            ("element_count(l)", "coalesce(sum(list_count(l)), 0)"),
            ("vector_element_count(l)", "coalesce(sum(list_count(l)), 0)"),
            ("entry_count(m)", "coalesce(sum(cardinality(m)), 0)"),
            ("dot_sum(p)", "sum(p.x * p.y)"),
        ] {
            assert_matches(
                &conn,
                &format!("SELECT {actual} AS actual, {expected}::BIGINT AS expected FROM nested {group}"),
            )?;
        }
    }
    // Streaming windows read one-row slices of every chunk.
    assert_matches(
        &conn,
        "SELECT element_count(l) OVER (ROWS UNBOUNDED PRECEDING) AS actual,
                coalesce(sum(list_count(l)) OVER (ROWS UNBOUNDED PRECEDING), 0)::BIGINT AS expected FROM nested",
    )?;
    // Every storage kind of the list and its elements.
    for function in ["element_count", "vector_element_count"] {
        for all_flat in [false, true] {
            assert_matches(
                &conn,
                &format!(
                    "SELECT {function}(test_vector) AS actual, coalesce(sum(list_count(test_vector)), 0)::BIGINT AS expected
                     FROM test_vector_types(NULL::BIGINT[], all_flat := {all_flat})"
                ),
            )?;
        }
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

/// Collects the non-NULL values into a `LIST`, or NULL without any.
struct Collect;

impl UnaryAggregate for Collect {
    type Input = i64;
    type Output = List<i64>;
    type BindData = ();
    type State = Vec<i64>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Vec<i64> {
        Vec::new()
    }

    fn update(&self, _: Option<&()>, state: &mut Vec<i64>, value: &i64) -> Result<()> {
        state.push(*value);
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &Vec<i64>, target: &mut Vec<i64>) -> Result<()> {
        target.extend(source);
        Ok(())
    }

    fn finalize(
        &self,
        _: Option<&()>,
        state: &Vec<i64>,
        target: &mut AggregateTarget<'_, '_, List<i64>>,
    ) -> Result<()> {
        if !state.is_empty() {
            target.set_elements(state.iter().map(Some))?;
        }
        Ok(())
    }
}

/// Collects the non-NULL strings into a `LIST`, or NULL without any.
struct CollectStrings;

impl UnaryAggregate for CollectStrings {
    type Input = UncheckedString;
    type Output = List<String>;
    type BindData = ();
    type State = Vec<String>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Vec<String> {
        Vec::new()
    }

    fn update(&self, _: Option<&()>, state: &mut Vec<String>, value: &str) -> Result<()> {
        state.push(value.to_owned());
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &Vec<String>, target: &mut Vec<String>) -> Result<()> {
        target.extend(source.iter().cloned());
        Ok(())
    }

    fn finalize(
        &self,
        _: Option<&()>,
        state: &Vec<String>,
        target: &mut AggregateTarget<'_, '_, List<String>>,
    ) -> Result<()> {
        if !state.is_empty() {
            target.set_elements(state.iter().map(|value| Some(value.as_str())))?;
        }
        Ok(())
    }
}

/// Counts each value in a `MAP`, like `histogram`.
struct Histogram;

impl UnaryAggregate for Histogram {
    type Input = i64;
    type Output = Map<i64, i64>;
    type BindData = ();
    type State = std::collections::BTreeMap<i64, i64>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Self::State {
        Self::State::new()
    }

    fn update(&self, _: Option<&()>, state: &mut Self::State, value: &i64) -> Result<()> {
        *state.entry(*value).or_default() += 1;
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &Self::State, target: &mut Self::State) -> Result<()> {
        for (value, count) in source {
            *target.entry(*value).or_default() += count;
        }
        Ok(())
    }

    fn finalize(
        &self,
        _: Option<&()>,
        state: &Self::State,
        target: &mut AggregateTarget<'_, '_, Map<i64, i64>>,
    ) -> Result<()> {
        if !state.is_empty() {
            target.set_entries(state.iter().map(|(value, count)| (value, Some(count))))?;
        }
        Ok(())
    }
}

#[derive(AsDuckDB)]
#[duckdb(writer)]
struct Summary {
    lo: Option<i64>,
    hi: Option<i64>,
    values: List<i64>,
}

/// Summarizes the non-NULL values in a `STRUCT` with a `LIST` field, or NULL without any.
struct Summarize;

impl UnaryAggregate for Summarize {
    type Input = i64;
    type Output = Summary;
    type BindData = ();
    type State = Vec<i64>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Vec<i64> {
        Vec::new()
    }

    fn update(&self, _: Option<&()>, state: &mut Vec<i64>, value: &i64) -> Result<()> {
        state.push(*value);
        Ok(())
    }

    fn combine(&self, _: Option<&()>, source: &Vec<i64>, target: &mut Vec<i64>) -> Result<()> {
        target.extend(source);
        Ok(())
    }

    fn finalize(&self, _: Option<&()>, state: &Vec<i64>, target: &mut AggregateTarget<'_, '_, Summary>) -> Result<()> {
        if !state.is_empty() {
            target.set(&Summary {
                lo: state.iter().min().copied(),
                hi: state.iter().max().copied(),
                values: List(state.iter().copied().map(Some).collect()),
            })?;
        }
        Ok(())
    }
}

/// The smallest and largest non-NULL values as an `ARRAY`, or NULL without any.
struct Bounds;

impl UnaryAggregate for Bounds {
    type Input = i64;
    type Output = Array<i64, 2>;
    type BindData = ();
    type State = Option<(i64, i64)>;

    fn bind(&self, _: &Context, _: BindArguments<'_>, _: ReturnTypeHandle<'_>) -> Result<()> {
        Ok(())
    }

    fn init(&self, _: Option<&()>) -> Self::State {
        None
    }

    fn update(&self, _: Option<&()>, state: &mut Self::State, value: &i64) -> Result<()> {
        let (lo, hi) = state.get_or_insert((*value, *value));
        (*lo, *hi) = ((*lo).min(*value), (*hi).max(*value));
        Ok(())
    }

    fn combine(&self, bind_data: Option<&()>, source: &Self::State, target: &mut Self::State) -> Result<()> {
        if let Some((lo, hi)) = source {
            self.update(bind_data, target, lo)?;
            self.update(bind_data, target, hi)?;
        }
        Ok(())
    }

    fn finalize(
        &self,
        _: Option<&()>,
        state: &Self::State,
        target: &mut AggregateTarget<'_, '_, Array<i64, 2>>,
    ) -> Result<()> {
        if let Some((lo, hi)) = state {
            target.set(&Array([Some(*lo), Some(*hi)]))?;
        }
        Ok(())
    }
}

#[test]
fn unary_aggregate_writes_nested_outputs() -> Result<()> {
    let (_env, conn) = connection()?;
    AggregateFunctionBuilder::unary("collect", Collect).register(&conn)?;
    AggregateFunctionBuilder::unary("collect_strings", CollectStrings).register(&conn)?;
    AggregateFunctionBuilder::unary("unary_histogram", Histogram).register(&conn)?;
    AggregateFunctionBuilder::unary("summary", Summarize).register(&conn)?;
    AggregateFunctionBuilder::unary("bounds", Bounds).register(&conn)?;
    let signature = SignatureBuilder::new()
        .param(FunctionParameter::new::<i64>("input"))
        .return_type(List::<i64>::logical_type(&conn)?);
    AggregateFunctionBuilder::new("vector_collect", signature, Unary(Collect)).register(&conn)?;

    let cases = [
        ("list_sort(collect(x))", "list_sort(list(x) FILTER (x IS NOT NULL))"),
        (
            "list_sort(vector_collect(x))",
            "list_sort(list(x) FILTER (x IS NOT NULL))",
        ),
        (
            "list_sort(collect_strings(s))",
            "list_sort(list(s) FILTER (s IS NOT NULL))",
        ),
        ("unary_histogram(x)", "histogram(x)::MAP(BIGINT, BIGINT)"),
        (
            "CASE WHEN summary(x) IS NOT NULL
                  THEN {'lo': summary(x).lo, 'hi': summary(x).hi, 'values': list_sort(summary(x).values)} END",
            "CASE WHEN count(x) > 0 THEN {'lo': min(x), 'hi': max(x), 'values': list_sort(list(x) FILTER (x IS NOT NULL))} END",
        ),
        (
            "bounds(x)",
            "CASE WHEN count(x) > 0 THEN [min(x), max(x)]::BIGINT[2] END",
        ),
    ];
    for group in ["", "GROUP BY few", "GROUP BY many"] {
        for (actual, expected) in cases {
            assert_matches(
                &conn,
                &format!("SELECT {actual} AS actual, {expected} AS expected FROM input {group}"),
            )?;
        }
    }
    // Streaming windows finalize into one result vector a row at a time, so every row's `LIST` and `MAP`
    // elements must follow the earlier rows'. Sliding windows finalize whole frames at once.
    for frame in [
        "ROWS UNBOUNDED PRECEDING",
        "PARTITION BY few ORDER BY i ROWS BETWEEN 3 PRECEDING AND CURRENT ROW",
    ] {
        for (actual, expected) in [
            (
                "list_sort(collect(x) OVER w)",
                "list_sort(list(x) FILTER (x IS NOT NULL) OVER w)",
            ),
            (
                "list_sort(collect_strings(s) OVER w)",
                "list_sort(list(s) FILTER (s IS NOT NULL) OVER w)",
            ),
            (
                "unary_histogram(x) OVER w",
                "(histogram(x) OVER w)::MAP(BIGINT, BIGINT)",
            ),
            (
                "list_sort((summary(x) OVER w).values)",
                "list_sort(list(x) FILTER (x IS NOT NULL) OVER w)",
            ),
        ] {
            let rows = assert_matches(
                &conn,
                &format!(
                    "SELECT {actual} AS actual, {expected} AS expected
                     FROM (FROM input WHERE i < 600) WINDOW w AS ({frame})"
                ),
            )?;
            assert_eq!(rows, 600, "{actual} over {frame}");
        }
    }
    Ok(())
}
