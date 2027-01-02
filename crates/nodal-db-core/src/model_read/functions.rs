//! The reading functions of [`Reader`]: [`Reader::structure`],
//! [`Reader::entities`], [`Reader::activity`], [`Reader::value_keys`].
//! ([`Reader::values`] is in `values.rs`.)
//!
//! Their tables are a contract of the package, written down in
//! `model_read_contract.tsv` (columns in order, types, which may be null);
//! `tests/model_read.rs` holds them against it.
//!
//! The SQL here reads the base tables and, for the activation rule, temporary
//! copies of this build's macros, never the file's own views: the answer is
//! the same for every read-surface revision. Content that no nodal-db write
//! leaves (a value of a missing entity, …) is an error
//! ([`DbError::Inconsistent`]), never a row more or less. Most queries carry
//! one column more than their table, which says whether the row is sound; only
//! when one is not does a second query ask for the facts ([`problem_of`]).

use std::collections::BTreeMap;
use std::sync::Arc;

use duckdb::arrow::array::{Array, ArrayRef, BooleanArray, Int32Array, Int64Array};
use duckdb::types::FromSql;

use super::values::{broken_values, KeysOf, SIZE};
use super::{prepare, run, Reader, Table};
use crate::error::{
    BrokenReason, DbError, InconsistentWhat, MissingKind, Problem, ProblemKind, UnknownKind,
    ValueForm,
};
use crate::reader::Call;
use crate::text::nfc;

/// The tables of [`Reader::structure`]: everything of a model but its
/// entities and values. `id` is of the file; the `…_id` columns refer to it.
#[derive(Clone, Debug)]
pub struct Structure {
    /// The classes with their dimensions.
    pub classes: Table,
    /// The class sets (a dimension that takes entities of several classes).
    pub class_sets: Table,
    /// The parameters of every class, each with its default value.
    pub parameters: Table,
    /// The value types a parameter declares.
    pub types: Table,
    /// The lists of allowed values.
    pub value_lists: Table,
    /// What the value lists hold.
    pub list_members: Table,
    /// The alternatives.
    pub alternatives: Table,
    /// The scenarios with their alternatives; the last one wins.
    pub scenarios: Table,
    /// The name and value pairs of the metadata.
    pub metadata: Table,
}

impl Structure {
    /// The tables with their names, in the order of the contract file.
    pub fn tables(&self) -> [(&'static str, &Table); 9] {
        [
            ("classes", &self.classes),
            ("class_sets", &self.class_sets),
            ("parameters", &self.parameters),
            ("types", &self.types),
            ("value_lists", &self.value_lists),
            ("list_members", &self.list_members),
            ("alternatives", &self.alternatives),
            ("scenarios", &self.scenarios),
            ("metadata", &self.metadata),
        ]
    }
}

const CLASSES: &str = "
SELECT c.id, c.name, c.description, c.active_by_default, c.role, c.display_order,
       coalesce(d.names, CAST([] AS VARCHAR[])) AS dimensions,
       coalesce(d.sets, CAST([] AS BOOLEAN[])) AS dimension_is_set
FROM entity_class c
LEFT JOIN (
  SELECT d.entity_class_id, list(coalesce(k.name, s.name) ORDER BY d.position) AS names,
         list(d.dimension_class_set_id IS NOT NULL ORDER BY d.position) AS sets
  FROM entity_class_dimension d
  LEFT JOIN entity_class k ON k.id = d.dimension_class_id AND k.valid_to_commit IS NULL
  LEFT JOIN class_set s ON s.id = d.dimension_class_set_id AND s.valid_to_commit IS NULL
  WHERE d.valid_to_commit IS NULL
  GROUP BY d.entity_class_id
) d ON d.entity_class_id = c.id
WHERE c.valid_to_commit IS NULL
ORDER BY c.id";

const CLASS_SETS: &str = "
SELECT s.id, s.name, s.description, coalesce(m.ids, CAST([] AS BIGINT[])) AS class_ids
FROM class_set s
LEFT JOIN (
  SELECT class_set_id, list(member_class_id ORDER BY member_class_id) AS ids
  FROM class_set_member WHERE valid_to_commit IS NULL GROUP BY class_set_id
) m ON m.class_set_id = s.id
WHERE s.valid_to_commit IS NULL
ORDER BY s.id";

const PARAMETERS: &str = "
SELECT p.id, p.entity_class_id AS class_id, p.name, p.description,
       p.parameter_value_list_id AS value_list_id, u.name AS unit, p.required, p.display_order,
       d.value_kind, d.v_float, d.v_int, d.v_bool, d.v_str, d.v_datetime,
       d.v_dur_months, d.v_dur_micros
FROM parameter_definition p
LEFT JOIN units_of_measure u ON u.id = p.unit_id AND u.valid_to_commit IS NULL
LEFT JOIN definition_value_scalar d ON d.parameter_definition_id = p.id
      AND d.slot = 'default_value' AND d.valid_to_commit IS NULL
WHERE p.valid_to_commit IS NULL
ORDER BY p.id";

const TYPES: &str = "
SELECT t.parameter_definition_id AS parameter_id, t.value_kind, CAST(t.rank AS INTEGER) AS levels,
       coalesce(d.names, CAST([] AS VARCHAR[])) AS level_names,
       coalesce(d.kinds, CAST([] AS VARCHAR[])) AS level_kinds
FROM parameter_type t
LEFT JOIN (
  SELECT parameter_type_id, list(dimension_name ORDER BY position) AS names,
         list(kind ORDER BY position) AS kinds
  FROM parameter_type_dimension WHERE valid_to_commit IS NULL GROUP BY parameter_type_id
) d ON d.parameter_type_id = t.id
WHERE t.valid_to_commit IS NULL
ORDER BY 1, t.rank, t.value_kind, t.id";

const VALUE_LISTS: &str = "
SELECT id, name, description FROM parameter_value_list WHERE valid_to_commit IS NULL ORDER BY id";

const LIST_MEMBERS: &str = "
SELECT parameter_value_list_id AS value_list_id, ordinal, description,
       value_kind, v_float, v_int, v_bool, v_str, v_datetime, v_dur_months, v_dur_micros
FROM list_value WHERE valid_to_commit IS NULL
ORDER BY 1, 2";

const ALTERNATIVES: &str = "
SELECT id, name, description FROM alternative WHERE valid_to_commit IS NULL ORDER BY id";

const SCENARIOS: &str = "
SELECT s.id, s.name, s.description, coalesce(a.ids, CAST([] AS BIGINT[])) AS alternative_ids
FROM scenario s
LEFT JOIN (
  SELECT scenario_id, list(alternative_id ORDER BY rank) AS ids
  FROM scenario_alternative WHERE valid_to_commit IS NULL GROUP BY scenario_id
) a ON a.scenario_id = s.id
WHERE s.valid_to_commit IS NULL
ORDER BY s.id";

const METADATA: &str = "
SELECT id, name, value FROM metadata_pair WHERE valid_to_commit IS NULL ORDER BY id";

/// What of the structure refers to something that is missing: `what` and the
/// columns of [`problem_of`]. These tables are small, so the query runs each
/// time.
const STRUCTURE_PROBLEMS: &str = "
WITH
c AS (SELECT id, name FROM entity_class WHERE valid_to_commit IS NULL),
cs AS (SELECT id, name FROM class_set WHERE valid_to_commit IS NULL),
p AS (SELECT id, name, entity_class_id, parameter_value_list_id
      FROM parameter_definition WHERE valid_to_commit IS NULL),
l AS (SELECT id FROM parameter_value_list WHERE valid_to_commit IS NULL),
d AS (SELECT parameter_definition_id AS id FROM definition_value_scalar
      WHERE slot = 'default_value' AND valid_to_commit IS NULL)
SELECT 'missing_class' AS what, 'parameter' AS kind, '#' || p.entity_class_id || '.' || p.name AS name,
       p.name AS parameter, p.entity_class_id AS no_class
FROM p WHERE p.entity_class_id NOT IN (SELECT id FROM c)
UNION ALL BY NAME
SELECT 'missing_class' AS what, 'dimension' AS kind,
       c.name || ' / #' || coalesce(d.dimension_class_id, d.dimension_class_set_id) AS name,
       c.name AS class, d.position, d.dimension_class_id AS no_class,
       d.dimension_class_set_id AS no_class_set
FROM entity_class_dimension d JOIN c ON c.id = d.entity_class_id
WHERE d.valid_to_commit IS NULL
  AND NOT coalesce(d.dimension_class_id IN (SELECT id FROM c),
                   d.dimension_class_set_id IN (SELECT id FROM cs))
UNION ALL BY NAME
SELECT 'missing_class' AS what, 'class_set' AS kind, cs.name || ' / #' || m.member_class_id AS name,
       cs.name AS class_set, m.member_class_id AS no_class
FROM class_set_member m JOIN cs ON cs.id = m.class_set_id
WHERE m.valid_to_commit IS NULL AND m.member_class_id NOT IN (SELECT id FROM c)
UNION ALL BY NAME
SELECT 'missing_value_list' AS what, 'parameter' AS kind,
       c.name || '.' || p.name || ' / #' || p.parameter_value_list_id AS name,
       c.name AS class, p.name AS parameter, p.parameter_value_list_id AS no_value_list
FROM p JOIN c ON c.id = p.entity_class_id
WHERE p.parameter_value_list_id IS NOT NULL
  AND p.parameter_value_list_id NOT IN (SELECT id FROM l)
UNION ALL BY NAME
SELECT DISTINCT 'missing_value_list' AS what, 'list_member' AS kind,
       'the members of #' || v.parameter_value_list_id AS name,
       v.parameter_value_list_id AS no_value_list
FROM list_value v
WHERE v.valid_to_commit IS NULL AND v.parameter_value_list_id NOT IN (SELECT id FROM l)
UNION ALL BY NAME
SELECT 'missing_alternative' AS what, 'scenario' AS kind,
       s.name || ' / #' || sa.alternative_id AS name,
       s.name AS scenario, sa.alternative_id AS no_alternative
FROM scenario_alternative sa
JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL
WHERE sa.valid_to_commit IS NULL
  AND sa.alternative_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL BY NAME
SELECT DISTINCT 'missing_owner' AS what, o.kind, 'the ' || o.kind || ' of #' || o.id AS name,
       o.id AS no_parameter
FROM (SELECT 'default' AS kind, id FROM d
      UNION ALL SELECT 'type', parameter_definition_id FROM parameter_type
                WHERE valid_to_commit IS NULL) o
WHERE o.id NOT IN (SELECT id FROM p)
UNION ALL BY NAME
SELECT 'two_values' AS what, 'default' AS kind, c.name || '.' || p.name AS name,
       c.name AS class, p.name AS parameter
FROM d JOIN p USING (id) JOIN c ON c.id = p.entity_class_id
GROUP BY p.id, c.name, p.name HAVING count(*) > 1
ORDER BY what, name";

const ACTIVITY: &str = "
SELECT x.entity_id, x.alternative_id, x.active, e.id IS NOT NULL AND a.id IS NOT NULL AS sound
FROM entity_alternative x
LEFT JOIN entity e ON e.id = x.entity_id AND e.valid_to_commit IS NULL
LEFT JOIN alternative a ON a.id = x.alternative_id AND a.valid_to_commit IS NULL
WHERE x.valid_to_commit IS NULL
ORDER BY 1, 2";

/// `expr` is one of the classes (`None`: no condition).
fn in_classes(expr: &str, classes: Option<&[i64]>) -> String {
    match classes {
        None => "TRUE".into(),
        Some([]) => "FALSE".into(),
        Some(ids) => {
            let ids: Vec<String> = ids.iter().map(i64::to_string).collect();
            format!("{expr} IN ({})", ids.join(", "))
        }
    }
}

/// The entities. The last column, `problem`: 0 none, 1 the class is missing,
/// 2 another entity of the class has the same name or elements, 3 the
/// elements are not those of the class.
fn entities_sql(scenario: Option<i64>, classes: Option<&[i64]>) -> String {
    let (active, activation) = match scenario {
        None => (
            "CAST(NULL AS BOOLEAN) AS active, CAST(NULL AS VARCHAR) AS active_source",
            String::new(),
        ),
        Some(id) => (
            "a.active, a.active_source",
            format!("LEFT JOIN entity_activation_resolved_in({id}) a ON a.entity_id = e.id"),
        ),
    };
    format!(
        "
WITH o AS (
  SELECT id, entity_class_id, name, description FROM entity
  WHERE valid_to_commit IS NULL AND {chosen}
),
x AS (
  SELECT ee.entity_id, list(ee.element_entity_id ORDER BY ee.position) AS ids,
         list(el.name ORDER BY ee.position) AS names,
         list(el.entity_class_id ORDER BY ee.position) AS classes,
         count(*) AS n, count(DISTINCT ee.position) AS places,
         bool_and(coalesce(el.entity_class_id = d.dimension_class_id,
                           m.member_class_id IS NOT NULL)) AS fit
  FROM entity_element ee
  JOIN o ON o.id = ee.entity_id
  LEFT JOIN entity el ON el.id = ee.element_entity_id AND el.valid_to_commit IS NULL
  LEFT JOIN entity_class_dimension d ON d.entity_class_id = o.entity_class_id
        AND d.position = ee.position AND d.valid_to_commit IS NULL
  LEFT JOIN class_set_member m ON m.class_set_id = d.dimension_class_set_id
        AND m.member_class_id = el.entity_class_id AND m.valid_to_commit IS NULL
  WHERE ee.valid_to_commit IS NULL
  GROUP BY ee.entity_id
),
n AS (
  SELECT entity_class_id, count(*) AS n FROM entity_class_dimension
  WHERE valid_to_commit IS NULL GROUP BY entity_class_id
)
SELECT e.id, e.entity_class_id AS class_id, e.name, e.description,
       coalesce(x.ids, CAST([] AS BIGINT[])) AS element_ids,
       coalesce(x.names, CAST([] AS VARCHAR[])) AS element_names,
       coalesce(x.classes, CAST([] AS BIGINT[])) AS element_class_ids,
       {active},
       CASE WHEN c.id IS NULL THEN 1
            WHEN count(*) OVER (PARTITION BY e.entity_class_id, lower(e.name)) > 1 THEN 2
            WHEN x.ids IS NOT NULL
             AND count(*) OVER (PARTITION BY e.entity_class_id, x.ids) > 1 THEN 2
            WHEN coalesce(x.n, 0) <> coalesce(n.n, 0) OR x.places <> x.n OR NOT x.fit THEN 3
            ELSE 0 END AS problem
FROM o e
LEFT JOIN entity_class c ON c.id = e.entity_class_id AND c.valid_to_commit IS NULL
LEFT JOIN x ON x.entity_id = e.id
LEFT JOIN n ON n.entity_class_id = e.entity_class_id
{activation}
ORDER BY e.id",
        chosen = in_classes("entity_class_id", classes),
    )
}

/// The value keys, without reading a series: the size of one is the product
/// of the lengths of its axes (null beyond 64 bits). The last column says whether the parameter,
/// the entity (of the parameter's class) and the alternative are there.
fn value_keys_sql(scenario: Option<i64>, classes: Option<&[i64]>) -> String {
    let chosen = match classes {
        None => String::new(),
        Some(_) => format!(
            "AND parameter_definition_id IN (SELECT id FROM parameter_definition
               WHERE valid_to_commit IS NULL AND {})",
            in_classes("entity_class_id", classes)
        ),
    };
    let (rank, joins) = match scenario {
        None => (
            "CAST(NULL AS INTEGER) AS rank, CAST(NULL AS BOOLEAN) AS wins",
            String::new(),
        ),
        Some(id) => (
            "r.place AS rank,
       coalesce(i.entity_id IS NULL AND r.place = max(r.place) OVER
                  (PARTITION BY v.parameter_definition_id, v.entity_id), FALSE) AS wins",
            // The place, not the stored rank: a deleted alternative leaves a
            // gap in the ranks.
            format!(
                "LEFT JOIN (
  SELECT alternative_id, CAST(row_number() OVER (ORDER BY rank) AS INTEGER) AS place
  FROM scenario_alternative WHERE valid_to_commit IS NULL AND scenario_id = {id}
) r ON r.alternative_id = v.alternative_id
LEFT JOIN entity_inactive_in({id}) i ON i.entity_id = v.entity_id"
            ),
        ),
    };
    format!(
        "
WITH v AS (
  SELECT parameter_definition_id, entity_id, alternative_id,
         CASE WHEN value_kind = 'cleared' THEN 'cleared' ELSE 'scalar' END AS form,
         CASE WHEN value_kind = 'cleared' THEN 0 ELSE 1 END::BIGINT AS size
  FROM value_scalar WHERE valid_to_commit IS NULL {chosen}
  UNION ALL
  SELECT parameter_definition_id, entity_id, alternative_id, 'entries', count(*)
  FROM value_long WHERE valid_to_commit IS NULL {chosen}
  GROUP BY ALL
  UNION ALL
  SELECT parameter_definition_id, entity_id, alternative_id, 'series',
         {SIZE}
  WHERE TRUE {chosen}
)
SELECT v.parameter_definition_id AS parameter_id, v.entity_id, v.alternative_id, v.form, v.size,
       {rank},
       coalesce(p.entity_class_id = e.entity_class_id AND a.id IS NOT NULL, FALSE) AS sound
FROM v
LEFT JOIN parameter_definition p
       ON p.id = v.parameter_definition_id AND p.valid_to_commit IS NULL
LEFT JOIN entity e ON e.id = v.entity_id AND e.valid_to_commit IS NULL
LEFT JOIN alternative a ON a.id = v.alternative_id AND a.valid_to_commit IS NULL
{joins}
ORDER BY 1, 2, 3"
    )
}

/// The unsound rows of `keys` (a query with the three ids and `sound`), or
/// those whose key stands twice, by key, with the columns of [`problem_of`].
pub(super) fn bad_keys_sql(keys: &str, twice: bool) -> String {
    let (distinct, which) = if twice {
        ("DISTINCT", "times > 1")
    } else {
        ("", "NOT sound")
    };
    format!(
        "
SELECT {distinct} k.parameter_id, k.entity_id, k.alternative_id, 'value' AS kind,
       coalesce(c.name || '.', '') || coalesce(e.name, '#' || k.entity_id)
         || ' / ' || coalesce(p.name, '#' || k.parameter_id)
         || ' / ' || coalesce(a.name, '#' || k.alternative_id) AS name,
       coalesce(pc.name, c.name) AS class, p.name AS parameter, e.name AS entity,
       a.name AS alternative,
       CASE WHEN p.id IS NULL THEN k.parameter_id END AS no_parameter,
       CASE WHEN e.id IS NULL OR e.entity_class_id <> p.entity_class_id THEN k.entity_id END
         AS no_entity,
       CASE WHEN a.id IS NULL THEN k.alternative_id END AS no_alternative
FROM (SELECT *, count(*) OVER (PARTITION BY parameter_id, entity_id, alternative_id) AS times
      FROM ({keys})) k
LEFT JOIN entity e ON e.id = k.entity_id AND e.valid_to_commit IS NULL
LEFT JOIN entity_class c ON c.id = e.entity_class_id AND c.valid_to_commit IS NULL
LEFT JOIN parameter_definition p ON p.id = k.parameter_id AND p.valid_to_commit IS NULL
LEFT JOIN entity_class pc ON pc.id = p.entity_class_id AND pc.valid_to_commit IS NULL
LEFT JOIN alternative a ON a.id = k.alternative_id AND a.valid_to_commit IS NULL
WHERE {which}
ORDER BY 1, 2, 3"
    )
}

const TWICE_THERE: &str = "
SELECT 'entity' AS kind, any_value(c.name) AS class, any_value(e.name) AS entity,
       coalesce(any_value(c.name), '#' || any_value(e.entity_class_id)) || '.' || any_value(e.name)
         AS name
FROM entity e LEFT JOIN entity_class c ON c.id = e.entity_class_id AND c.valid_to_commit IS NULL
WHERE e.valid_to_commit IS NULL
GROUP BY e.id HAVING count(*) > 1 ORDER BY e.id";

/// A problem from a row with its `kind` and its `name` and, each where the
/// query has it, the columns named as the fields of [`Problem`], the three ids
/// of a value, and for each [`MissingKind`] the id of what is missing (`no_class`
/// and so on).
fn problem_of(row: &duckdb::Row<'_>) -> duckdb::Result<Problem> {
    fn cell<T: FromSql>(row: &duckdb::Row<'_>, column: &str) -> duckdb::Result<Option<T>> {
        match row.as_ref().column_index(column) {
            Ok(i) => row.get(i),
            Err(_) => Ok(None),
        }
    }
    let word: String = row.get("kind")?;
    let kind = ProblemKind::ALL.iter().find(|k| k.tag() == word);
    let mut missing = vec![];
    for kind in MissingKind::ALL {
        let id = cell(row, &format!("no_{}", kind.tag()))?;
        missing.extend(id.map(|id| (*kind, id)));
    }
    let ids = (
        cell(row, "parameter_id")?,
        cell(row, "entity_id")?,
        cell(row, "alternative_id")?,
    );
    Ok(Problem {
        class: cell(row, "class")?,
        class_set: cell(row, "class_set")?,
        parameter: cell(row, "parameter")?,
        entity: cell(row, "entity")?,
        alternative: cell(row, "alternative")?,
        scenario: cell(row, "scenario")?,
        position: cell(row, "position")?,
        missing,
        key: match ids {
            (Some(parameter), Some(entity), Some(alternative)) => {
                Some((parameter, entity, alternative))
            }
            _ => None,
        },
        ..Problem::new(*kind.expect("a kind of problem"), row.get("name")?)
    })
}

/// The problems that a query finds.
pub(super) fn problems(
    call: &Call<'_>,
    sql: &str,
    params: impl duckdb::Params,
) -> Result<Vec<Problem>, DbError> {
    let mut stmt = prepare(call, sql)?;
    let rows = stmt.query_map(params, problem_of)?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Take the last column off a table.
pub(super) fn split_last(table: Table) -> Result<(Table, Vec<ArrayRef>), DbError> {
    let last = table.schema.fields().len() - 1;
    let kept: Vec<usize> = (0..last).collect();
    let mut marks = Vec::with_capacity(table.batches.len());
    let mut batches = Vec::with_capacity(table.batches.len());
    for batch in &table.batches {
        marks.push(batch.column(last).clone());
        batches.push(batch.project(&kept)?);
    }
    let schema = Arc::new(table.schema.project(&kept)?);
    Ok((Table { schema, batches }, marks))
}

pub(super) fn all_true(marks: &[ArrayRef]) -> bool {
    marks.iter().all(|m| {
        m.as_any()
            .downcast_ref::<BooleanArray>()
            .is_some_and(|m| m.null_count() == 0 && m.true_count() == m.len())
    })
}

/// Axes whose combinations no 64 bits count belong to no value: the keys of
/// these, if there are any, as an error.
fn too_large(call: &Call<'_>, keys: &Table) -> Result<(), DbError> {
    let mut bad = BTreeMap::new();
    for batch in &keys.batches {
        let sizes = batch.column(4);
        if sizes.null_count() > 0 {
            let ids = KeysOf::new(batch);
            let rows = (0..batch.num_rows()).filter(|&row| sizes.is_null(row));
            bad.extend(rows.map(|row| (ids.at(row), BrokenReason::Length)));
        }
    }
    match bad.is_empty() {
        true => Ok(()),
        false => Err(broken_values(call, ValueForm::Series, &bad)),
    }
}

/// Does a key of three ids, the first columns, stand in two rows of the
/// ordered table?
fn key_twice(table: &Table) -> bool {
    let mut before = None;
    for batch in &table.batches {
        let ids: Vec<&Int64Array> = (0..3)
            .filter_map(|i| batch.column(i).as_any().downcast_ref())
            .collect();
        for row in 0..batch.num_rows() {
            let key = Some([0, 1, 2].map(|i| ids[i].value(row)));
            if key == before {
                return true;
            }
            before = key;
        }
    }
    false
}

/// The id of the one current row of `table` with this name, as nodal-db
/// compares names: any letter case, any Unicode form.
fn id_of(call: &Call<'_>, kind: UnknownKind, name: &str) -> Result<i64, DbError> {
    let table = match kind {
        UnknownKind::Scenario => "scenario",
        UnknownKind::Class => "entity_class",
        UnknownKind::Key => return Err(DbError::Internal("a value key has no name".into())),
    };
    let sql = format!(
        "SELECT min(id) FROM {table} WHERE valid_to_commit IS NULL AND lower(name) = lower(?)"
    );
    let id: Option<i64> = prepare(call, &sql)?.query_row([nfc(name)], |r| r.get(0))?;
    id.ok_or_else(|| DbError::UnknownName {
        kind,
        name: name.to_string(),
    })
}

/// The id of a scenario whose alternatives are all there.
fn scenario_id(call: &Call<'_>, name: Option<&str>) -> Result<Option<i64>, DbError> {
    let Some(name) = name else { return Ok(None) };
    let id = id_of(call, UnknownKind::Scenario, name)?;
    let missing = problems(
        call,
        &format!(
            "SELECT 'scenario' AS kind, s.name || ' / #' || sa.alternative_id AS name,
                    s.name AS scenario, sa.alternative_id AS no_alternative
             FROM scenario_alternative sa
             JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL
             WHERE sa.scenario_id = {id} AND sa.valid_to_commit IS NULL
               AND sa.alternative_id NOT IN
                   (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
             ORDER BY sa.rank"
        ),
        [],
    )?;
    if missing.is_empty() {
        Ok(Some(id))
    } else {
        Err(DbError::Inconsistent {
            what: InconsistentWhat::MissingAlternative,
            problems: missing,
        })
    }
}

fn class_ids(call: &Call<'_>, names: Option<&[&str]>) -> Result<Option<Vec<i64>>, DbError> {
    names
        .map(|names| {
            names
                .iter()
                .map(|name| id_of(call, UnknownKind::Class, name))
                .collect()
        })
        .transpose()
}

impl Reader {
    /// The classes, parameters, value lists, alternatives, scenarios and
    /// metadata of the model, each table ordered by id ([`Structure`]).
    /// Defaults are shown, never applied.
    pub fn structure(&self) -> Result<Structure, DbError> {
        self.session.call(|call| {
            let mut stmt = prepare(call, STRUCTURE_PROBLEMS)?;
            let found = stmt
                .query_map([], |r| Ok((r.get("what")?, problem_of(r)?)))?
                .collect::<Result<Vec<(String, Problem)>, _>>()?;
            // The words in the order of the enum: a missing class explains more
            // than a value list that is missing too.
            for what in InconsistentWhat::ALL {
                let of_it = found.iter().filter(|(word, _)| word == what.tag());
                let problems: Vec<Problem> = of_it.map(|(_, problem)| problem.clone()).collect();
                if !problems.is_empty() {
                    return Err(DbError::Inconsistent { what, problems });
                }
            }
            let table = |sql| run(call, sql, []);
            Ok(Structure {
                classes: table(CLASSES)?,
                class_sets: table(CLASS_SETS)?,
                parameters: table(PARAMETERS)?,
                types: table(TYPES)?,
                value_lists: table(VALUE_LISTS)?,
                list_members: table(LIST_MEMBERS)?,
                alternatives: table(ALTERNATIVES)?,
                scenarios: table(SCENARIOS)?,
                metadata: table(METADATA)?,
            })
        })
    }

    /// The entities by id, of the classes named (`None`: all), with their
    /// elements (`element_class_ids` tells which class each is of, where a
    /// dimension takes several). With a scenario, `active` and `active_source` (`own`,
    /// `propagated`, `default`, `element`) say whether each takes part in it;
    /// an inactive one is a row like the others. Without, both are null.
    ///
    /// Names match in any letter case; an unknown one is
    /// [`DbError::UnknownName`].
    pub fn entities(
        &self,
        scenario: Option<&str>,
        classes: Option<&[&str]>,
    ) -> Result<Table, DbError> {
        self.session.call(|call| {
            let scenario = scenario_id(call, scenario)?;
            let classes = class_ids(call, classes)?;
            if scenario.is_some() {
                self.use_activation(call)?;
            }
            let sql = entities_sql(scenario, classes.as_deref());
            let (table, marks) = split_last(run(call, &sql, [])?)?;
            let problem = marks
                .iter()
                .filter_map(|m| m.as_any().downcast_ref::<Int32Array>())
                .flat_map(|m| m.values().iter().copied())
                .filter(|&p| p > 0)
                .min();
            let what = match problem {
                None => return Ok(table),
                Some(1) => InconsistentWhat::MissingClass,
                Some(2) => InconsistentWhat::DuplicateEntity,
                Some(_) => InconsistentWhat::Elements,
            };
            let mut problems = problems(
                call,
                &format!(
                    "SELECT 'entity' AS kind, coalesce(c.name, '#' || k.class_id) || '.' || k.name
                              AS name, c.name AS class, k.name AS entity,
                            CASE WHEN c.id IS NULL THEN k.class_id END AS no_class
                     FROM ({sql}) k LEFT JOIN entity_class c
                       ON c.id = k.class_id AND c.valid_to_commit IS NULL
                     WHERE k.problem = {} ORDER BY k.id",
                    problem.unwrap_or_default()
                ),
                [],
            )?;
            // An entity that is there twice is one problem.
            problems.dedup();
            Err(DbError::Inconsistent { what, problems })
        })
    }

    /// The stored activity rows, by entity and alternative: what an
    /// alternative says about an entity. [`Reader::entities`] gives the
    /// result of a scenario.
    pub fn activity(&self) -> Result<Table, DbError> {
        self.session.call(|call| {
            let (table, marks) = split_last(run(call, ACTIVITY, [])?)?;
            if all_true(&marks) {
                return Ok(table);
            }
            let problems = problems(
                call,
                &format!(
                    "SELECT 'activity' AS kind,
                            coalesce(c.name || '.', '') || coalesce(e.name, '#' || k.entity_id)
                              || ' / ' || coalesce(a.name, '#' || k.alternative_id) AS name,
                            c.name AS class, e.name AS entity, a.name AS alternative,
                            CASE WHEN e.id IS NULL THEN k.entity_id END AS no_entity,
                            CASE WHEN a.id IS NULL THEN k.alternative_id END AS no_alternative
                     FROM ({ACTIVITY}) k
                     LEFT JOIN entity e ON e.id = k.entity_id AND e.valid_to_commit IS NULL
                     LEFT JOIN entity_class c
                       ON c.id = e.entity_class_id AND c.valid_to_commit IS NULL
                     LEFT JOIN alternative a
                       ON a.id = k.alternative_id AND a.valid_to_commit IS NULL
                     WHERE NOT k.sound ORDER BY k.entity_id, k.alternative_id"
                ),
                [],
            )?;
            Err(DbError::Inconsistent {
                what: InconsistentWhat::MissingOwner,
                problems,
            })
        })
    }

    /// One row per stored value of every alternative, by parameter, entity
    /// and alternative, without reading the values: its `form` (`scalar`,
    /// `series`, `entries`, `cleared`) and `size` (single values).
    ///
    /// With a scenario, `rank` is the alternative's place in it, from 1 (null:
    /// not in it), and `wins` marks the values the scenario has: the highest
    /// rank of its parameter and entity, where the entity is active. A cleared
    /// value can win; the scenario then has no value there. Without a scenario
    /// both are null. `classes` chooses the parameters of these classes.
    pub fn value_keys(
        &self,
        scenario: Option<&str>,
        classes: Option<&[&str]>,
    ) -> Result<Table, DbError> {
        self.session.call(|call| {
            let scenario = scenario_id(call, scenario)?;
            let classes = class_ids(call, classes)?;
            if scenario.is_some() {
                self.use_activation(call)?;
            }
            let sql = value_keys_sql(scenario, classes.as_deref());
            let (table, marks) = split_last(run(call, &sql, [])?)?;
            too_large(call, &table)?;
            let sound = all_true(&marks);
            if sound && !key_twice(&table) {
                return Ok(table);
            }
            if sound {
                // An entity that is there twice doubles its values.
                let twice = problems(call, TWICE_THERE, [])?;
                if !twice.is_empty() {
                    return Err(DbError::Inconsistent {
                        what: InconsistentWhat::DuplicateEntity,
                        problems: twice,
                    });
                }
            }
            let what = if sound {
                InconsistentWhat::TwoValues
            } else {
                InconsistentWhat::MissingOwner
            };
            let problems = problems(call, &bad_keys_sql(&sql, sound), [])?;
            Err(DbError::Inconsistent { what, problems })
        })
    }
}
