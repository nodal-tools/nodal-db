//! The base tables that the reading functions read, with the types of their
//! columns.
//!
//! The functions hand columns on as they come, and take arrays apart by the
//! type that the schema gives them. A file that another program has rebuilt
//! (`CREATE TABLE ... AS SELECT`) may have other types under the same schema
//! version, so [`check`] looks at them once, at the opening.

use std::collections::HashMap;

use duckdb::Connection;

use crate::error::{DbError, InconsistentWhat, Problem, ProblemKind};
use crate::read_surface::{lex, Lx};

/// The tables with their columns as `name TYPE`, without those that no reading
/// function reads ([`NOT_READ`] and the generated `cur_...`).
const TABLES: &[(&str, &str)] = &[
    (
        "entity_class",
        "id BIGINT, name VARCHAR, description VARCHAR, active_by_default BOOLEAN, \
         required BOOLEAN, display_order INTEGER, role VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "entity_class_dimension",
        "entity_class_id BIGINT, position TINYINT, dimension_class_id BIGINT, \
         dimension_class_set_id BIGINT, valid_to_commit BIGINT",
    ),
    (
        "class_set",
        "id BIGINT, name VARCHAR, description VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "class_set_member",
        "class_set_id BIGINT, member_class_id BIGINT, valid_to_commit BIGINT",
    ),
    (
        "parameter_definition",
        "id BIGINT, entity_class_id BIGINT, name VARCHAR, description VARCHAR, \
         parameter_value_list_id BIGINT, unit_id BIGINT, required BOOLEAN, \
         display_order INTEGER, retain_content BOOLEAN, valid_to_commit BIGINT",
    ),
    (
        "units_of_measure",
        "id BIGINT, name VARCHAR, description VARCHAR, semantic_link VARCHAR, \
         quantity_kind_link VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "definition_value_scalar",
        "parameter_definition_id BIGINT, slot VARCHAR, parameter_type_id BIGINT, \
         valid_to_commit BIGINT, content_retained BOOLEAN, value_kind VARCHAR, \
         v_float DOUBLE, v_int BIGINT, v_bool BOOLEAN, v_str VARCHAR, \
         v_datetime TIMESTAMP, v_dur_months INTEGER, v_dur_micros BIGINT, cp BIGINT, \
         cs VARCHAR",
    ),
    (
        "parameter_type",
        "id BIGINT, parameter_definition_id BIGINT, value_kind VARCHAR, rank TINYINT, \
         aggregation VARCHAR, expected_tier VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "parameter_type_dimension",
        "parameter_type_id BIGINT, position TINYINT, dimension_name VARCHAR, \
         kind VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "parameter_value_list",
        "id BIGINT, name VARCHAR, description VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "list_value",
        "id BIGINT, parameter_value_list_id BIGINT, ordinal INTEGER, \
         description VARCHAR, semantic_link VARCHAR, value_kind VARCHAR, v_float DOUBLE, \
         v_int BIGINT, v_bool BOOLEAN, v_str VARCHAR, v_datetime TIMESTAMP, \
         v_dur_months INTEGER, v_dur_micros BIGINT, valid_to_commit BIGINT",
    ),
    (
        "alternative",
        "id BIGINT, name VARCHAR, description VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "scenario",
        "id BIGINT, name VARCHAR, description VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "scenario_alternative",
        "scenario_id BIGINT, alternative_id BIGINT, rank INTEGER, \
         valid_to_commit BIGINT",
    ),
    (
        "metadata_pair",
        "id BIGINT, name VARCHAR, value VARCHAR, valid_to_commit BIGINT",
    ),
    (
        "entity",
        "id BIGINT, entity_class_id BIGINT, name VARCHAR, description VARCHAR, \
         valid_to_commit BIGINT",
    ),
    (
        "entity_element",
        "entity_id BIGINT, position TINYINT, element_entity_id BIGINT, \
         valid_to_commit BIGINT",
    ),
    (
        "entity_alternative",
        "entity_id BIGINT, alternative_id BIGINT, active BOOLEAN, \
         valid_to_commit BIGINT",
    ),
    (
        "value_scalar",
        "entity_id BIGINT, parameter_definition_id BIGINT, alternative_id BIGINT, \
         parameter_type_id BIGINT, valid_to_commit BIGINT, content_retained BOOLEAN, \
         value_kind VARCHAR, v_float DOUBLE, v_int BIGINT, v_bool BOOLEAN, \
         v_str VARCHAR, v_datetime TIMESTAMP, v_dur_months INTEGER, v_dur_micros BIGINT, \
         ce BIGINT, cp BIGINT, ca BIGINT",
    ),
    (
        "value_long",
        "entity_id BIGINT, parameter_definition_id BIGINT, alternative_id BIGINT, \
         parameter_type_id BIGINT, valid_to_commit BIGINT, content_retained BOOLEAN, \
         axis1_id BIGINT, axis2_id BIGINT, axis3_id BIGINT, axis4_id BIGINT, \
         i1_pos INTEGER, i2_pos INTEGER, i3_pos INTEGER, i4_pos INTEGER, \
         i1_dt TIMESTAMP, i1_num BIGINT, i2_dt TIMESTAMP, i2_num BIGINT, \
         i3_dt TIMESTAMP, i3_num BIGINT, i4_dt TIMESTAMP, i4_num BIGINT, \
         value_kind VARCHAR, v_float DOUBLE, v_int BIGINT, v_bool BOOLEAN, \
         v_str VARCHAR, v_datetime TIMESTAMP, v_dur_months INTEGER, v_dur_micros BIGINT, \
         ce BIGINT, cp BIGINT, ca BIGINT, c1 INTEGER, c2 INTEGER, c3 INTEGER, \
         c4 INTEGER",
    ),
    (
        "value_array",
        "array_id BIGINT, entity_id BIGINT, parameter_definition_id BIGINT, \
         alternative_id BIGINT, parameter_type_id BIGINT, axis1_id BIGINT, \
         axis2_id BIGINT, axis3_id BIGINT, axis4_id BIGINT, values DOUBLE[], \
         values_int BIGINT[]",
    ),
    (
        "axis",
        "id BIGINT, kind VARCHAR, length INTEGER, p_start_ts TIMESTAMP, \
         p_step_months INTEGER, p_step_micros BIGINT, p_start_int BIGINT, \
         p_step_int BIGINT, p_start_dbl DOUBLE, p_step_dbl DOUBLE, calendar VARCHAR, \
         timezone VARCHAR, crs VARCHAR",
    ),
    (
        "axis_label",
        "id BIGINT, axis_id BIGINT, pos INTEGER, label VARCHAR, ordinal INTEGER",
    ),
    (
        "axis_time_pattern",
        "axis_id BIGINT, pos INTEGER, ordinal INTEGER, term_no INTEGER, \
         clause_no INTEGER, unit VARCHAR, range_start SMALLINT, range_end SMALLINT",
    ),
    ("axis_datetime", "axis_id BIGINT, pos INTEGER, ts TIMESTAMP"),
    (
        "axis_period",
        "axis_id BIGINT, pos INTEGER, start_ts TIMESTAMP, end_ts TIMESTAMP, \
         years_presented DOUBLE",
    ),
    ("axis_integer", "axis_id BIGINT, pos INTEGER, num BIGINT"),
    ("axis_float", "axis_id BIGINT, pos INTEGER, coord DOUBLE"),
];

/// `sql` with each of these tables named with its database and schema, where it
/// stands after `FROM` or `JOIN`: a temporary object of the same name cannot
/// take its place. No CTE of ours may have the name of a table.
// SQL keywords, not names (engine rule 8).
#[allow(clippy::disallowed_methods)]
pub(super) fn qualified(sql: &str, database: &str) -> String {
    let database = database.replace('"', "\"\"");
    let mut out = String::with_capacity(sql.len() * 2);
    let mut after_from = false;
    for l in lex(sql) {
        let text = &sql[l.start..l.end];
        if matches!(l.kind, Lx::Space | Lx::LineComment | Lx::BlockComment) {
            out.push_str(text);
            continue;
        }
        if after_from && TABLES.iter().any(|(table, _)| *table == text) {
            out.push_str(&format!("\"{database}\".main."));
        }
        out.push_str(text);
        after_from = text.eq_ignore_ascii_case("from") || text.eq_ignore_ascii_case("join");
    }
    out
}

#[cfg(test)]
pub(super) fn names() -> impl Iterator<Item = &'static str> {
    TABLES.iter().map(|(table, _)| *table)
}

/// Are the columns there, each of its type? Names every one that is not.
pub(super) fn check(conn: &Connection) -> Result<(), DbError> {
    let names: Vec<String> = TABLES.iter().map(|(t, _)| format!("'{t}'")).collect();
    let mut stmt = conn.prepare(&format!(
        "SELECT table_name || '.' || column_name, data_type FROM duckdb_columns()
         WHERE database_name = current_database() AND schema_name = 'main'
           AND table_name IN ({})",
        names.join(", ")
    ))?;
    let found = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<Result<HashMap<String, String>, _>>()?;
    let mut problems = vec![];
    let mut wrong = |name| problems.push(Problem::new(ProblemKind::Column, name));
    for (table, columns) in TABLES {
        for (column, expected) in columns.split(", ").filter_map(|c| c.split_once(' ')) {
            let name = format!("{table}.{column}");
            match found.get(&name) {
                Some(t) if t == expected => {}
                Some(t) => wrong(format!("{name} ({t}, not {expected})")),
                None => wrong(format!("{name} (missing)")),
            }
        }
    }
    if problems.is_empty() {
        return Ok(());
    }
    Err(DbError::Inconsistent {
        what: InconsistentWhat::ColumnTypes,
        problems,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Columns that no reading function reads.
    const NOT_READ: &[&str] = &[
        "content_hash",
        "v_min",
        "v_max",
        "valid_from_commit",
        "version",
    ];

    #[test]
    fn the_tables_are_those_of_the_schema() {
        let dir = tempfile::tempdir().unwrap();
        let db = dir.path().join("m.duckdb");
        crate::schema_init::init_schema(&db).unwrap();
        let conn = Connection::open(&db).unwrap();
        for (table, columns) in TABLES {
            let sql = format!(
                "SELECT column_name, data_type FROM duckdb_columns()
                 WHERE table_name = '{table}' ORDER BY column_index"
            );
            let mut stmt = conn.prepare(&sql).unwrap();
            let all = stmt
                .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
                .unwrap()
                .collect::<Result<Vec<(String, String)>, _>>()
                .unwrap();
            let read = |name: &str| !NOT_READ.contains(&name) && !name.starts_with("cur_");
            let expected: Vec<String> = all
                .iter()
                .filter(|(name, _)| read(name))
                .map(|(name, t)| format!("{name} {t}"))
                .collect();
            assert_eq!(*columns, expected.join(", "), "{table}");
        }
    }
}
