//! The writer of arc direction rules (`direction_rule`): the applier of
//! [`StructuralChange::SetClassDirection`] (the structural channel and the
//! own-commit verb both go through it) and the rule side of a template's
//! list-member rename ([`rename_mapped_string`]), the only writer sites of
//! the table.
//!
//! A class's rule is a set of rows keyed by (class, value kind, value
//! text): exactly one `default` row plus one row per mapped value, every
//! row carrying the same parameter (NULL for a fixed direction) and the same
//! parameter dimension (NULL: the class's own parameter; k: a parameter of
//! the class at dimension k, owner Q5 of the editor requests). The change
//! is declarative: rows equal to the declaration stay; a row that changes
//! is closed and succeeded (version + 1 of its key); a row this commit
//! wrote is removed instead of closed (the same-commit guard of
//! `structural.rs`). Equal content is a `NoOp`. Names resolve strictly;
//! string values are data, compared and stored byte for byte.
//!
//! [`StructuralChange::SetClassDirection`]: crate::types::StructuralChange::SetClassDirection

use std::collections::{HashMap, HashSet};

use duckdb::{params, Connection, OptionalExt};

use crate::api::{find_entity_class, find_parameter};
use crate::error::DbError;
use crate::text::NameFolds;
use crate::types::{ClassDirection, Direction, ScalarValue, StructuralEffect};

const OP: &str = "set_class_direction";

/// The stored (value_kind, value_text) of a mapped value, or the kind tag
/// of a value kind a rule cannot map.
pub(crate) fn value_key(v: &ScalarValue) -> Result<(&'static str, String), &'static str> {
    match v {
        ScalarValue::Str(s) => Ok(("string", s.clone())),
        ScalarValue::Bool(b) => Ok(("bool", b.to_string())),
        ScalarValue::Int(i) => Ok(("int", i.to_string())),
        ScalarValue::Float(_) => Err("float"),
        ScalarValue::DateTime(_) => Err("date_time"),
        ScalarValue::Duration { .. } => Err("duration"),
    }
}

/// A mapped value for messages: a string quoted, a bool or int as is.
pub(crate) fn value_label(kind: &str, text: &str) -> String {
    if kind == "string" {
        format!("{text:?}")
    } else {
        text.to_string()
    }
}

/// The checks of a declared rule that need no database (run in
/// `prepare_structural`): `values` and `parameter` come together, the
/// parameter name is not empty, a parameter dimension comes with a
/// parameter and counts from 1, values are strings, bools or ints, and no
/// value is mapped twice (strings compare byte for byte).
pub(crate) fn validate_direction(class: &str, d: &ClassDirection) -> Result<(), DbError> {
    match direction_shape_error(d) {
        Some(m) => Err(DbError::Api(format!("{OP}: class {class:?}: {m}"))),
        None => Ok(()),
    }
}

/// The first failed check of [`validate_direction`], as a message without
/// the operation and class (the template loader reuses it).
pub(crate) fn direction_shape_error(d: &ClassDirection) -> Option<String> {
    match (&d.parameter, d.values.is_empty()) {
        (None, false) => return Some("values are mapped without a parameter".into()),
        (Some(p), true) => {
            return Some(format!(
                "parameter {p:?} has no values (a fixed direction names no parameter)"
            ))
        }
        (Some(p), false) if p.trim().is_empty() => {
            return Some("the parameter name must be non-empty".into())
        }
        _ => {}
    }
    match (d.parameter_dimension, &d.parameter) {
        (Some(k), None) => {
            return Some(format!(
                "the parameter dimension {k} is given without a parameter"
            ))
        }
        (Some(0), Some(_)) => return Some("parameter dimension 0: dimensions count from 1".into()),
        _ => {}
    }
    let mut seen = HashSet::new();
    for (v, _) in &d.values {
        let (kind, text) = match value_key(v) {
            Ok(k) => k,
            Err(kind) => {
                return Some(format!(
                    "a {kind} value cannot be mapped (values are string, bool or int)"
                ))
            }
        };
        let label = value_label(kind, &text);
        if !seen.insert((kind, text)) {
            return Some(format!("the {kind} value {label} is mapped twice"));
        }
    }
    None
}

/// A class's rule with only `none` (default `none`, no parameter, no
/// values): stored as no rule.
pub(crate) fn is_none_only(d: &ClassDirection) -> bool {
    d.default == Direction::None
        && d.parameter.is_none()
        && d.parameter_dimension.is_none()
        && d.values.is_empty()
}

/// The message refusing a parameter dimension past the class's last.
pub(crate) fn dimension_past_last(k: u32, dims: usize) -> String {
    format!("parameter dimension {k}: the class has {dims} dimensions")
}

/// The message refusing a parameter dimension typed by a class set.
pub(crate) fn dimension_is_a_set(k: u32, set: &str) -> String {
    format!(
        "dimension {k} is the class set {set:?}, not a class; a direction parameter must \
         belong to a class"
    )
}

/// The message for a parameter not found in the class at dimension `k`.
pub(crate) fn not_in_element_class(p: &str, element: &str, k: u32) -> String {
    format!("parameter {p:?} not found in class {element:?} (dimension {k})")
}

/// One wanted or current rule row: the direction, the parameter and the
/// parameter dimension.
type RowContent = (Direction, Option<i64>, Option<i64>);

/// Apply one [`crate::types::StructuralChange::SetClassDirection`]
/// (checked by [`validate_direction`] before any write): the class id, the
/// effect and the rule's parameter id (when it names one).
pub(crate) fn apply_set_class_direction(
    conn: &Connection,
    c: i64,
    class: &str,
    direction: Option<&ClassDirection>,
    folds: &mut NameFolds,
) -> Result<(i64, StructuralEffect, Option<i64>), DbError> {
    let class_id = find_entity_class(conn, class)?
        .ok_or_else(|| DbError::Api(format!("{OP}: class {class:?} not found")))?
        .noted(folds, "entity_class", class);
    let err = |m: String| DbError::Api(format!("{OP}: class {class:?}: {m}"));
    // A rule of only `none` is no rule.
    let direction = direction.filter(|d| !is_none_only(d));
    let mut want: HashMap<(String, String), RowContent> = HashMap::new();
    let mut pid = None;
    let pdim = direction.and_then(|d| d.parameter_dimension).map(i64::from);
    if let Some(d) = direction {
        let dims: i64 = conn.query_row(
            "SELECT count(*) FROM entity_class_dimension WHERE cur_c = ?",
            params![class_id],
            |r| r.get(0),
        )?;
        if dims < 2 {
            return Err(err(format!(
                "has {dims} dimension(s); a direction needs at least two dimensions"
            )));
        }
        if let Some(p) = &d.parameter {
            // The class whose parameter it is: this class, or the class at
            // dimension k (not a class set).
            let owner = match d.parameter_dimension {
                None => class_id,
                Some(k) => {
                    if i64::from(k) > dims {
                        return Err(err(dimension_past_last(k, dims as usize)));
                    }
                    let (dc, set): (Option<i64>, Option<String>) = conn.query_row(
                        "SELECT d.dimension_class_id, s.name FROM entity_class_dimension d \
                         LEFT JOIN class_set s ON s.id = d.dimension_class_set_id \
                           AND s.valid_to_commit IS NULL \
                         WHERE d.cur_c = ? AND d.cur_p = ?",
                        params![class_id, k],
                        |r| Ok((r.get(0)?, r.get(1)?)),
                    )?;
                    let Some(dc) = dc else {
                        return Err(err(dimension_is_a_set(k, &set.unwrap_or_default())));
                    };
                    dc
                }
            };
            let id = find_parameter(conn, owner, p)?
                .ok_or_else(|| match d.parameter_dimension {
                    None => err(format!("parameter {p:?} not found")),
                    Some(k) => {
                        let name: String = conn
                            .query_row(
                                "SELECT name FROM entity_class WHERE cur_id = ?",
                                params![owner],
                                |r| r.get(0),
                            )
                            .unwrap_or_default();
                        err(not_in_element_class(p, &name, k))
                    }
                })?
                .noted(folds, "parameter_definition", p);
            check_values(conn, id, p, &d.values).map_err(err)?;
            pid = Some(id);
        }
        want.insert(("default".into(), String::new()), (d.default, pid, pdim));
        for (v, dir) in &d.values {
            // Kinds were checked in `prepare_structural`.
            let (kind, text) = value_key(v).map_err(|k| err(format!("a {k} value")))?;
            want.insert((kind.into(), text), (*dir, pid, pdim));
        }
    }
    let mut stmt = conn.prepare(
        "SELECT value_kind, value_text, direction, parameter_definition_id, \
                parameter_dimension, valid_from_commit \
         FROM direction_rule WHERE entity_class_id = ? AND valid_to_commit IS NULL",
    )?;
    type Have = (String, String, String, Option<i64>, Option<i64>, i64);
    let have: Vec<Have> = stmt
        .query_map(params![class_id], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let mut kept: HashSet<(String, String)> = HashSet::new();
    for (kind, text, dir, p, k, from) in &have {
        let key = (kind.clone(), text.clone());
        if want.get(&key) == Some(&(Direction::parse(dir).unwrap_or_default(), *p, *k)) {
            kept.insert(key);
            continue;
        }
        if *from == c {
            conn.execute(
                "DELETE FROM direction_rule WHERE entity_class_id = ? AND value_kind = ? \
                 AND value_text = ? AND valid_to_commit IS NULL",
                params![class_id, kind, text],
            )?;
        } else {
            conn.execute(
                "UPDATE direction_rule SET valid_to_commit = ? WHERE entity_class_id = ? \
                 AND value_kind = ? AND value_text = ? AND valid_to_commit IS NULL",
                params![c, class_id, kind, text],
            )?;
        }
    }
    // Insert in a stable order (default first, then by key).
    let mut inserts: Vec<(&(String, String), &RowContent)> =
        want.iter().filter(|(k, _)| !kept.contains(*k)).collect();
    inserts.sort_by(|a, b| (a.0 .0 != "default", a.0).cmp(&(b.0 .0 != "default", b.0)));
    for ((kind, text), (dir, p, k)) in &inserts {
        conn.execute(
            "INSERT INTO direction_rule (entity_class_id, value_kind, value_text, direction, \
               parameter_definition_id, parameter_dimension, valid_from_commit, version) \
             SELECT ?, ?, ?, ?, ?, ?, ?, coalesce(max(version), 0) + 1 FROM direction_rule \
             WHERE entity_class_id = ? AND value_kind = ? AND value_text = ?",
            params![
                class_id,
                kind,
                text,
                dir.tag(),
                p,
                k,
                c,
                class_id,
                kind,
                text
            ],
        )?;
    }
    let changed = !inserts.is_empty() || kept.len() < have.len();
    let effect = match (have.is_empty(), want.is_empty()) {
        (true, true) => StructuralEffect::NoOp,
        (true, false) => StructuralEffect::Created,
        (false, true) => StructuralEffect::Cleared,
        (false, false) if changed => StructuralEffect::Updated,
        (false, false) => StructuralEffect::NoOp,
    };
    Ok((class_id, effect, pid))
}

/// Every mapped value has a kind the parameter declares as a scalar
/// (rank-0) type and, when the parameter has a value list, is a current
/// member of it (strings byte for byte).
fn check_values(
    conn: &Connection,
    pid: i64,
    parameter: &str,
    values: &[(ScalarValue, Direction)],
) -> Result<(), String> {
    let q = |e: duckdb::Error| e.to_string();
    let mut stmt = conn
        .prepare(
            "SELECT value_kind FROM parameter_type \
             WHERE parameter_definition_id = ? AND valid_to_commit IS NULL AND rank = 0",
        )
        .map_err(q)?;
    let kinds: HashSet<String> = stmt
        .query_map(params![pid], |r| r.get(0))
        .map_err(q)?
        .collect::<Result<_, _>>()
        .map_err(q)?;
    let list: Option<(i64, String)> = conn
        .query_row(
            "SELECT l.id, l.name FROM parameter_definition d \
             JOIN parameter_value_list l ON l.id = d.parameter_value_list_id \
               AND l.valid_to_commit IS NULL \
             WHERE d.cur_id = ?",
            params![pid],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()
        .map_err(q)?;
    for (v, _) in values {
        let Ok((kind, text)) = value_key(v) else {
            continue; // refused in `prepare_structural`
        };
        let label = value_label(kind, &text);
        if !kinds.contains(kind) {
            return Err(format!(
                "the {kind} value {label}: parameter {parameter:?} does not declare {kind} \
                 as a scalar type"
            ));
        }
        if let Some((lid, lname)) = &list {
            let column = match kind {
                "string" => "v_str",
                "bool" => "v_bool",
                _ => "v_int",
            };
            let member: i64 = match v {
                ScalarValue::Str(s) => member_count(conn, column, *lid, kind, s),
                ScalarValue::Bool(b) => member_count(conn, column, *lid, kind, b),
                ScalarValue::Int(i) => member_count(conn, column, *lid, kind, i),
                _ => Ok(0),
            }
            .map_err(q)?;
            if member == 0 {
                return Err(format!(
                    "the {kind} value {label} is not in the value list {lname:?} of parameter \
                     {parameter:?}"
                ));
            }
        }
    }
    Ok(())
}

/// The current members of list `lid` of kind `kind` whose `column` equals
/// `v`.
fn member_count<T: duckdb::ToSql>(
    conn: &Connection,
    column: &str,
    lid: i64,
    kind: &str,
    v: &T,
) -> Result<i64, duckdb::Error> {
    conn.query_row(
        &format!(
            "SELECT count(*) FROM list_value \
             WHERE cur_l = ? AND value_kind = ? AND {column} = ?"
        ),
        params![lid, kind, v],
        |r| r.get(0),
    )
}

/// A class whose rule [`rename_mapped_string`] remapped, and whether a
/// mapping of the new text already existed (then it was kept and the old
/// mapping only closed).
pub(crate) struct Remapped {
    pub(crate) class: String,
    pub(crate) collided: bool,
}

/// The rule side of a list-member rename (`rename_list_member`): every
/// current rule row that maps the string `from` and reads a parameter bound
/// to list `lid` (the class's own parameter or an element class's) is
/// closed and succeeded by a row mapping `to` (same direction, parameter
/// and dimension; version = the new key's next, as the writer above). A
/// row this commit wrote is removed instead of closed. If the class already
/// maps `to`, that mapping stays and the `from` row only closes. Returns
/// the classes touched, by name order.
pub(crate) fn rename_mapped_string(
    conn: &Connection,
    c: i64,
    lid: i64,
    from: &str,
    to: &str,
) -> Result<Vec<Remapped>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT r.entity_class_id, ec.name, r.direction, r.parameter_definition_id, \
                r.parameter_dimension, r.valid_from_commit \
         FROM direction_rule r \
         JOIN parameter_definition d ON d.id = r.parameter_definition_id \
           AND d.valid_to_commit IS NULL \
         JOIN entity_class ec ON ec.id = r.entity_class_id AND ec.valid_to_commit IS NULL \
         WHERE r.valid_to_commit IS NULL AND r.value_kind = 'string' AND r.value_text = ? \
           AND d.parameter_value_list_id = ? \
         ORDER BY ec.name",
    )?;
    type Row = (i64, String, String, i64, Option<i64>, i64);
    let found: Vec<Row> = stmt
        .query_map(params![from, lid], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let mut out = Vec::with_capacity(found.len());
    for (class_id, name, dir, pid, k, from_commit) in found {
        if from_commit == c {
            conn.execute(
                "DELETE FROM direction_rule WHERE entity_class_id = ? AND value_kind = 'string' \
                 AND value_text = ? AND valid_to_commit IS NULL",
                params![class_id, from],
            )?;
        } else {
            conn.execute(
                "UPDATE direction_rule SET valid_to_commit = ? WHERE entity_class_id = ? \
                 AND value_kind = 'string' AND value_text = ? AND valid_to_commit IS NULL",
                params![c, class_id, from],
            )?;
        }
        let collided: bool = conn.query_row(
            "SELECT count(*) > 0 FROM direction_rule WHERE entity_class_id = ? \
             AND value_kind = 'string' AND value_text = ? AND valid_to_commit IS NULL",
            params![class_id, to],
            |r| r.get(0),
        )?;
        if !collided {
            conn.execute(
                "INSERT INTO direction_rule (entity_class_id, value_kind, value_text, direction, \
                   parameter_definition_id, parameter_dimension, valid_from_commit, version) \
                 SELECT ?, 'string', ?, ?, ?, ?, ?, coalesce(max(version), 0) + 1 \
                 FROM direction_rule \
                 WHERE entity_class_id = ? AND value_kind = 'string' AND value_text = ?",
                params![class_id, to, dir, pid, k, c, class_id, to],
            )?;
        }
        out.push(Remapped {
            class: name,
            collided,
        });
    }
    Ok(out)
}
