//! The writers of an entity's geographic location (`entity_location`) and
//! graph-layout position (`entity_layout`): the appliers of
//! [`StructuralChange::SetEntityLocation`] and
//! [`StructuralChange::SetEntityLayout`], the one writer site of each table
//! (the structural channel and the own-commit verbs both go through them).
//!
//! Both rows are versioned per entity: a change closes the current row and
//! inserts a successor (version + 1); a row this commit wrote is edited in
//! place, or removed when the change clears it (the same-commit guard of
//! `structural.rs`). Equal content is a `NoOp`. Names resolve strictly.
//!
//! [`StructuralChange::SetEntityLocation`]: crate::types::StructuralChange::SetEntityLocation
//! [`StructuralChange::SetEntityLayout`]: crate::types::StructuralChange::SetEntityLayout

use duckdb::{params, Connection, OptionalExt};

use crate::api::{find_entity, find_entity_class};
use crate::error::DbError;
use crate::text::NameFolds;
use crate::types::{Patch, StructuralEffect};

const LOCATION_OP: &str = "set_entity_location";
const LAYOUT_OP: &str = "set_entity_layout";

/// `v` with -0.0 as 0.0 (IEEE: -0.0 + 0.0 = +0.0; every other value is
/// unchanged).
fn unsigned_zero(v: f64) -> f64 {
    v + 0.0
}

fn require_finite(op: &str, class: &str, entity: &str, what: &str, v: f64) -> Result<(), DbError> {
    if v.is_finite() {
        Ok(())
    } else {
        Err(DbError::Api(format!(
            "{op}: {class}:{entity}: {what} must be a finite number, got {v}"
        )))
    }
}

fn pair_error(class: &str, entity: &str) -> DbError {
    DbError::Api(format!(
        "{LOCATION_OP}: {class}:{entity}: lat and lon must be set together (both or neither)"
    ))
}

fn alt_error(class: &str, entity: &str) -> DbError {
    DbError::Api(format!(
        "{LOCATION_OP}: {class}:{entity}: alt needs lat and lon"
    ))
}

/// The checks of a location change that need no database (run in
/// `prepare_structural`): every number set is finite, `lat` in [-90, 90],
/// `lon` in [-180, 180]; a patch that sets one of `lat` / `lon` and clears
/// the other, or sets `alt` and clears either, can never be valid.
pub(crate) fn validate_location(
    class: &str,
    entity: &str,
    lat: &Patch<f64>,
    lon: &Patch<f64>,
    alt: &Patch<f64>,
) -> Result<(), DbError> {
    for (what, p) in [("lat", lat), ("lon", lon), ("alt", alt)] {
        if let Some(&v) = p.set_value() {
            require_finite(LOCATION_OP, class, entity, what, v)?;
        }
    }
    for (what, p, bound) in [("lat", lat, 90.0), ("lon", lon, 180.0)] {
        if let Some(&v) = p.set_value() {
            if !(-bound..=bound).contains(&v) {
                return Err(DbError::Api(format!(
                    "{LOCATION_OP}: {class}:{entity}: {what} {v} is outside [-{bound}, {bound}]"
                )));
            }
        }
    }
    let (set, clear) = (
        |p: &Patch<f64>| matches!(p, Patch::Set(_)),
        |p: &Patch<f64>| matches!(p, Patch::Clear),
    );
    if (set(lat) && clear(lon)) || (clear(lat) && set(lon)) {
        return Err(pair_error(class, entity));
    }
    if set(alt) && (clear(lat) || clear(lon)) {
        return Err(alt_error(class, entity));
    }
    Ok(())
}

/// The check of a layout change that needs no database: both numbers
/// finite.
pub(crate) fn validate_layout(
    class: &str,
    entity: &str,
    position: Option<(f64, f64)>,
) -> Result<(), DbError> {
    if let Some((x, y)) = position {
        require_finite(LAYOUT_OP, class, entity, "graph_x", x)?;
        require_finite(LAYOUT_OP, class, entity, "graph_y", y)?;
    }
    Ok(())
}

/// The entity `class`:`entity`, strictly (a miss is an error naming it).
pub(crate) fn resolve_entity(
    conn: &Connection,
    op: &str,
    class: &str,
    entity: &str,
    folds: &mut NameFolds,
) -> Result<i64, DbError> {
    let cid = find_entity_class(conn, class)?
        .ok_or_else(|| DbError::Api(format!("{op}: class {class:?} not found")))?
        .noted(folds, "entity_class", class);
    Ok(find_entity(conn, cid, entity)?
        .ok_or_else(|| DbError::Api(format!("{op}: entity {class}:{entity} not found")))?
        .noted(folds, "entity", entity))
}

/// The four fields of a location row.
#[derive(Clone, Debug, PartialEq)]
struct Location {
    lat: Option<f64>,
    lon: Option<f64>,
    alt: Option<f64>,
    shape: Option<String>,
}

impl Location {
    fn is_empty(&self) -> bool {
        self.lat.is_none() && self.lon.is_none() && self.alt.is_none() && self.shape.is_none()
    }
}

/// Apply one [`crate::types::StructuralChange::SetEntityLocation`]: the
/// entity id and the effect.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_set_entity_location(
    conn: &Connection,
    c: i64,
    class: &str,
    entity: &str,
    lat: &Patch<f64>,
    lon: &Patch<f64>,
    alt: &Patch<f64>,
    shape: &Patch<String>,
    folds: &mut NameFolds,
) -> Result<(i64, StructuralEffect), DbError> {
    let entity_id = resolve_entity(conn, LOCATION_OP, class, entity, folds)?;
    // (row, version, valid_from) of the current row.
    let current: Option<(Location, i64, i64)> = conn
        .query_row(
            "SELECT lat, lon, alt, shape, version, valid_from_commit \
             FROM entity_location WHERE cur_e = ?",
            params![entity_id],
            |r| {
                Ok((
                    Location {
                        lat: r.get(0)?,
                        lon: r.get(1)?,
                        alt: r.get(2)?,
                        shape: r.get(3)?,
                    },
                    r.get(4)?,
                    r.get(5)?,
                ))
            },
        )
        .optional()?;
    let old = current.as_ref().map(|(l, _, _)| l);
    let num = |p: &Patch<f64>, cur: Option<f64>| p.clone().apply(cur).map(unsigned_zero);
    let new = Location {
        lat: num(lat, old.and_then(|l| l.lat)),
        lon: num(lon, old.and_then(|l| l.lon)),
        alt: num(alt, old.and_then(|l| l.alt)),
        shape: shape.clone().apply(old.and_then(|l| l.shape.clone())),
    };
    if new.lat.is_some() != new.lon.is_some() {
        return Err(pair_error(class, entity));
    }
    if new.alt.is_some() && new.lat.is_none() {
        return Err(alt_error(class, entity));
    }
    let effect = match current {
        None if new.is_empty() => StructuralEffect::NoOp,
        None => {
            insert_location_row(conn, c, entity_id, &new, None)?;
            StructuralEffect::Created
        }
        Some((cur, _, _)) if cur == new => StructuralEffect::NoOp,
        Some((_, version, vf)) => {
            if new.is_empty() {
                close_or_remove(conn, "entity_location", entity_id, vf, c)?;
                StructuralEffect::Cleared
            } else {
                if vf == c {
                    conn.execute(
                        "UPDATE entity_location SET lat = ?, lon = ?, alt = ?, shape = ? \
                         WHERE cur_e = ? AND valid_from_commit = ?",
                        params![
                            new.lat,
                            new.lon,
                            new.alt,
                            new.shape.as_deref(),
                            entity_id,
                            c
                        ],
                    )?;
                } else {
                    close_or_remove(conn, "entity_location", entity_id, vf, c)?;
                    insert_location_row(conn, c, entity_id, &new, Some(version + 1))?;
                }
                StructuralEffect::Updated
            }
        }
    };
    Ok((entity_id, effect))
}

/// Insert a current location row: `version`, or (`None`) the next
/// version after the entity's closed rows.
fn insert_location_row(
    conn: &Connection,
    c: i64,
    entity_id: i64,
    l: &Location,
    version: Option<i64>,
) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO entity_location \
           (entity_id, lat, lon, alt, shape, valid_from_commit, version) \
         SELECT ?, ?, ?, ?, ?, ?, coalesce(?, (SELECT coalesce(max(version), 0) + 1 \
                                               FROM entity_location WHERE entity_id = ?))",
        params![
            entity_id,
            l.lat,
            l.lon,
            l.alt,
            l.shape.as_deref(),
            c,
            version,
            entity_id
        ],
    )?;
    Ok(())
}

/// Close the current row of `entity_id` in `table` at `c`, or remove it
/// when this commit wrote it (`valid_from == c`).
fn close_or_remove(
    conn: &Connection,
    table: &str,
    entity_id: i64,
    valid_from: i64,
    c: i64,
) -> Result<(), DbError> {
    if valid_from == c {
        conn.execute(
            &format!("DELETE FROM {table} WHERE cur_e = ? AND valid_from_commit = ?"),
            params![entity_id, c],
        )?;
    } else {
        conn.execute(
            &format!(
                "UPDATE {table} SET valid_to_commit = ? WHERE cur_e = ? AND valid_from_commit < ?"
            ),
            params![c, entity_id, c],
        )?;
    }
    Ok(())
}

/// Apply one [`crate::types::StructuralChange::SetEntityLayout`]: the
/// entity id and the effect.
pub(crate) fn apply_set_entity_layout(
    conn: &Connection,
    c: i64,
    class: &str,
    entity: &str,
    position: Option<(f64, f64)>,
    folds: &mut NameFolds,
) -> Result<(i64, StructuralEffect), DbError> {
    let entity_id = resolve_entity(conn, LAYOUT_OP, class, entity, folds)?;
    let position = position.map(|(x, y)| (unsigned_zero(x), unsigned_zero(y)));
    // ((x, y), version, valid_from) of the current row.
    let current: Option<((f64, f64), i64, i64)> = conn
        .query_row(
            "SELECT graph_x, graph_y, version, valid_from_commit \
             FROM entity_layout WHERE cur_e = ?",
            params![entity_id],
            |r| Ok(((r.get(0)?, r.get(1)?), r.get(2)?, r.get(3)?)),
        )
        .optional()?;
    let effect = match (position, current) {
        (None, None) => StructuralEffect::NoOp,
        (Some(p), Some((cur, _, _))) if p == cur => StructuralEffect::NoOp,
        (None, Some((_, _, vf))) => {
            close_or_remove(conn, "entity_layout", entity_id, vf, c)?;
            StructuralEffect::Cleared
        }
        (Some((x, y)), Some((_, version, vf))) => {
            if vf == c {
                conn.execute(
                    "UPDATE entity_layout SET graph_x = ?, graph_y = ? \
                     WHERE cur_e = ? AND valid_from_commit = ?",
                    params![x, y, entity_id, c],
                )?;
            } else {
                close_or_remove(conn, "entity_layout", entity_id, vf, c)?;
                insert_layout_row(conn, c, entity_id, x, y, Some(version + 1))?;
            }
            StructuralEffect::Updated
        }
        (Some((x, y)), None) => {
            insert_layout_row(conn, c, entity_id, x, y, None)?;
            StructuralEffect::Created
        }
    };
    Ok((entity_id, effect))
}

/// Insert a current layout row: `version`, or (`None`) the next version
/// after the entity's closed rows.
fn insert_layout_row(
    conn: &Connection,
    c: i64,
    entity_id: i64,
    x: f64,
    y: f64,
    version: Option<i64>,
) -> Result<(), DbError> {
    match version {
        Some(v) => conn.execute(
            "INSERT INTO entity_layout \
               (entity_id, graph_x, graph_y, valid_from_commit, version) \
             VALUES (?, ?, ?, ?, ?)",
            params![entity_id, x, y, c, v],
        )?,
        None => conn.execute(
            "INSERT INTO entity_layout \
               (entity_id, graph_x, graph_y, valid_from_commit, version) \
             SELECT ?, ?, ?, ?, coalesce(max(version), 0) + 1 \
             FROM entity_layout WHERE entity_id = ?",
            params![entity_id, x, y, c, entity_id],
        )?,
    };
    Ok(())
}
