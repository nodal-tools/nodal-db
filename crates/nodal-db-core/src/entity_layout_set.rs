//! The set path of `SetEntityLayout` (REQ R8): a run of at least
//! [`LAYOUT_SET_MIN`] consecutive `SetEntityLayout` items of a call is
//! applied as one batch, with a constant number of statements per run, as
//! `entity_rename_set` does for renames. A user moving a selection of ~1000
//! entities saves them in one call; item by item that took 2.4 s (no
//! earlier rows) and 3.8 s (10 earlier versions per row) on a 10^4-entity
//! file in a release build, against a bound of 1 s.
//!
//! 1. The classes resolve once per distinct fold, and one statement reads
//!    the current entity of every `(class, name)` of the run. If any item
//!    does not resolve, the whole run goes through the per-item path
//!    instead, so its error (and the "renamed to" note) is the per-item
//!    one, for the same item.
//! 2. One statement reads each resolved entity's current layout row and the
//!    highest version of its closed rows.
//! 3. The items are simulated in order in Rust against that state with the
//!    per-item path's rules (`entity_position::apply_set_entity_layout`):
//!    effects, versions, the same-commit guard (a row of this commit is
//!    edited in place or removed); name folds, touches and outcomes follow
//!    each item.
//! 4. At most one set close, one delete, one in-place update and one insert
//!    write the result. The table equals the per-item path's.

use std::collections::HashMap;

use duckdb::types::Value;
use duckdb::{params, Connection};

use crate::api::find_entity_class;
use crate::entity_tuple::TupleIndex;
use crate::error::DbError;
use crate::structural::{apply_structural, CallRenames, CallTouches};
use crate::text::NameFolds;
use crate::types::{
    fold, StructuralChange, StructuralEffect, StructuralKind, StructuralOutcome, WriteReport,
};

/// From this many consecutive `SetEntityLayout` items on, a run takes the
/// set path. Item by item costs ~2–4 ms per item; the run costs a handful
/// of statements, so the two cross well below this.
pub const LAYOUT_SET_MIN: usize = 20;

/// The number of consecutive `SetEntityLayout` items from the start of
/// `changes`.
pub(crate) fn layout_run_len(changes: &[StructuralChange]) -> usize {
    changes
        .iter()
        .take_while(|c| matches!(c, StructuralChange::SetEntityLayout { .. }))
        .count()
}

/// Should the run at the start of `changes` take the set path?
pub(crate) fn takes_set_path(changes: &[StructuralChange]) -> bool {
    test_hooks::set_path_enabled() && layout_run_len(changes) >= LAYOUT_SET_MIN
}

/// A current layout row.
#[derive(Clone, Copy, Debug)]
struct Cur {
    x: f64,
    y: f64,
    version: i64,
    valid_from: i64,
}

/// One entity's layout rows as the run sees them.
#[derive(Debug, Default)]
struct State {
    /// The current row now, and whether it is the row current before the
    /// run, `pre` (else a row the run inserts).
    cur: Option<Cur>,
    cur_is_pre: bool,
    /// `pre` (older than this commit) was closed at this commit.
    pre_closed: bool,
    /// `pre` (of this commit) was removed.
    pre_removed: bool,
    /// `pre` (of this commit) was edited in place.
    pre_edited: bool,
    /// The highest version of the entity's closed rows (0: none).
    max_closed: i64,
}

impl State {
    /// One item, with `apply_set_entity_layout`'s rules: its effect.
    fn apply(&mut self, c: i64, position: Option<(f64, f64)>) -> StructuralEffect {
        let position = position.map(|(x, y)| (x + 0.0, y + 0.0));
        match (position, self.cur) {
            (None, None) => StructuralEffect::NoOp,
            (Some(p), Some(r)) if p == (r.x, r.y) => StructuralEffect::NoOp,
            (None, Some(r)) => {
                self.close_or_remove(c, r);
                self.cur = None;
                self.cur_is_pre = false;
                StructuralEffect::Cleared
            }
            (Some((x, y)), Some(r)) => {
                if r.valid_from == c {
                    self.cur = Some(Cur { x, y, ..r });
                    if self.cur_is_pre {
                        self.pre_edited = true;
                    }
                } else {
                    self.close_or_remove(c, r);
                    self.cur = Some(Cur {
                        x,
                        y,
                        version: r.version + 1,
                        valid_from: c,
                    });
                    self.cur_is_pre = false;
                }
                StructuralEffect::Updated
            }
            (Some((x, y)), None) => {
                self.cur = Some(Cur {
                    x,
                    y,
                    version: self.max_closed + 1,
                    valid_from: c,
                });
                self.cur_is_pre = false;
                StructuralEffect::Created
            }
        }
    }

    /// `close_or_remove` of the current row `r`: a row older than this
    /// commit closes (and counts among the closed versions); a row of this
    /// commit is removed.
    fn close_or_remove(&mut self, c: i64, r: Cur) {
        if r.valid_from == c {
            if self.cur_is_pre {
                self.pre_removed = true;
            }
        } else {
            self.pre_closed = true;
            self.max_closed = self.max_closed.max(r.version);
        }
    }
}

/// One item of the run: class, entity, position.
type Item<'a> = (&'a str, &'a str, Option<(f64, f64)>);

/// Apply the run of `SetEntityLayout` items `run` (the call's items
/// `first..first + run.len()`) as one batch.
#[allow(clippy::too_many_arguments)]
pub(crate) fn apply_layout_run(
    conn: &Connection,
    c: i64,
    first: usize,
    run: &[StructuralChange],
    report: &mut WriteReport,
    folds: &mut NameFolds,
    calls: &mut CallRenames,
    touches: &mut CallTouches,
    tuples: &mut TupleIndex<'_>,
) -> Result<(), DbError> {
    let items: Vec<Item<'_>> = run
        .iter()
        .map(|ch| match ch {
            StructuralChange::SetEntityLayout {
                class,
                entity,
                position,
            } => (class.as_str(), entity.as_str(), *position),
            _ => unreachable!("a layout run holds SetEntityLayout items only"),
        })
        .collect();

    // 1. Classes once per distinct fold, then every (class, name) at once.
    let mut classes: HashMap<String, Option<(i64, String)>> = HashMap::new();
    for (class, ..) in &items {
        let k = fold(class);
        if let std::collections::hash_map::Entry::Vacant(v) = classes.entry(k) {
            test_hooks::count();
            v.insert(find_entity_class(conn, class)?.map(|f| (f.id, f.name)));
        }
    }
    let mut keys: Vec<(i64, &str)> = Vec::with_capacity(items.len());
    for (class, entity, _) in &items {
        match &classes[&fold(class)] {
            Some((cid, _)) => keys.push((*cid, entity)),
            None => return per_item(conn, c, first, run, report, folds, calls, touches, tuples),
        }
    }
    // (class id, lower(name)) -> (entity id, stored name).
    let mut entities: HashMap<(i64, String), (i64, String)> = HashMap::new();
    {
        test_hooks::count();
        let cids = Value::List(keys.iter().map(|(c, _)| Value::BigInt(*c)).collect());
        let names = Value::List(
            keys.iter()
                .map(|(_, n)| Value::Text(n.to_string()))
                .collect(),
        );
        let mut stmt = conn.prepare_cached(ENTITY_SQL)?;
        let rows = stmt.query_map(params![cids, names], |r| {
            Ok((
                (r.get::<_, i64>(0)?, r.get::<_, String>(1)?),
                (r.get::<_, i64>(2)?, r.get::<_, String>(3)?),
            ))
        })?;
        for row in rows {
            let (k, v) = row?;
            entities.insert(k, v);
        }
    }
    let mut ids: Vec<i64> = Vec::with_capacity(items.len());
    for (cid, entity) in &keys {
        match entities.get(&(*cid, fold(entity))) {
            Some((id, _)) => ids.push(*id),
            None => return per_item(conn, c, first, run, report, folds, calls, touches, tuples),
        }
    }

    // 2. The layout rows of those entities.
    let mut state: HashMap<i64, State> = HashMap::new();
    {
        test_hooks::count();
        let list = Value::List(ids.iter().map(|id| Value::BigInt(*id)).collect());
        let mut stmt = conn.prepare_cached(LAYOUT_SQL)?;
        let rows = stmt.query_map(params![list], |r| {
            let pre = match r.get::<_, Option<i64>>(4)? {
                Some(version) => Some(Cur {
                    x: r.get(2)?,
                    y: r.get(3)?,
                    version,
                    valid_from: r.get(5)?,
                }),
                None => None,
            };
            Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?, pre))
        })?;
        for row in rows {
            let (id, max_closed, pre) = row?;
            state.insert(
                id,
                State {
                    cur: pre,
                    cur_is_pre: pre.is_some(),
                    max_closed,
                    ..State::default()
                },
            );
        }
    }

    // 3. The items, in order.
    for (k, ((class, entity, position), id)) in items.iter().zip(&ids).enumerate() {
        let (cid, stored_class) = classes[&fold(class)].clone().expect("resolved above");
        folds.note("entity_class", class, &stored_class, cid);
        let stored = &entities[&(cid, fold(entity))].1;
        folds.note("entity", entity, stored, *id);
        let effect = state.entry(*id).or_default().apply(c, *position);
        touches.note(conn, &run[k], *id)?;
        touches.note_row_refs(conn, &run[k], *id, effect)?;
        report.structural.push(StructuralOutcome {
            change_index: first + k,
            kind: StructuralKind::Layout,
            id: *id,
            effect,
        });
    }

    write_run(conn, c, &ids, &state)
}

/// The per-item path for the whole run (a name did not resolve: its error
/// is the per-item one).
#[allow(clippy::too_many_arguments)]
fn per_item(
    conn: &Connection,
    c: i64,
    first: usize,
    run: &[StructuralChange],
    report: &mut WriteReport,
    folds: &mut NameFolds,
    calls: &mut CallRenames,
    touches: &mut CallTouches,
    tuples: &mut TupleIndex<'_>,
) -> Result<(), DbError> {
    for (k, ch) in run.iter().enumerate() {
        apply_structural(
            conn,
            c,
            first + k,
            ch,
            report,
            folds,
            calls,
            touches,
            tuples,
        )?;
    }
    Ok(())
}

/// The run's writes.
fn write_run(
    conn: &Connection,
    c: i64,
    ids: &[i64],
    state: &HashMap<i64, State>,
) -> Result<(), DbError> {
    // Each entity once, in first-item order.
    let mut seen = std::collections::HashSet::new();
    let ids: Vec<i64> = ids.iter().copied().filter(|id| seen.insert(*id)).collect();
    let pick = |f: &dyn Fn(&State) -> bool| -> Vec<i64> {
        ids.iter().copied().filter(|id| f(&state[id])).collect()
    };
    let big = |v: &[i64]| Value::List(v.iter().map(|x| Value::BigInt(*x)).collect());
    let closed = pick(&|s| s.pre_closed);
    if !closed.is_empty() {
        test_hooks::count();
        let n = conn.execute(
            "UPDATE entity_layout SET valid_to_commit = ?1 \
             WHERE entity_id IN (SELECT unnest(?2::BIGINT[])) \
               AND valid_from_commit < ?1 AND valid_to_commit IS NULL",
            params![c, big(&closed)],
        )?;
        check(n, closed.len(), "close")?;
    }
    let removed = pick(&|s| s.pre_removed);
    if !removed.is_empty() {
        test_hooks::count();
        let n = conn.execute(
            "DELETE FROM entity_layout \
             WHERE entity_id IN (SELECT unnest(?2::BIGINT[])) \
               AND valid_from_commit = ?1 AND valid_to_commit IS NULL",
            params![c, big(&removed)],
        )?;
        check(n, removed.len(), "remove")?;
    }
    let edited = pick(&|s| s.pre_edited && s.cur_is_pre);
    if !edited.is_empty() {
        test_hooks::count();
        let cur = |id: &i64| state[id].cur.expect("an edited row is current");
        let n = conn.execute(
            "UPDATE entity_layout SET graph_x = k.x, graph_y = k.y \
             FROM (SELECT unnest(?2::BIGINT[]) AS id, unnest(?3::DOUBLE[]) AS x, \
                          unnest(?4::DOUBLE[]) AS y) k \
             WHERE entity_layout.entity_id = k.id AND entity_layout.valid_from_commit = ?1 \
               AND entity_layout.valid_to_commit IS NULL",
            params![
                c,
                big(&edited),
                Value::List(edited.iter().map(|id| Value::Double(cur(id).x)).collect()),
                Value::List(edited.iter().map(|id| Value::Double(cur(id).y)).collect()),
            ],
        )?;
        check(n, edited.len(), "edit")?;
    }
    let inserted = pick(&|s| s.cur.is_some() && !s.cur_is_pre);
    if !inserted.is_empty() {
        test_hooks::count();
        let cur = |id: &i64| state[id].cur.expect("an inserted row is current");
        conn.execute(
            "INSERT INTO entity_layout \
               (entity_id, graph_x, graph_y, valid_from_commit, version) \
             SELECT unnest(?2::BIGINT[]), unnest(?3::DOUBLE[]), unnest(?4::DOUBLE[]), ?1, \
                    unnest(?5::INTEGER[])",
            params![
                c,
                big(&inserted),
                Value::List(inserted.iter().map(|id| Value::Double(cur(id).x)).collect()),
                Value::List(inserted.iter().map(|id| Value::Double(cur(id).y)).collect()),
                Value::List(
                    inserted
                        .iter()
                        .map(|id| Value::BigInt(cur(id).version))
                        .collect()
                ),
            ],
        )?;
    }
    Ok(())
}

fn check(n: usize, expected: usize, what: &str) -> Result<(), DbError> {
    if n == expected {
        Ok(())
    } else {
        Err(DbError::Internal(format!(
            "entity layout run: expected to {what} {expected} rows, did {n}"
        )))
    }
}

/// The run's entities (`?1` class ids, `?2` names, zipped): per key a
/// current entity holds, the class id, the name's DuckDB `lower()` fold
/// (equal to `types::fold`, engine rule 8), the entity id and its stored
/// name. One scan of `entity`.
const ENTITY_SQL: &str = "WITH z AS (SELECT unnest(?1::BIGINT[]) AS cid, \
                                   unnest(?2::VARCHAR[]) AS n), \
          k AS (SELECT DISTINCT cid, lower(n) AS n FROM z) \
     SELECT k.cid, k.n, e.id, e.name \
     FROM k JOIN entity e ON e.entity_class_id = k.cid AND e.valid_to_commit IS NULL \
      AND lower(e.name) = k.n";

/// The layout rows of the run's entities (`?1` ids): per entity with any
/// row, the highest closed version (0: none) and the current row's x, y,
/// version and valid_from (NULL: none). One scan of `entity_layout`.
const LAYOUT_SQL: &str = "SELECT entity_id, \
            coalesce(max(version) FILTER (WHERE valid_to_commit IS NOT NULL), 0), \
            any_value(graph_x) FILTER (WHERE valid_to_commit IS NULL), \
            any_value(graph_y) FILTER (WHERE valid_to_commit IS NULL), \
            any_value(version) FILTER (WHERE valid_to_commit IS NULL), \
            any_value(valid_from_commit) FILTER (WHERE valid_to_commit IS NULL) \
     FROM entity_layout \
     WHERE entity_id IN (SELECT unnest(?1::BIGINT[])) \
     GROUP BY entity_id";

/// Test hooks: the run path's statement count, and a switch to the per-item
/// path (the reference arm of the equivalence test).
#[doc(hidden)]
pub mod test_hooks {
    #[cfg(debug_assertions)]
    thread_local! {
        static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
        static ENABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(true) };
    }

    pub(crate) fn count() {
        #[cfg(debug_assertions)]
        STATEMENTS.with(|c| c.set(c.get() + 1));
    }

    /// Statements the set path ran on this thread so far.
    #[cfg(debug_assertions)]
    pub fn statements() -> u64 {
        STATEMENTS.with(|c| c.get())
    }

    /// Run `f` with the set path off (every layout item per item).
    #[cfg(debug_assertions)]
    pub fn without_set_path<R>(f: impl FnOnce() -> R) -> R {
        ENABLED.with(|c| c.set(false));
        let out = f();
        ENABLED.with(|c| c.set(true));
        out
    }

    pub(crate) fn set_path_enabled() -> bool {
        #[cfg(debug_assertions)]
        {
            ENABLED.with(|c| c.get())
        }
        #[cfg(not(debug_assertions))]
        {
            true
        }
    }
}
