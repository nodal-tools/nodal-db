//! Relevance rules (`specs/membership_roles_2026-12-20.md` §5).
//!
//! A rule on class K says: an entity of K is valid iff its elements at the
//! rule's positions P are the elements at the target positions Q of some
//! current entity of one of the rule's source classes. A rule is the
//! current `relevance_rule` rows of one (K, P), one row per source; several
//! rules of one class must all hold, the sources of one rule are OR'ed.
//!
//! - **Static checks** (`static_check`): one pure function over class
//!   shapes, used by the structural `apply_set_relevance_rule` (shapes
//!   read from the database) and the template loader (shapes declared by the
//!   template), so the two cannot drift.
//! - **Writes**: `write_rule` is the one writer of `relevance_rule` rows
//!   (the structural item, the verb and the template apply); class deletes
//!   and purges close rows through the object-delete leg registry.
//! - **The data check** (`check`) runs once at the end of every save that
//!   can change entities (`api::commit` after the purges, when the save has
//!   structural items, object deletes or purges; `ensure_entity`; the
//!   template apply and its declarative migration steps). It reads the
//!   rules first: a file without rules pays that one statement. Otherwise
//!   it finds what this commit touched from the rows themselves (rules
//!   whose rows changed at this commit, entities created or closed at it),
//!   so every path gets the same check with no bookkeeping, and runs one
//!   anti-join per affected rule.
//! - **Sources at the end of a save**: a current source row supports; a
//!   row closed at the commit because its class closed (a class delete,
//!   purge or template `drop_class`) supports nothing, but the closure of
//!   its entities still counts as closed support, so the rule keeps its
//!   protection for that save (SPEC §5.3), whether it had one source or
//!   several; a row dropped from the rule at the commit (its class still
//!   current) is a rule change, never closed support.

use std::collections::{BTreeMap, HashMap, HashSet};

use duckdb::{params, Connection};

use crate::api::find_entity_class;
use crate::error::DbError;
use crate::text::NameFolds;
use crate::types::{fold, RelevanceSource, RelevanceViolation, StructuralEffect, ViolationCause};

// ---------------------------------------------------------------------------
// Positions
// ---------------------------------------------------------------------------

/// The stored text of a position list: `2,3`.
pub(crate) fn positions_text(p: &[u32]) -> String {
    p.iter().map(u32::to_string).collect::<Vec<_>>().join(",")
}

/// A stored position list back (`2,3` → `[2, 3]`); a malformed entry (a
/// raw-SQL row) becomes 0, which matches no position.
pub(crate) fn parse_positions(s: &str) -> Vec<u32> {
    s.split(',')
        .map(|x| x.trim().parse().unwrap_or(0))
        .collect()
}

/// A position list for messages: `(2, 3)`.
pub(crate) fn positions_label(p: &[u32]) -> String {
    format!(
        "({})",
        p.iter().map(u32::to_string).collect::<Vec<_>>().join(", ")
    )
}

// ---------------------------------------------------------------------------
// Static checks (§5.2) — one pure function for every path
// ---------------------------------------------------------------------------

/// One dimension's type, as the static check compares them.
#[derive(Clone, Debug)]
pub(crate) enum DimDesc {
    /// A class: its folded name and its name for messages.
    Class { fold: String, label: String },
    /// A class set: its name for messages and its members' folded names.
    Set {
        label: String,
        members: HashSet<String>,
    },
}

impl DimDesc {
    fn label(&self) -> &str {
        match self {
            DimDesc::Class { label, .. } | DimDesc::Set { label, .. } => label,
        }
    }

    /// Can an element at a dimension of this type equal one at `other`?
    fn compatible(&self, other: &DimDesc) -> bool {
        match (self, other) {
            (DimDesc::Class { fold: a, .. }, DimDesc::Class { fold: b, .. }) => a == b,
            (DimDesc::Class { fold, .. }, DimDesc::Set { members, .. })
            | (DimDesc::Set { members, .. }, DimDesc::Class { fold, .. }) => members.contains(fold),
            (DimDesc::Set { members: a, .. }, DimDesc::Set { members: b, .. }) => !a.is_disjoint(b),
        }
    }
}

/// A class as the static check sees it: its name and dimension types.
#[derive(Clone, Debug)]
pub(crate) struct ClassDesc {
    pub(crate) name: String,
    pub(crate) dims: Vec<DimDesc>,
}

/// A rule in canonical form: P ascending, each source's Q permuted with it,
/// the sources in the caller's order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Canonical {
    pub(crate) positions: Vec<u32>,
    pub(crate) sources: Vec<Vec<u32>>,
}

/// Sort `p` ascending and permute every `q` with it (a `q` of another
/// length is returned as is; the check refuses it).
pub(crate) fn canonical(p: &[u32], qs: &[&[u32]]) -> Canonical {
    let mut order: Vec<usize> = (0..p.len()).collect();
    order.sort_by_key(|&i| p[i]);
    Canonical {
        positions: order.iter().map(|&i| p[i]).collect(),
        sources: qs
            .iter()
            .map(|q| {
                if q.len() == p.len() {
                    order.iter().map(|&i| q[i]).collect()
                } else {
                    q.to_vec()
                }
            })
            .collect(),
    }
}

/// The static checks of a rule on `k` over `positions` with `within`
/// (class, positions as written): positions in range, distinct, at least
/// one; each source another class with as many positions, in range and
/// distinct; no source twice (in canonical form); every position pair of
/// compatible types. Returns the canonical form, or the first refusal.
pub(crate) fn static_check(
    k: &ClassDesc,
    positions: &[u32],
    within: &[(&ClassDesc, &[u32])],
) -> Result<Canonical, String> {
    let qs: Vec<&[u32]> = within.iter().map(|(_, q)| *q).collect();
    let canon = canonical(positions, &qs);
    let head = format!(
        "relevance rule on {} {}",
        k.name,
        positions_label(&canon.positions)
    );
    if positions.is_empty() {
        return Err(format!("{head}: needs at least one position"));
    }
    let in_range = |c: &ClassDesc, p: u32| p >= 1 && (p as usize) <= c.dims.len();
    let mut seen = HashSet::new();
    for &p in positions {
        if !in_range(k, p) {
            return Err(format!(
                "{head}: position {p} is out of range (class {} has {} dimension(s))",
                k.name,
                k.dims.len()
            ));
        }
        if !seen.insert(p) {
            return Err(format!("{head}: repeats position {p}"));
        }
    }
    let mut sources_seen: HashSet<(String, Vec<u32>)> = HashSet::new();
    for ((c, q), cq) in within.iter().zip(&canon.sources) {
        if fold(&c.name) == fold(&k.name) {
            return Err(format!("{head}: {} cannot be its own source", k.name));
        }
        if q.len() != positions.len() {
            return Err(format!(
                "{head}: source {} has {} position(s); the rule has {}",
                c.name,
                q.len(),
                positions.len()
            ));
        }
        let mut seen = HashSet::new();
        for &qp in q.iter() {
            if !in_range(c, qp) {
                return Err(format!(
                    "{head}: source {} position {qp} is out of range ({} has {} dimension(s))",
                    c.name,
                    c.name,
                    c.dims.len()
                ));
            }
            if !seen.insert(qp) {
                return Err(format!("{head}: source {} repeats position {qp}", c.name));
            }
        }
        if !sources_seen.insert((fold(&c.name), cq.clone())) {
            return Err(format!(
                "{head}: lists the source {} {} twice",
                c.name,
                positions_label(cq)
            ));
        }
        for (&p, &qp) in canon.positions.iter().zip(cq) {
            let a = &k.dims[p as usize - 1];
            let b = &c.dims[qp as usize - 1];
            if !a.compatible(b) {
                return Err(format!(
                    "{head}: position {p} ({}) can never equal {} position {qp} ({})",
                    a.label(),
                    c.name,
                    b.label()
                ));
            }
        }
    }
    Ok(canon)
}

/// Class `cid`'s shape from the database: its current name and dimension
/// types (class sets with their current members).
pub(crate) fn class_desc(conn: &Connection, cid: i64) -> Result<ClassDesc, DbError> {
    let name: String = conn.query_row(
        "SELECT name FROM entity_class WHERE cur_id = ?",
        params![cid],
        |r| r.get(0),
    )?;
    let mut stmt = conn.prepare(
        "SELECT dc.name, cs.id, cs.name \
         FROM entity_class_dimension d \
         LEFT JOIN entity_class dc ON dc.id = d.dimension_class_id AND dc.valid_to_commit IS NULL \
         LEFT JOIN class_set cs ON cs.id = d.dimension_class_set_id AND cs.valid_to_commit IS NULL \
         WHERE d.cur_c = ? ORDER BY d.cur_p",
    )?;
    let rows: Vec<(Option<String>, Option<i64>, Option<String>)> = stmt
        .query_map(params![cid], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let mut dims = Vec::with_capacity(rows.len());
    for (cname, sid, sname) in rows {
        dims.push(match (cname, sid, sname) {
            (Some(n), _, _) => DimDesc::Class {
                fold: fold(&n),
                label: n,
            },
            (None, Some(sid), Some(sname)) => {
                let mut m = conn.prepare(
                    "SELECT c.name FROM class_set_member m \
                     JOIN entity_class c ON c.id = m.member_class_id AND c.valid_to_commit IS NULL \
                     WHERE m.class_set_id = ? AND m.valid_to_commit IS NULL",
                )?;
                let members = m
                    .query_map(params![sid], |r| r.get::<_, String>(0))?
                    .map(|n| n.map(|n| fold(&n)))
                    .collect::<Result<_, _>>()?;
                DimDesc::Set {
                    label: sname,
                    members,
                }
            }
            // A dangling dimension (raw SQL): an empty set matches nothing.
            _ => DimDesc::Set {
                label: "?".into(),
                members: HashSet::new(),
            },
        });
    }
    Ok(ClassDesc { name, dims })
}

// ---------------------------------------------------------------------------
// Writes
// ---------------------------------------------------------------------------

/// The one applier of [`crate::types::StructuralChange::SetRelevanceRule`]
/// (the structural item and the verb): resolve the classes, check the rule
/// statically, write it. Returns the ruled class's id, the effect and the
/// source class ids. The rows it closes are added to `drops`.
pub(crate) fn apply_set_relevance_rule(
    conn: &Connection,
    c: i64,
    class: &str,
    positions: &[u32],
    within: &[RelevanceSource],
    folds: &mut NameFolds,
    drops: &mut RuleDrops,
) -> Result<(i64, StructuralEffect, Vec<i64>), DbError> {
    let resolve = |name: &str, folds: &mut NameFolds| -> Result<i64, DbError> {
        Ok(find_entity_class(conn, name)?
            .ok_or_else(|| DbError::Api(format!("set_relevance_rule: class {name:?} not found")))?
            .noted(folds, "entity_class", name))
    };
    let kid = resolve(class, folds)?;
    let k = class_desc(conn, kid)?;
    let mut tids = Vec::with_capacity(within.len());
    let mut descs = Vec::with_capacity(within.len());
    for s in within {
        let tid = resolve(&s.class, folds)?;
        tids.push(tid);
        descs.push(class_desc(conn, tid)?);
    }
    let pairs: Vec<(&ClassDesc, &[u32])> = descs
        .iter()
        .zip(within)
        .map(|(d, s)| (d, s.positions.as_slice()))
        .collect();
    let canon = static_check(&k, positions, &pairs).map_err(DbError::Api)?;
    let sources: Vec<(i64, Vec<u32>)> = tids.iter().copied().zip(canon.sources).collect();
    let effect = write_rule(conn, c, kid, &canon.positions, &sources, drops)?;
    Ok((kid, effect, tids))
}

/// The rule rows a `SetRelevanceRule` of the save closed, as stored:
/// (ruled class, positions, source class, source positions). The data
/// check reads the rules as they stand at the end of the save: such a row
/// is a rule change, never "support closed with its class", even when a
/// later class delete or purge of the save also closes its source class
/// (final review finding 1).
pub(crate) type RuleDrops = HashSet<(i64, String, i64, String)>;

/// Make the current rows of the rule (`kid`, `positions`) exactly
/// `sources` (canonical, already checked): close the dropped rows (a row
/// this commit inserted is deleted: the same-commit guard) and insert the
/// new ones, a re-added key at its next version. The closed rows are added
/// to `drops`.
pub(crate) fn write_rule(
    conn: &Connection,
    c: i64,
    kid: i64,
    positions: &[u32],
    sources: &[(i64, Vec<u32>)],
    drops: &mut RuleDrops,
) -> Result<StructuralEffect, DbError> {
    let p = positions_text(positions);
    let mut stmt = conn.prepare(
        "SELECT target_class_id, target_positions, valid_from_commit FROM relevance_rule \
         WHERE entity_class_id = ? AND positions = ? AND valid_to_commit IS NULL",
    )?;
    let have: Vec<(i64, String, i64)> = stmt
        .query_map(params![kid, p], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<Result<_, _>>()?;
    let want: HashSet<(i64, String)> = sources
        .iter()
        .map(|(t, q)| (*t, positions_text(q)))
        .collect();
    let have_keys: HashSet<(i64, String)> = have.iter().map(|(t, q, _)| (*t, q.clone())).collect();
    for (t, q, from) in &have {
        if want.contains(&(*t, q.clone())) {
            continue;
        }
        let sql = if *from == c {
            "DELETE FROM relevance_rule WHERE entity_class_id = ? AND positions = ? \
             AND target_class_id = ? AND target_positions = ? AND valid_to_commit IS NULL"
        } else {
            "UPDATE relevance_rule SET valid_to_commit = $5 WHERE entity_class_id = $1 \
             AND positions = $2 AND target_class_id = $3 AND target_positions = $4 \
             AND valid_to_commit IS NULL"
        };
        if *from == c {
            conn.execute(sql, params![kid, p, t, q])?;
        } else {
            conn.execute(sql, params![kid, p, t, q, c])?;
            drops.insert((kid, p.clone(), *t, q.clone()));
        }
    }
    // Insert in a stable order (the caller's), skipping kept rows.
    let mut inserted = 0;
    for (t, q) in sources {
        let qt = positions_text(q);
        if have_keys.contains(&(*t, qt.clone())) {
            continue;
        }
        conn.execute(
            "INSERT INTO relevance_rule (entity_class_id, positions, target_class_id, \
               target_positions, valid_from_commit, version) \
             SELECT ?, ?, ?, ?, ?, coalesce(max(version), 0) + 1 FROM relevance_rule \
             WHERE entity_class_id = ? AND positions = ? AND target_class_id = ? \
               AND target_positions = ?",
            params![kid, p, t, qt, c, kid, p, t, qt],
        )?;
        inserted += 1;
    }
    let dropped = have.len() + inserted - want.len();
    Ok(match (have.is_empty(), want.is_empty()) {
        (true, true) => StructuralEffect::NoOp,
        (true, false) => StructuralEffect::Created,
        (false, true) => StructuralEffect::Cleared,
        (false, false) if inserted == 0 && dropped == 0 => StructuralEffect::NoOp,
        (false, false) => StructuralEffect::Updated,
    })
}

/// A class's rules: canonical positions -> sources (target class id,
/// canonical positions).
pub(crate) type ClassRules = BTreeMap<Vec<u32>, Vec<(i64, Vec<u32>)>>;

/// The current rules of the database, by class id: per rule its canonical
/// positions and sources (target class id, positions), sorted.
pub(crate) fn current_rules(conn: &Connection) -> Result<BTreeMap<i64, ClassRules>, DbError> {
    let mut stmt = conn.prepare(
        "SELECT entity_class_id, positions, target_class_id, target_positions \
         FROM relevance_rule WHERE valid_to_commit IS NULL",
    )?;
    let rows: Vec<(i64, String, i64, String)> = stmt
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
        .collect::<Result<_, _>>()?;
    let mut out: BTreeMap<i64, ClassRules> = BTreeMap::new();
    for (k, p, t, q) in rows {
        out.entry(k)
            .or_default()
            .entry(parse_positions(&p))
            .or_default()
            .push((t, parse_positions(&q)));
    }
    for rules in out.values_mut() {
        for s in rules.values_mut() {
            s.sort();
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// The data check (§5.4)
// ---------------------------------------------------------------------------

/// One source row of a rule, as the check reads it.
#[derive(Clone, Debug)]
struct SourceRow {
    target: i64,
    q: Vec<u32>,
    /// Current (else closed at this commit with its class: it supports
    /// nothing, but the closure of its entities is closed support).
    current: bool,
}

/// One rule, as the check reads it.
#[derive(Debug, Default)]
struct RuleRows {
    positions: Vec<u32>,
    sources: Vec<SourceRow>,
    /// A row of the rule was inserted at this commit, or dropped from it
    /// (closed while its class stays current).
    changed: bool,
}

/// The data check of commit `c`: refuse the save when it leaves an entity
/// without relevance support ([`DbError::RelevanceViolation`]). `drops`:
/// the rule rows the save's `SetRelevanceRule`s closed.
pub(crate) fn check(conn: &Connection, c: i64, drops: &RuleDrops) -> Result<(), DbError> {
    let v = unsupported(conn, c, drops)?;
    if v.is_empty() {
        Ok(())
    } else {
        Err(violation_error(v))
    }
}

/// `delete_dependents` (specs/membership_roles §18 Q4, a save option since
/// O4): close the entities commit `c` leaves without support because a
/// supporting entity closed, round by round until none is left (a closed
/// dependent can be the support of another rule's entities: transitive),
/// and report them. Each round closes its whole set at once
/// ([`crate::object_delete::close_dependents`]: the object-delete guards and
/// the save's options, set-based). The check that follows refuses whatever
/// remains (entities created without support, a rule changed over
/// unsupported entities).
pub(crate) fn widen(
    conn: &Connection,
    c: i64,
    report: &mut crate::types::WriteReport,
    guard: &crate::object_delete::DependentGuard<'_>,
    drops: &RuleDrops,
) -> Result<(), DbError> {
    loop {
        // One entity can break several rules: closed once.
        let mut seen = HashSet::new();
        let closable: Vec<Unsupported> = unsupported(conn, c, drops)?
            .into_iter()
            .filter(|u| {
                matches!(u.v.cause, ViolationCause::SupportClosed { .. })
                    && seen.insert(u.entity_id)
            })
            .collect();
        if closable.is_empty() {
            return Ok(());
        }
        let roots: Vec<(i64, String)> = closable
            .iter()
            .map(|u| (u.entity_id, format!("{} {:?}", u.v.class, u.v.entity)))
            .collect();
        let mut counts = crate::object_delete::close_dependents(conn, c, &roots, guard)?;
        for u in closable {
            let closed_out = counts.remove(&u.entity_id).unwrap_or_default();
            if closed_out.object_rows == 0 {
                // The guards refuse what the same-commit guard would skip.
                return Err(DbError::Internal(format!(
                    "delete_dependents: {} {:?} was not closed",
                    u.v.class, u.v.entity
                )));
            }
            let ViolationCause::SupportClosed { class, entity } = u.v.cause else {
                unreachable!()
            };
            report
                .deleted_dependents
                .push(crate::types::DeletedDependent {
                    class: u.v.class,
                    entity: u.v.entity,
                    id: u.entity_id,
                    support: (class, entity),
                    closed_out,
                });
        }
    }
}

/// The entities commit `c` leaves without relevance support, among those it
/// is responsible for: every entity of a rule changed at `c`, the entities
/// of a ruled class created at `c`, and the entities whose support closed
/// at `c` (an earlier violation, e.g. written by raw SQL, is not this
/// commit's: `audit_relevance_violation` lists those). The rules are read as
/// they stand at the end of the save: a row in `drops` (closed by a
/// `SetRelevanceRule` of the save) is a rule change, never closed support.
pub(crate) fn unsupported(
    conn: &Connection,
    c: i64,
    drops: &RuleDrops,
) -> Result<Vec<Unsupported>, DbError> {
    // 1. The rules: current rows and rows closed at this commit. On a file
    //    without rules this is the only statement.
    //    Per row: current, inserted at c, its source class current, its
    //    ruled class current.
    test_hooks::count();
    let mut stmt = conn.prepare_cached(
        "SELECT r.entity_class_id, r.positions, r.target_class_id, r.target_positions, \
                r.valid_to_commit IS NULL, coalesce(r.valid_from_commit = ?, FALSE), \
                EXISTS (SELECT 1 FROM entity_class t WHERE t.id = r.target_class_id \
                        AND t.valid_to_commit IS NULL), \
                EXISTS (SELECT 1 FROM entity_class k WHERE k.id = r.entity_class_id \
                        AND k.valid_to_commit IS NULL) \
         FROM relevance_rule r WHERE r.valid_to_commit IS NULL OR r.valid_to_commit = ?",
    )?;
    type Row = (i64, String, i64, String, bool, bool, bool, bool);
    let rows: Vec<Row> = stmt
        .query_map(params![c, c], |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
            ))
        })?
        .collect::<Result<_, _>>()?;
    let mut rules: BTreeMap<(i64, String), RuleRows> = BTreeMap::new();
    for (k, p, t, q, current, inserted, target_live, k_live) in rows {
        if !k_live {
            // The ruled class closed: its entities with it.
            continue;
        }
        let r = rules.entry((k, p.clone())).or_default();
        r.positions = parse_positions(&p);
        if current {
            r.changed |= inserted;
        } else if target_live || drops.contains(&(k, p.clone(), t, q.clone())) {
            // Dropped from the rule at c (by a `SetRelevanceRule`, whether
            // or not a delete of the save then closed its class too): a
            // rule change, neither support nor closed support (review
            // finding 5, final review finding 1).
            r.changed = true;
            continue;
        }
        // Current, or closed with its class at c: its entities' closure is
        // closed support (SPEC §5.3, review finding 2).
        r.sources.push(SourceRow {
            target: t,
            q: parse_positions(&q),
            current,
        });
    }
    rules.retain(|_, r| !r.sources.is_empty());
    if rules.is_empty() {
        return Ok(Vec::new());
    }

    // 2. What this commit created and closed in the classes involved.
    let mut ids: Vec<i64> = rules
        .iter()
        .flat_map(|((k, _), r)| std::iter::once(*k).chain(r.sources.iter().map(|s| s.target)))
        .collect();
    ids.sort_unstable();
    ids.dedup();
    let need_touch = rules.values().any(|r| !r.changed);
    let mut created: HashSet<i64> = HashSet::new();
    let mut closed: HashSet<i64> = HashSet::new();
    if need_touch {
        test_hooks::count();
        let sql = format!(
            "SELECT entity_class_id, \
                    coalesce(bool_or(valid_to_commit IS NULL AND valid_from_commit = {c} \
                                     AND version = 1), FALSE), \
                    coalesce(bool_or(valid_to_commit = {c}), FALSE) \
             FROM entity \
             WHERE (valid_from_commit = {c} OR valid_to_commit = {c}) \
               AND entity_class_id IN ({}) \
             GROUP BY entity_class_id",
            join_ids(&ids)
        );
        let mut stmt = conn.prepare(&sql)?;
        let rows = stmt.query_map([], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, bool>(1)?,
                r.get::<_, bool>(2)?,
            ))
        })?;
        for row in rows {
            let (cls, cr, cl) = row?;
            if cr {
                created.insert(cls);
            }
            if cl {
                closed.insert(cls);
            }
        }
    }

    // 3. One anti-join per affected rule.
    let mut names = ClassNames::default();
    let mut out = Vec::new();
    for ((k, _), r) in &rules {
        let mode = if r.changed {
            Mode::All
        } else {
            let cr = created.contains(k);
            let cl = r.sources.iter().any(|s| closed.contains(&s.target));
            if !cr && !cl {
                continue;
            }
            Mode::Touched {
                created: cr,
                closed: cl,
            }
        };
        test_hooks::count();
        let found = rule_violations(conn, c, *k, r, mode)?;
        if found.is_empty() {
            continue;
        }
        // The current sources (the closed ones when none is left).
        let within: Vec<(String, Vec<u32>)> = {
            let any_current = r.sources.iter().any(|s| s.current);
            let mut w = Vec::new();
            for s in r.sources.iter().filter(|s| s.current || !any_current) {
                w.push((names.get(conn, s.target)?, s.q.clone()));
            }
            w
        };
        let class = names.get(conn, *k)?;
        let kd = class_desc(conn, *k)?;
        let dims = format!(
            "({})",
            r.positions
                .iter()
                .map(|&p| kd
                    .dims
                    .get(p as usize - 1)
                    .map(|d| d.label().to_string())
                    .unwrap_or_else(|| "?".into()))
                .collect::<Vec<_>>()
                .join(", ")
        );
        for f in found {
            let cause = if f.created {
                ViolationCause::Created
            } else if let Some((cls, entity)) = f.closed {
                ViolationCause::SupportClosed {
                    class: names.get(conn, cls)?,
                    entity,
                }
            } else {
                ViolationCause::RuleChanged
            };
            out.push(Unsupported {
                entity_id: f.id,
                v: RelevanceViolation {
                    class: class.clone(),
                    entity: f.name,
                    positions: r.positions.clone(),
                    elements: f.elements,
                    within: within.clone(),
                    cause,
                },
                dims: dims.clone(),
            });
        }
    }
    Ok(out)
}

/// Which entities of a rule's class the check considers.
#[derive(Clone, Copy)]
enum Mode {
    /// Every current entity (the rule changed).
    All,
    /// The entities created at this commit and/or those whose projection
    /// matches a source entity closed at it.
    Touched { created: bool, closed: bool },
}

/// One entity a commit leaves without support ([`unsupported`]).
pub(crate) struct Unsupported {
    pub(crate) v: RelevanceViolation,
    pub(crate) entity_id: i64,
    /// The ruled class's dimension types at the rule's positions:
    /// `(unit, node)`.
    pub(crate) dims: String,
}

/// One unsupported entity found by [`rule_violations`].
struct Found {
    id: i64,
    name: String,
    created: bool,
    elements: Vec<String>,
    /// A closed supporting entity: (class id, name).
    closed: Option<(i64, String)>,
}

fn join_ids(ids: &[i64]) -> String {
    ids.iter()
        .map(i64::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

/// `JOIN entity_element {a}{i} …` per position, on entity alias `e`, with
/// the element rows' validity `live`; and the key columns.
fn proj(e: &str, a: &str, positions: &[u32], live: &str) -> (String, Vec<String>) {
    let mut joins = String::new();
    let mut cols = Vec::with_capacity(positions.len());
    for (i, p) in positions.iter().enumerate() {
        joins.push_str(&format!(
            " JOIN entity_element {a}{i} ON {a}{i}.entity_id = {e}.id \
             AND {a}{i}.position = {p} AND {a}{i}.{live}"
        ));
        cols.push(format!("{a}{i}.element_entity_id"));
    }
    (joins, cols)
}

/// The unsupported entities of one rule (`k`, `r`) under `mode`: one set
/// query, an anti-join of the candidates against the current entities of
/// every current source on the projected element ids.
fn rule_violations(
    conn: &Connection,
    c: i64,
    k: i64,
    r: &RuleRows,
    mode: Mode,
) -> Result<Vec<Found>, DbError> {
    let n = r.positions.len();
    let kcols: Vec<String> = (0..n).map(|i| format!("k{i}")).collect();
    let on = |a: &str, b: &str| -> String {
        kcols
            .iter()
            .map(|k| format!("{a}.{k} = {b}.{k}"))
            .collect::<Vec<_>>()
            .join(" AND ")
    };
    let (xj, xc) = proj("e", "x", &r.positions, "valid_to_commit IS NULL");
    let only_created = matches!(
        mode,
        Mode::Touched {
            created: true,
            closed: false
        }
    );
    let cand = format!(
        "SELECT e.id, e.name, (e.valid_from_commit = {c} AND e.version = 1) AS created, {} \
         FROM entity e{xj} WHERE e.entity_class_id = {k} AND e.valid_to_commit IS NULL{}",
        xc.iter()
            .zip(&kcols)
            .map(|(x, k)| format!("{x} AS {k}"))
            .collect::<Vec<_>>()
            .join(", "),
        if only_created {
            format!(" AND e.valid_from_commit = {c} AND e.version = 1")
        } else {
            String::new()
        }
    );
    let source_sql =
        |live_entity: &str, live_el: &str, cols_extra: &str, current: bool| -> String {
            r.sources
                .iter()
                .filter(|s| !current || s.current)
                .map(|s| {
                    let (yj, yc) = proj("f", "y", &s.q, live_el);
                    format!(
                        "SELECT {cols_extra}{} FROM entity f{yj} \
                     WHERE f.entity_class_id = {} AND f.{live_entity}",
                        yc.iter()
                            .zip(&kcols)
                            .map(|(y, k)| format!("{y} AS {k}"))
                            .collect::<Vec<_>>()
                            .join(", "),
                        s.target
                    )
                })
                .collect::<Vec<_>>()
                .join(" UNION ALL ")
        };
    let sup = if r.sources.iter().any(|s| s.current) {
        source_sql(
            "valid_to_commit IS NULL",
            "valid_to_commit IS NULL",
            "",
            true,
        )
    } else {
        // Every source closed with its class: no support is left.
        format!(
            "SELECT {} WHERE FALSE",
            kcols
                .iter()
                .map(|k| format!("NULL::BIGINT AS {k}"))
                .collect::<Vec<_>>()
                .join(", ")
        )
    };
    let with_closed = matches!(mode, Mode::All | Mode::Touched { closed: true, .. });
    let closed_live = format!("valid_to_commit = {c}");
    let (closed_cte, closed_join, closed_cols) = if with_closed {
        (
            format!(
                ", _rv_closed AS ({}), \
                 _rv_cl AS (SELECT {}, arg_min(cls, name) AS cls, min(name) AS name \
                            FROM _rv_closed GROUP BY ALL)",
                source_sql(
                    &closed_live,
                    &closed_live,
                    "f.entity_class_id AS cls, f.name, ",
                    false
                ),
                kcols.join(", ")
            ),
            format!(" LEFT JOIN _rv_cl cl ON {}", on("cl", "c")),
            "cl.cls, cl.name",
        )
    } else {
        (String::new(), String::new(), "NULL::BIGINT, NULL::VARCHAR")
    };
    let filter = match mode {
        Mode::All => "TRUE".to_string(),
        Mode::Touched { created, closed } => {
            let mut f = Vec::new();
            if created {
                f.push("c.created");
            }
            if closed {
                f.push("cl.cls IS NOT NULL");
            }
            format!("({})", f.join(" OR "))
        }
    };
    let names: Vec<String> = (0..n)
        .map(|i| {
            format!(
                "coalesce((SELECT n.name FROM entity n WHERE n.id = c.k{i} \
                 AND n.valid_to_commit IS NULL), CAST(c.k{i} AS VARCHAR))"
            )
        })
        .collect();
    let sql = format!(
        "WITH _rv_cand AS ({cand}), _rv_sup AS ({sup}){closed_cte} \
         SELECT c.id, c.name, c.created, {closed_cols}, {} \
         FROM _rv_cand c{closed_join} \
         WHERE NOT EXISTS (SELECT 1 FROM _rv_sup s WHERE {}) AND {filter} \
         ORDER BY c.name",
        names.join(", "),
        on("s", "c")
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt.query_map([], |row| {
        let cls: Option<i64> = row.get(3)?;
        let cname: Option<String> = row.get(4)?;
        let mut elements = Vec::with_capacity(n);
        for i in 0..n {
            elements.push(row.get::<_, String>(5 + i)?);
        }
        Ok(Found {
            id: row.get(0)?,
            name: row.get(1)?,
            created: row.get(2)?,
            elements,
            closed: cls.zip(cname),
        })
    })?;
    Ok(rows.collect::<Result<_, _>>()?)
}

/// Class names by id (current, else the last), read on demand.
#[derive(Default)]
struct ClassNames(HashMap<i64, String>);

impl ClassNames {
    fn get(&mut self, conn: &Connection, id: i64) -> Result<String, DbError> {
        if let Some(n) = self.0.get(&id) {
            return Ok(n.clone());
        }
        let n: String = conn
            .query_row(
                "SELECT name FROM entity_class WHERE id = ? \
                 ORDER BY valid_to_commit IS NULL DESC, valid_from_commit DESC LIMIT 1",
                params![id],
                |r| r.get(0),
            )
            .unwrap_or_else(|_| format!("class {id}"));
        self.0.insert(id, n.clone());
        Ok(n)
    }
}

// ---------------------------------------------------------------------------
// Messages (§5.5)
// ---------------------------------------------------------------------------

/// How many violations the message names.
const MESSAGE_CAP: usize = 20;

/// `(1, 2) of any A or B`, or, when the sources' positions differ,
/// `(1, 2) of any A or (1, 3) of any B`.
pub(crate) fn sources_label(within: &[(String, Vec<u32>)]) -> String {
    let same = within.windows(2).all(|w| w[0].1 == w[1].1);
    if same && !within.is_empty() {
        format!(
            "{} of any {}",
            positions_label(&within[0].1),
            within
                .iter()
                .map(|(c, _)| c.as_str())
                .collect::<Vec<_>>()
                .join(" or ")
        )
    } else {
        within
            .iter()
            .map(|(c, q)| format!("{} of any {c}", positions_label(q)))
            .collect::<Vec<_>>()
            .join(" or ")
    }
}

/// `unit__inputNode (1, 2) | unit__outputNode (1, 2)`.
pub(crate) fn within_label(within: &[(String, Vec<u32>)]) -> String {
    within
        .iter()
        .map(|(c, q)| format!("{c} {}", positions_label(q)))
        .collect::<Vec<_>>()
        .join(" | ")
}

/// The [`DbError::RelevanceViolation`] of `v` (non-empty), with its message.
pub(crate) fn violation_error(v: Vec<Unsupported>) -> DbError {
    let mut lines = vec![format!(
        "relevance rule refused the save: {} entit(y/ies) without support",
        v.len()
    )];
    for u in v.iter().take(MESSAGE_CAP) {
        let x = &u.v;
        let tuple = format!("({})", x.elements.join(", "));
        lines.push(match &x.cause {
            ViolationCause::SupportClosed { class, entity } => format!(
                "  {} {:?}: its support {class} {entity:?} was deleted; delete {:?} in the \
                 same save, or keep a supporting entity",
                x.class, x.entity, x.entity
            ),
            cause => format!(
                "  {} {:?} ({}): {} = {tuple} is not {}",
                x.class,
                x.entity,
                if matches!(cause, ViolationCause::Created) {
                    "created"
                } else {
                    "rule changed"
                },
                u.dims,
                sources_label(&x.within)
            ),
        });
    }
    if v.len() > MESSAGE_CAP {
        lines.push(format!("  … and {} more", v.len() - MESSAGE_CAP));
    }
    DbError::RelevanceViolation {
        message: lines.join("\n"),
        violations: v.into_iter().map(|u| u.v).collect(),
    }
}

/// Test hooks: the statements the check ran on this thread (the cost guard:
/// one per save on a file without rules).
#[doc(hidden)]
pub mod test_hooks {
    #[cfg(debug_assertions)]
    thread_local! {
        static STATEMENTS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    }

    pub(crate) fn count() {
        #[cfg(debug_assertions)]
        STATEMENTS.with(|c| c.set(c.get() + 1));
    }

    /// Statements the relevance check ran on this thread so far.
    #[cfg(debug_assertions)]
    pub fn statements() -> u64 {
        STATEMENTS.with(|c| c.get())
    }
}
