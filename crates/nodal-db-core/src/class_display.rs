//! The writers of display modes (`display_mode`) and of a class's
//! presentation in a mode (`entity_class_display_mode`: status, order,
//! colours, shape, size and badge): the appliers of [`StructuralChange::CreateDisplayMode`] and
//! [`StructuralChange::SetClassDisplay`], the one writer site of each table
//! (the structural channel and the own-commit verbs both go through them).
//!
//! A display row is versioned per (mode, class): a change closes the
//! current row and inserts a successor (version + 1); a row this commit
//! wrote is edited in place, or removed when the change leaves it empty
//! (the same-commit guard of `structural.rs`). Equal content is a `NoOp`.
//! Names resolve strictly; the mode is never created by a display change.
//!
//! [`StructuralChange::CreateDisplayMode`]: crate::types::StructuralChange::CreateDisplayMode
//! [`StructuralChange::SetClassDisplay`]: crate::types::StructuralChange::SetClassDisplay

use duckdb::{params, Connection, OptionalExt};

use crate::api::{find_entity_class, Found};
use crate::error::DbError;
use crate::text::NameFolds;
use crate::types::{
    fold, DisplayStatus, Patch, StructuralEffect, CLASS_BADGES, CLASS_SHAPES, CLASS_SIZES,
};

const OP: &str = "set_class_display";

/// The stored form of a colour: `RRGGBB` or `#RRGGBB` (ASCII hex digits,
/// any case) as `#rrggbb`; `None` for anything else.
pub(crate) fn canonical_color(s: &str) -> Option<String> {
    let hex = s.strip_prefix('#').unwrap_or(s);
    if hex.len() == 6 && hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        #[allow(clippy::disallowed_methods)] // ASCII hex digits, not a name
        let lower = hex.to_ascii_lowercase();
        Some(format!("#{lower}"))
    } else {
        None
    }
}

/// The stored form of a word of `words` ([`CLASS_SHAPES`],
/// [`CLASS_SIZES`], [`CLASS_BADGES`]): the word that `s` is in any case (by the name fold);
/// `None` for anything else (`none`, `""` and words with blanks included).
pub(crate) fn canonical_word(words: &[&'static str], s: &str) -> Option<&'static str> {
    let f = fold(s);
    words.iter().copied().find(|w| *w == f)
}

/// The words of a list for a message: `on or off`, `small, normal or
/// large`.
pub(crate) fn expected_words(words: &[&str]) -> String {
    match words.split_last() {
        Some((last, [])) => (*last).to_string(),
        Some((last, rest)) => format!("{} or {last}", rest.join(", ")),
        None => String::new(),
    }
}

/// The word checks of a display change: (column, patch, the list). The
/// column doubles as the noun of the message (`shape "x" is not a shape`).
pub(crate) fn word_columns<'a>(
    shape: &'a Patch<String>,
    size: &'a Patch<String>,
    badge: &'a Patch<String>,
) -> [(&'static str, &'a Patch<String>, &'static [&'static str]); 3] {
    [
        ("shape", shape, CLASS_SHAPES),
        ("size", size, CLASS_SIZES),
        ("badge", badge, CLASS_BADGES),
    ]
}

/// The checks of a display change that need no database (run in
/// `prepare_structural`): every colour set has the colour form, the shape
/// set is a word of [`CLASS_SHAPES`], the size set a word of
/// [`CLASS_SIZES`], the badge set a word of [`CLASS_BADGES`], and the
/// order fits the INTEGER column. The refusal
/// names the class and the column.
pub(crate) fn validate_display(
    class: &str,
    display_order: &Patch<i64>,
    colors: [(&str, &Patch<String>); 3],
    words: [(&str, &Patch<String>, &[&'static str]); 3],
) -> Result<(), DbError> {
    for (column, p) in colors {
        if let Some(v) = p.set_value() {
            if canonical_color(v).is_none() {
                return Err(DbError::Api(format!(
                    "{OP}: class {class:?}: {column} {v:?} is not a colour \
                     (expected RRGGBB or #RRGGBB, hex digits)"
                )));
            }
        }
    }
    for (column, p, list) in words {
        if let Some(v) = p.set_value() {
            if canonical_word(list, v).is_none() {
                return Err(DbError::Api(format!(
                    "{OP}: class {class:?}: {column} {v:?} is not a {column} (expected {})",
                    expected_words(list)
                )));
            }
        }
    }
    if let Some(&o) = display_order.set_value() {
        if i32::try_from(o).is_err() {
            return Err(DbError::Api(format!(
                "{OP}: class {class:?}: display_order {o} is outside the INTEGER range \
                 [{}, {}]",
                i32::MIN,
                i32::MAX
            )));
        }
    }
    Ok(())
}

const DISPLAY_MODE_LOOKUP_SQL: &str = "SELECT id, name FROM display_mode WHERE cur_name = lower(?)";

/// The current display mode `name` (by the name fold), if any.
pub(crate) fn find_display_mode(conn: &Connection, name: &str) -> Result<Option<Found>, DbError> {
    Ok(conn
        .query_row(DISPLAY_MODE_LOOKUP_SQL, params![name], |r| {
            Ok(Found {
                id: r.get(0)?,
                name: r.get(1)?,
            })
        })
        .optional()?)
}

/// Apply one [`crate::types::StructuralChange::CreateDisplayMode`]: the
/// mode id and the effect (`Created`, or `NoOp` for an existing name).
pub(crate) fn apply_create_display_mode(
    conn: &Connection,
    c: i64,
    name: &str,
    description: Option<&str>,
    folds: &mut NameFolds,
) -> Result<(i64, StructuralEffect), DbError> {
    if let Some(f) = find_display_mode(conn, name)? {
        // idempotent
        return Ok((f.noted(folds, "display_mode", name), StructuralEffect::NoOp));
    }
    let id = conn.query_row(
        "INSERT INTO display_mode (name, description, valid_from_commit) \
         VALUES (?, ?, ?) RETURNING id",
        params![name, crate::text::stored_description(description), c],
        |r| r.get(0),
    )?;
    Ok((id, StructuralEffect::Created))
}

/// The fields of a display row.
#[derive(Clone, Debug, PartialEq)]
struct Display {
    status: DisplayStatus,
    order: Option<i64>,
    font: Option<String>,
    background: Option<String>,
    outline: Option<String>,
    /// Kept as stored text: a word this build does not know (a newer
    /// build's, or raw SQL) survives a change of another field.
    shape: Option<String>,
    /// As `shape`.
    size: Option<String>,
    /// As `shape`.
    badge: Option<String>,
}

impl Display {
    /// The presentation of a class without a row: visible, nothing else.
    fn is_default(&self) -> bool {
        self.status == DisplayStatus::Visible
            && self.order.is_none()
            && self.font.is_none()
            && self.background.is_none()
            && self.outline.is_none()
            && self.shape.is_none()
            && self.size.is_none()
            && self.badge.is_none()
    }
}

/// The fields of one [`crate::types::StructuralChange::SetClassDisplay`].
pub(crate) struct DisplayPatch<'a> {
    pub(crate) display_status: Option<DisplayStatus>,
    pub(crate) display_order: &'a Patch<i64>,
    pub(crate) font_color: &'a Patch<String>,
    pub(crate) background_color: &'a Patch<String>,
    pub(crate) outline_color: &'a Patch<String>,
    pub(crate) shape: &'a Patch<String>,
    pub(crate) size: &'a Patch<String>,
    pub(crate) badge: &'a Patch<String>,
}

/// A colour patch with its value in the stored form (checked by
/// [`validate_display`] before any write).
fn color(p: &Patch<String>, cur: Option<String>) -> Option<String> {
    match p {
        Patch::Set(v) => Some(canonical_color(v).unwrap_or_else(|| v.clone())),
        other => other.clone().apply(cur),
    }
}

/// A shape, size or badge patch with its value in the stored form of `words`
/// (checked by [`validate_display`] before any write).
fn word(words: &[&'static str], p: &Patch<String>, cur: Option<String>) -> Option<String> {
    match p {
        Patch::Set(v) => Some(canonical_word(words, v).map_or_else(|| v.clone(), str::to_string)),
        other => other.clone().apply(cur),
    }
}

/// Apply one [`crate::types::StructuralChange::SetClassDisplay`]: the class
/// id and the effect.
pub(crate) fn apply_set_class_display(
    conn: &Connection,
    c: i64,
    mode: &str,
    class: &str,
    patch: &DisplayPatch<'_>,
    folds: &mut NameFolds,
) -> Result<(i64, StructuralEffect), DbError> {
    let mode_id = find_display_mode(conn, mode)?
        .ok_or_else(|| DbError::Api(format!("{OP}: display mode {mode:?} not found")))?
        .noted(folds, "display_mode", mode);
    let class_id = find_entity_class(conn, class)?
        .ok_or_else(|| DbError::Api(format!("{OP}: class {class:?} not found")))?
        .noted(folds, "entity_class", class);
    // (row, version, valid_from) of the current row.
    let current: Option<(Display, i64, i64)> = conn
        .query_row(
            "SELECT display_status, display_order, font_color, background_color, \
                    outline_color, shape, size, badge, version, valid_from_commit \
             FROM entity_class_display_mode WHERE cur_dm = ? AND cur_ec = ?",
            params![mode_id, class_id],
            |r| {
                let status: String = r.get(0)?;
                Ok((
                    Display {
                        // The DDL CHECK admits exactly the three tags.
                        status: DisplayStatus::parse(&status).unwrap_or_default(),
                        order: r.get(1)?,
                        font: r.get(2)?,
                        background: r.get(3)?,
                        outline: r.get(4)?,
                        shape: r.get(5)?,
                        size: r.get(6)?,
                        badge: r.get(7)?,
                    },
                    r.get(8)?,
                    r.get(9)?,
                ))
            },
        )
        .optional()?;
    let old = current.as_ref().map(|(d, _, _)| d);
    let new = Display {
        status: patch
            .display_status
            .unwrap_or(old.map_or(DisplayStatus::Visible, |d| d.status)),
        order: patch.display_order.clone().apply(old.and_then(|d| d.order)),
        font: color(patch.font_color, old.and_then(|d| d.font.clone())),
        background: color(
            patch.background_color,
            old.and_then(|d| d.background.clone()),
        ),
        outline: color(patch.outline_color, old.and_then(|d| d.outline.clone())),
        shape: word(CLASS_SHAPES, patch.shape, old.and_then(|d| d.shape.clone())),
        size: word(CLASS_SIZES, patch.size, old.and_then(|d| d.size.clone())),
        badge: word(CLASS_BADGES, patch.badge, old.and_then(|d| d.badge.clone())),
    };
    let effect = match current {
        None if new.is_default() => StructuralEffect::NoOp,
        None => {
            insert_display_row(conn, c, mode_id, class_id, &new, None)?;
            StructuralEffect::Created
        }
        Some((cur, _, _)) if cur == new => StructuralEffect::NoOp,
        Some((_, _, vf)) if new.is_default() => {
            close_or_remove(conn, mode_id, class_id, vf, c)?;
            StructuralEffect::Cleared
        }
        Some((_, _, vf)) if vf == c => {
            conn.execute(
                "UPDATE entity_class_display_mode \
                 SET display_status = ?, display_order = ?, font_color = ?, \
                     background_color = ?, outline_color = ?, shape = ?, \
                     size = ?, badge = ? \
                 WHERE cur_dm = ? AND cur_ec = ? AND valid_from_commit = ?",
                params![
                    new.status.tag(),
                    new.order,
                    new.font.as_deref(),
                    new.background.as_deref(),
                    new.outline.as_deref(),
                    new.shape.as_deref(),
                    new.size.as_deref(),
                    new.badge.as_deref(),
                    mode_id,
                    class_id,
                    c
                ],
            )?;
            StructuralEffect::Updated
        }
        Some((_, version, vf)) => {
            close_or_remove(conn, mode_id, class_id, vf, c)?;
            insert_display_row(conn, c, mode_id, class_id, &new, Some(version + 1))?;
            StructuralEffect::Updated
        }
    };
    Ok((class_id, effect))
}

/// Insert a current display row: `version`, or (`None`) the next version
/// after the (mode, class)'s closed rows.
fn insert_display_row(
    conn: &Connection,
    c: i64,
    mode_id: i64,
    class_id: i64,
    d: &Display,
    version: Option<i64>,
) -> Result<(), DbError> {
    conn.execute(
        "INSERT INTO entity_class_display_mode \
           (display_mode_id, entity_class_id, display_status, display_order, font_color, \
            background_color, outline_color, shape, size, badge, valid_from_commit, version) \
         SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, \
                coalesce(?, (SELECT coalesce(max(version), 0) + 1 \
                             FROM entity_class_display_mode \
                             WHERE display_mode_id = ? AND entity_class_id = ?))",
        params![
            mode_id,
            class_id,
            d.status.tag(),
            d.order,
            d.font.as_deref(),
            d.background.as_deref(),
            d.outline.as_deref(),
            d.shape.as_deref(),
            d.size.as_deref(),
            d.badge.as_deref(),
            c,
            version,
            mode_id,
            class_id
        ],
    )?;
    Ok(())
}

/// Close the current row of (mode, class) at `c`, or remove it when this
/// commit wrote it (`valid_from == c`).
fn close_or_remove(
    conn: &Connection,
    mode_id: i64,
    class_id: i64,
    valid_from: i64,
    c: i64,
) -> Result<(), DbError> {
    if valid_from == c {
        conn.execute(
            "DELETE FROM entity_class_display_mode \
             WHERE cur_dm = ? AND cur_ec = ? AND valid_from_commit = ?",
            params![mode_id, class_id, c],
        )?;
    } else {
        conn.execute(
            "UPDATE entity_class_display_mode SET valid_to_commit = ? \
             WHERE cur_dm = ? AND cur_ec = ? AND valid_from_commit < ?",
            params![c, mode_id, class_id, c],
        )?;
    }
    Ok(())
}
