-- 110_views_history.sql — history reads (VMP Part 5 "Reading history"):
-- as-of-commit macros (one span predicate on from/to tiers; current UNION
-- `_hist` on the array tier), the cross-tier value timeline for the history
-- viewer, and the untrusted-span surface for the recovery protocol.

-- The span predicate: valid_from_commit <= c AND (valid_to_commit IS NULL
-- OR valid_to_commit > c). Macros because views take no parameters.
-- Coverage is COMPLETE over the mutable tables (critique M4): every from/to
-- table has an _asof macro, so any past state — effective units, defaults,
-- metadata, type declarations — reconstructs without hand-rolled predicates,
-- EXCEPT behind an erasure marker, where reconstruction fails loudly (below).

-- ---------------------------------------------------------------------------
-- The as-of erasure guard (erasure_compaction_plan §1.3, decision D-E3
-- 2026-09-19; critique B1/M1 — both verified empirically on DuckDB 1.5.5;
-- re-verified on 2.0.0 by the erasure tests).
--
-- Every macro body below carries, as the FIRST conjunct of its WHERE clause:
--
--   (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
--    OR error('as-of ' || c || ' is unreliable: ...'))
--
-- Contract: any as-of read at a commit c older than the newest erasure marker
-- FAILS LOUDLY — content that existed at c was later physically removed, so a
-- whole-table as-of result at c is genuinely incomplete. The guard is FULLY
-- CONSERVATIVE in v1 (D-E3, "ok let's be blunt for now"): the macros take no
-- alternative argument, so even reads that would only touch unaffected
-- alternatives error. Alternative-precise two-arg variants are a deferred
-- read-surface addition, pulled forward when a customer needs pre-erase
-- time-travel inside output DBs. For c at or after the newest marker, and on
-- any marker-free database, every macro is exact and silent.
--
-- WHY the WHERE-clause form, and ONLY that form (critique B1 — do not
-- "simplify" this; the alternatives were tried and are silently broken):
-- DuckDB's projection pushdown prunes unreferenced projections, deleting an
-- error() expression that rides a projection. Verified failures with a
-- matching marker present, on DuckDB 1.5.5 (the guard re-verified on 2.0.0):
--   (a) a CROSS JOIN guard whose column the body never references — rows
--       returned, NO error;
--   (b) a NULL-padded UNION-ALL guard leg — body rows returned PLUS a phantom
--       all-NULL row, NO error;
--   (c) even with a correct macro, a consumer's count(*) or column-pruned
--       projection strips a projection-riding guard.
-- These forms are FORBIDDEN. Filter expressions are not prunable: the
-- WHERE-clause form raises under bare SELECT *, count(*), pruned projections,
-- joins, and — because the uncorrelated EXISTS subplan executes regardless of
-- outer rows — even over an empty table (verified, all shapes, both
-- directions). The message is fixed text (a WHERE guard cannot cheaply
-- interpolate per-marker detail); `audit_erasure` (120) carries the detail.
-- The guard's soundness rests on optimizer behavior, not a documented engine
-- contract: the consumer-shape sweep (smoke_test.py + tests/erasure.rs) is
-- the PERMANENT regression tripwire for engine upgrades — never remove it.
-- Statically empty consumer queries (LIMIT 0, WHERE false, WHERE NULL) are
-- the one silent shape: the optimizer folds the whole filter away, guard
-- included, and returns zero rows. Benign (the consumer asked for nothing),
-- so the sweep does not count it as "silent past a marker".
-- A history-free extract writes a kind='horizon' marker at its own first
-- commit E, so every as-of read before E fails in the extract (its history
-- lives in the source file) and reads at E or later are exact.
-- Cost: one probe of a tiny append-only table per as-of call.
-- ---------------------------------------------------------------------------

-- @surface: mirror
CREATE MACRO database_property_asof(c) AS TABLE
SELECT * EXCLUDE (cur_key) FROM database_property
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO metadata_pair_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name, cur_val) FROM metadata_pair
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO source_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM source
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO license_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM license
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO source_license_asof(c) AS TABLE
SELECT * EXCLUDE (cur_s, cur_l) FROM source_license
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO metadata_role_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM metadata_role
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO object_metadata_link_asof(c) AS TABLE
SELECT * EXCLUDE (cur_ot, cur_o, cur_tk, cur_t, cur_r) FROM object_metadata_link
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO value_metadata_link_asof(c) AS TABLE
SELECT * EXCLUDE (cur_tk, cur_t, cur_r, cur_a, cur_p, cur_e) FROM value_metadata_link
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_class_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM entity_class
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO class_set_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM class_set
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO class_set_member_asof(c) AS TABLE
SELECT * EXCLUDE (cur_s, cur_c) FROM class_set_member
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_class_dimension_asof(c) AS TABLE
SELECT * EXCLUDE (cur_c, cur_p) FROM entity_class_dimension
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO relevance_rule_asof(c) AS TABLE
SELECT * EXCLUDE (cur_k, cur_p, cur_t, cur_q) FROM relevance_rule
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_cls, cur_name) FROM entity
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_location_asof(c) AS TABLE
SELECT * EXCLUDE (cur_e) FROM entity_location
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_layout_asof(c) AS TABLE
SELECT * EXCLUDE (cur_e) FROM entity_layout
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_element_asof(c) AS TABLE
SELECT * EXCLUDE (cur_e, cur_p) FROM entity_element
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO alternative_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM alternative
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO scenario_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM scenario
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO scenario_alternative_asof(c) AS TABLE
SELECT * EXCLUDE (cur_s, cur_a, cur_r) FROM scenario_alternative
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_alternative_asof(c) AS TABLE
SELECT * EXCLUDE (cur_e, cur_a) FROM entity_alternative
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO units_of_measure_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM units_of_measure
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO parameter_value_list_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM parameter_value_list
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO list_value_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_l, cur_o) FROM list_value
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO parameter_definition_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_cls, cur_name) FROM parameter_definition
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_parameter_unit_asof(c) AS TABLE
SELECT * EXCLUDE (cur_e, cur_p) FROM entity_parameter_unit
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO parameter_type_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id) FROM parameter_type
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO parameter_type_dimension_asof(c) AS TABLE
SELECT * EXCLUDE (cur_t, cur_p) FROM parameter_type_dimension
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO display_mode_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id, cur_name) FROM display_mode
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO entity_class_display_mode_asof(c) AS TABLE
SELECT * EXCLUDE (cur_dm, cur_ec) FROM entity_class_display_mode
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO direction_rule_asof(c) AS TABLE
SELECT * EXCLUDE (cur_c, cur_k, cur_v) FROM direction_rule
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO semantic_annotation_asof(c) AS TABLE
SELECT * EXCLUDE (cur_id) FROM semantic_annotation
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);
-- (no _asof macro for `run`: append-only, reconstructed by input_commit_id)

-- value tiers as of commit c
-- @surface: mirror
CREATE MACRO value_scalar_asof(c) AS TABLE
SELECT * EXCLUDE (ce, cp, ca) FROM value_scalar
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO value_long_asof(c) AS TABLE
SELECT * EXCLUDE (ce, cp, ca, c1, c2, c3, c4) FROM value_long
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- array tier: current UNION ALL `_hist` under the same span predicate
-- (VMP Part 5). Column shapes normalized to the hist layout: every real
-- column of value_array_hist, in its order (array_id included — the physical
-- row handle; table-mirror surfaces show it). The erasure guard sits in BOTH
-- legs' WHERE clauses — either leg alone may carry rows. Kept as a plain scan:
-- a narrow-first self-join per leg measured slower (one leg is always empty
-- for a point read, and an empty key side still scans the payload).
-- @surface: mirror
CREATE MACRO value_array_asof(c) AS TABLE
SELECT array_id, entity_id, parameter_definition_id, alternative_id, parameter_type_id,
       valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id,
       values, values_int, v_min, v_max, content_hash,
       NULL::BIGINT AS valid_to_commit, TRUE AS content_retained
FROM value_array
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c
UNION ALL
SELECT array_id, entity_id, parameter_definition_id, alternative_id, parameter_type_id,
       valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id,
       values, values_int, v_min, v_max, content_hash,
       valid_to_commit, content_retained
FROM value_array_hist
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND valid_to_commit > c;

-- One array value as of commit c: value_array_asof(c) WHERE <the key
-- triple>, the same columns except the mirror's content_hash (a storage
-- accelerator, not part of the stable surface) and the same erasure guard in
-- both legs, but the
-- current leg is fetched by array_id (index; fast_point_reads_PLAN §5.3).
-- Each leg resolves its key on narrow columns first, as a scalar folded
-- with coalesce(…, -1): a miss probes -1, which lies below every zone map,
-- so an empty leg reads nothing (engine_rules §2). The history leg cannot
-- be an index fetch (value_array_hist has no single-column key: one array_id
-- has many versions), so a value that changed after c still scans the hist
-- payloads, at the cost of value_array_asof; the head-near case (unchanged
-- since c) is the fast one. Argument order as value_rows_for: definition,
-- entity, alternative.
-- @surface: stable
CREATE MACRO value_array_asof_for(c, pd_id, e_id, al_id) AS TABLE
SELECT array_id, entity_id, parameter_definition_id, alternative_id, parameter_type_id,
       valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id,
       values, values_int, v_min, v_max,
       NULL::BIGINT AS valid_to_commit, TRUE AS content_retained
FROM value_array
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND array_id = coalesce((SELECT array_id FROM value_array
                           WHERE entity_id = e_id AND parameter_definition_id = pd_id
                             AND alternative_id = al_id AND valid_from_commit <= c), -1)
UNION ALL
SELECT array_id, entity_id, parameter_definition_id, alternative_id, parameter_type_id,
       valid_from_commit, version, axis1_id, axis2_id, axis3_id, axis4_id,
       values, values_int, v_min, v_max,
       valid_to_commit, content_retained
FROM value_array_hist
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND array_id = coalesce((SELECT array_id FROM value_array_hist
                           WHERE entity_id = e_id AND parameter_definition_id = pd_id
                             AND alternative_id = al_id
                             AND valid_from_commit <= c AND valid_to_commit > c), -1)
  AND valid_from_commit = (SELECT valid_from_commit FROM value_array_hist
                           WHERE entity_id = e_id AND parameter_definition_id = pd_id
                             AND alternative_id = al_id
                             AND valid_from_commit <= c AND valid_to_commit > c);

-- definition-value mirrors (uniformly from/to, no twin — VMP Part 3)
-- @surface: mirror
CREATE MACRO definition_value_scalar_asof(c) AS TABLE
SELECT * EXCLUDE (cp, cs) FROM definition_value_scalar
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO definition_value_long_asof(c) AS TABLE
SELECT * EXCLUDE (cp, cs, c1, c2, c3, c4) FROM definition_value_long
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- @surface: mirror
CREATE MACRO definition_value_array_asof(c) AS TABLE
SELECT * EXCLUDE (cp, cs) FROM definition_value_array
WHERE (NOT EXISTS (SELECT 1 FROM erasure_marker em WHERE em.at_commit > c)
       OR error('as-of ' || c || ' is unreliable: content erased at a later commit — see erasure_marker / audit_erasure'))
  AND valid_from_commit <= c AND (valid_to_commit IS NULL OR valid_to_commit > c);

-- Cross-tier value timeline for the history viewer: every version of every
-- key triple across all three tiers, one logical timeline (the key triple
-- is the history link across tier transitions — VMP Part 3). NOT guarded:
-- it takes no as-of commit and reports what physically exists — an erased
-- alternative simply contributes no rows (the marker + audit_erasure carry
-- the "content erased" annotation for the viewer).
--
-- The long leg is VALUE-level: long
-- versions are per cell, and a cell-diff write closes and opens only the
-- changed cells, so a value's current cells carry different valid_from
-- commits. A value's change spans are cut at every commit where any of its
-- cells opened or closed: span i runs from boundary b_i to b_(i+1) (NULL:
-- open). A span in which no cell is valid (a deletion gap) is dropped;
-- `version` numbers the kept spans from 1; `content_retained` is FALSE when
-- any cell valid in the span is a stub. Computed as an event sweep
-- (+1 per cell at valid_from, -1 at valid_to, running sums over the
-- distinct boundaries), so it is O(rows), not rows x spans.
-- Clipped at a history horizon: a history-free extract carries only the
-- cells current at its horizon, so the boundaries before its extract
-- commit E (the newest kind='horizon' marker's at_commit) are not the
-- value's real change points. Every boundary before E is moved to E, so
-- no long span starts before E (the cells then valid sum into one span
-- from E). The scalar and array legs carry their versions verbatim.
-- `cleared` (appended) marks a cleared version (value_kind 'cleared'). A
-- retention stub keeps its value_kind, so a closed clear stays visible.
-- @surface: stable
CREATE VIEW value_timeline AS
WITH long_horizon AS (
  SELECT max(at_commit) AS e FROM erasure_marker WHERE kind = 'horizon'
),
long_events AS (
  SELECT entity_id, parameter_definition_id, alternative_id,
         valid_from_commit AS c, count(*) AS d_live,
         count(*) FILTER (WHERE NOT content_retained) AS d_stub
  FROM value_long
  GROUP BY entity_id, parameter_definition_id, alternative_id, valid_from_commit
  UNION ALL
  SELECT entity_id, parameter_definition_id, alternative_id,
         valid_to_commit, -count(*),
         -count(*) FILTER (WHERE NOT content_retained)
  FROM value_long
  WHERE valid_to_commit IS NOT NULL
  GROUP BY entity_id, parameter_definition_id, alternative_id, valid_to_commit
),
long_bounds AS (
  SELECT entity_id, parameter_definition_id, alternative_id,
         greatest(c, coalesce(h.e, c)) AS c,
         sum(d_live) AS d_live, sum(d_stub) AS d_stub
  FROM long_events CROSS JOIN long_horizon h
  GROUP BY entity_id, parameter_definition_id, alternative_id, greatest(c, coalesce(h.e, c))
),
long_spans AS (
  SELECT entity_id, parameter_definition_id, alternative_id,
         c AS valid_from_commit,
         lead(c) OVER w AS valid_to_commit,
         sum(d_live) OVER w AS live,
         sum(d_stub) OVER w AS stubs
  FROM long_bounds
  WINDOW w AS (PARTITION BY entity_id, parameter_definition_id, alternative_id
               ORDER BY c)
)
SELECT entity_id, parameter_definition_id, alternative_id, 'scalar' AS tier,
       version, valid_from_commit, valid_to_commit, content_retained,
       value_kind = 'cleared' AS cleared
FROM value_scalar
UNION ALL
SELECT entity_id, parameter_definition_id, alternative_id, 'long',
       row_number() OVER (PARTITION BY entity_id, parameter_definition_id, alternative_id
                          ORDER BY valid_from_commit),
       valid_from_commit, valid_to_commit, stubs = 0, FALSE
FROM long_spans
WHERE live > 0
UNION ALL
SELECT entity_id, parameter_definition_id, alternative_id, 'array',
       version, valid_from_commit, NULL, TRUE, FALSE
FROM value_array
UNION ALL
SELECT entity_id, parameter_definition_id, alternative_id, 'array',
       version, valid_from_commit, valid_to_commit, content_retained, FALSE
FROM value_array_hist;

-- Untrusted/stubbed history spans (left by the recovery protocol or the
-- retention policy): the viewer renders these as "changed, content not retained"
-- or "unknown before commit c" instead of silently wrong answers.
-- @surface: stable
CREATE VIEW history_untrusted_span AS
SELECT * FROM value_timeline WHERE NOT content_retained;

-- The value links as of commit c, by the names valid at c (through the
-- marker-guarded *_asof mirrors: it fails loudly before an erasure marker).
-- @surface: stable
CREATE MACRO value_metadata_asof_named(c) AS TABLE
SELECT ec.name AS class, e.name AS entity, pd.name AS parameter, a.name AS alternative,
       l.entity_id, l.parameter_definition_id, l.alternative_id,
       l.target_kind, l.target_id,
       coalesce(s.name, p.name) AS target_name,
       p.value AS pair_value,
       r.name AS role,
       l.valid_from_commit AS linked_at_commit
FROM value_metadata_link_asof(c) l
JOIN entity_asof(c) e ON e.id = l.entity_id
JOIN entity_class_asof(c) ec ON ec.id = e.entity_class_id
JOIN parameter_definition_asof(c) pd ON pd.id = l.parameter_definition_id
JOIN alternative_asof(c) a ON a.id = l.alternative_id
LEFT JOIN source_asof(c) s ON l.target_kind = 'source' AND s.id = l.target_id
LEFT JOIN metadata_pair_asof(c) p ON l.target_kind = 'pair' AND p.id = l.target_id
LEFT JOIN metadata_role_asof(c) r ON r.id = l.role_id;
