-- 090_views_resolution.sql — scenario resolution in SQL (SDP Part 2
-- "Scenario and alternative resolution": rank-ordered deterministic
-- last-wins #2409, pre-collapse conflict exposure, two-pass membership
-- resolution with the binding scenario-contents and scenario-diff surfaces).

-- ---------------------------------------------------------------------------
-- Value resolution (whole-value granularity: uniqueness is the key triple,
-- so an alternative's value wins or loses as one unit).

-- every current key triple, with its tier (also feeds the cross-tier audit).
-- `cleared` marks a cleared value (value_kind 'cleared', scalar tier only):
-- the alternative states "no value here". It is a key like any other and
-- takes part in resolution; it is appended last (read-surface rule).
-- @surface: stable
CREATE VIEW value_keys AS
SELECT entity_id, parameter_definition_id, alternative_id, 'scalar' AS tier,
       value_kind = 'cleared' AS cleared
FROM value_scalar WHERE valid_to_commit IS NULL
UNION ALL
SELECT DISTINCT entity_id, parameter_definition_id, alternative_id, 'long', FALSE
FROM value_long WHERE valid_to_commit IS NULL
UNION ALL
SELECT entity_id, parameter_definition_id, alternative_id, 'array', FALSE
FROM value_array;

-- pre-collapse state: every (scenario, entity, parameter) candidate row
-- with its alternative and rank — editors render conflicts from this
-- (#2409 "expose per-alternative pre-collapse state AND the collapsed
-- result").
-- Candidacy requires a CURRENT alternative and scenario row (critique F1):
-- without the currency joins, a half-deleted alternative's values stayed
-- candidates, won by rank, then vanished at the name join — silently hiding
-- the Base value they outranked. With them, a closed-out alternative's
-- values drop out of candidacy and the next rank wins — self-healing; the
-- leftovers still surface in audit_dangling_ref.
-- A cleared value is a candidate like any value (`cleared` TRUE).
-- @surface: stable
CREATE VIEW scenario_value_candidate AS
SELECT sa.scenario_id, vk.entity_id, vk.parameter_definition_id,
       vk.alternative_id, sa.rank, vk.tier, vk.cleared
FROM value_keys vk
JOIN scenario_alternative sa
  ON sa.alternative_id = vk.alternative_id AND sa.valid_to_commit IS NULL
JOIN alternative al ON al.id = vk.alternative_id AND al.valid_to_commit IS NULL
JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL;

-- collapsed result: highest rank wins, deterministically (#2409). A winner
-- with `cleared` TRUE means the scenario has NO value for that entity and
-- parameter: the cleared alternative masks every lower-ranked one. The
-- store never substitutes the definition's default_value (a declared
-- fallback a client may apply as it chooses).
-- Every entity's winner is listed, also an entity inactive in the scenario:
-- join entity_activation_resolved on (scenario_id, entity_id) for activity
-- (resolved_value_rows leaves inactive entities out by default).
-- @surface: stable
CREATE VIEW scenario_value_resolved AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier, cleared
FROM scenario_value_candidate
QUALIFY row_number() OVER (
  PARTITION BY scenario_id, entity_id, parameter_definition_id
  ORDER BY rank DESC) = 1;

-- conflicts: the same (entity, parameter) under >1 selected alternative,
-- before last-wins collapses it — color-coded by editors, never blocked.
-- Explicit columns: `cleared` is appended after n_candidates, so the
-- earlier columns keep their positions (read-surface rule).
-- @surface: stable
CREATE VIEW scenario_value_conflict AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier,
       count(*) OVER (
         PARTITION BY scenario_id, entity_id, parameter_definition_id) AS n_candidates,
       cleared
FROM scenario_value_candidate
QUALIFY n_candidates > 1;

-- (resolved_value_rows is defined after entity_activation_resolved: a macro
-- binds at creation, and it reads the activation rule.)

-- ---------------------------------------------------------------------------
-- Membership resolution, pass 1: base membership
-- (alternative_id NULL, rank 0) overridden by the highest-ranked
-- alternative-scoped row per (scenario, group, member).
-- @surface: stable
CREATE VIEW membership_resolved AS
WITH cand AS (
  SELECT s.id AS scenario_id, m.group_entity_id, m.member_entity_id, m.included, 0::INTEGER AS rank
  FROM membership m
  CROSS JOIN scenario s
  WHERE m.alternative_id IS NULL AND m.valid_to_commit IS NULL AND s.valid_to_commit IS NULL
  UNION ALL
  -- alternative-scoped rows require a current alternative and scenario
  -- (critique F1, same currency rule as value candidacy):
  SELECT sa.scenario_id, m.group_entity_id, m.member_entity_id, m.included, sa.rank
  FROM membership m
  JOIN scenario_alternative sa
    ON sa.alternative_id = m.alternative_id AND sa.valid_to_commit IS NULL
  JOIN alternative al ON al.id = m.alternative_id AND al.valid_to_commit IS NULL
  JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL
  WHERE m.valid_to_commit IS NULL
)
SELECT scenario_id, group_entity_id, member_entity_id, included, rank
FROM cand
QUALIFY row_number() OVER (
  PARTITION BY scenario_id, group_entity_id, member_entity_id
  ORDER BY rank DESC) = 1;

-- transitive flattening of resolved membership (included rows only).
-- Cycle guard: recursive UNION (distinct) computes a fixpoint over the
-- finite (scenario, group, member) pair set, so cycles terminate instead of
-- recursing forever (the accepted-residual-risk guard, SDP Part 2); cycles
-- themselves are surfaced by audit_membership_cycle (120).
-- @surface: stable
CREATE VIEW membership_flat AS
WITH RECURSIVE flat(scenario_id, group_entity_id, member_entity_id) AS (
  SELECT scenario_id, group_entity_id, member_entity_id
  FROM membership_resolved WHERE included
  UNION
  SELECT f.scenario_id, f.group_entity_id, m.member_entity_id
  FROM flat f
  JOIN membership_resolved m
    ON m.scenario_id = f.scenario_id
   AND m.group_entity_id = f.member_entity_id
   AND m.included
)
SELECT * FROM flat;

-- Base-only membership flattening, NOT gated on scenarios (a model must
-- be definable "with everything on Base", and with
-- zero scenarios the scenario-scoped views above are empty — base
-- membership and its cycles would be invisible). Rank-0 rows only.
-- @surface: stable
CREATE VIEW membership_base_flat AS
WITH RECURSIVE flat(group_entity_id, member_entity_id) AS (
  SELECT group_entity_id, member_entity_id
  FROM membership
  WHERE alternative_id IS NULL AND included AND valid_to_commit IS NULL
  UNION
  SELECT f.group_entity_id, m.member_entity_id
  FROM flat f
  JOIN membership m
    ON m.group_entity_id = f.member_entity_id
   AND m.alternative_id IS NULL AND m.included AND m.valid_to_commit IS NULL
)
SELECT * FROM flat;

-- Refinement edges: (coarse, fine) entity pairs that are the same real thing
-- at two resolutions, from the links of the refinement classes. (Decision
-- 13, multifidelity_entity_linking §7: an ESM plant -> its power-system
-- components.) A refinement link is an ordinary 2-D relationship entity (position 1 =
-- coarse, position 2 = fine) of a REFINEMENT CLASS: a class listed in the
-- core property `refinement_classes` (a JSON array of entity_class ids,
-- ascending, e.g. `[12,40]`), which only the core writes
-- (`verbs::set_class_refinement`; Python `db.set_class_refinement`). A
-- class name means nothing here (0.x before the format freeze used the name
-- prefix `realizes`). Structural and scenario-independent (current rows
-- only): it does NOT read entity_activation_resolved, so there is no view
-- cycle. This is a structural resolution, never a value transform:
-- capacity->P_max stays tool-side (invariant 2).
-- The list is parsed without the json extension: the core writes it in
-- exactly this canonical form (digits and commas inside brackets).
-- @surface: stable
CREATE VIEW realizes_edge AS
SELECT ee1.element_entity_id AS coarse_id,
       ee2.element_entity_id AS fine_id
FROM entity r
JOIN entity_class ec ON ec.id = r.entity_class_id AND ec.valid_to_commit IS NULL
JOIN entity_element ee1 ON ee1.entity_id = r.id AND ee1.position = 1 AND ee1.valid_to_commit IS NULL
JOIN entity_element ee2 ON ee2.entity_id = r.id AND ee2.position = 2 AND ee2.valid_to_commit IS NULL
WHERE r.valid_to_commit IS NULL
  AND ec.id IN (SELECT TRY_CAST(unnest(string_split(trim(value, '[]'), ',')) AS BIGINT)
                FROM database_property
                WHERE lower(key) = 'refinement_classes' AND valid_to_commit IS NULL);

-- Group classes: the classes whose entities are groups (they have members,
-- through `membership`). A class is a group class when it is listed in the
-- core property `nodal:group_classes` (a JSON array of entity_class ids, in
-- the canonical form of `refinement_classes`), which only the core writes
-- (`verbs::set_class_group`; Python `db.set_class_group`). Only 0-D classes
-- can be listed. The core refuses a membership row whose group is not of a
-- group class unless the write sets `allow_non_group_class`
-- (`audit_membership_non_group_class` reports such rows). A client offers
-- membership editing on these classes, and shows each of their entities as
-- a group, also an empty one. Current classes only. The resolution views do
-- not read this list: it never changes what membership resolves to.
-- @surface: stable
CREATE VIEW group_classes AS
SELECT ec.id AS class_id, ec.name AS class_name
FROM entity_class ec
WHERE ec.valid_to_commit IS NULL
  AND ec.id IN (SELECT TRY_CAST(unnest(string_split(trim(value, '[]'), ',')) AS BIGINT)
                FROM database_property
                WHERE lower(key) = 'nodal:group_classes' AND valid_to_commit IS NULL);

-- Own activation rows: per (scenario, entity), the entity_alternative row of
-- the highest-ranked current alternative of the scenario. `sid` NULL = every
-- scenario; a scenario id restricts the leaves to that scenario before the
-- window runs (DuckDB does not push a join key or a scalar subquery through
-- the window of a view; the single-scenario reads depend on this).
-- Macro hygiene (all `*_in(sid)` macros): `sid` is inlined, so every alias
-- and CTE name inside carries a distinctive prefix that a caller's
-- expression cannot name (a caller's `s.id` must not rebind to an internal
-- `scenario s`). Pass a constant, NULL, a self-contained scalar subquery, or
-- a column qualified by the caller's own alias.
-- @surface: internal
CREATE MACRO entity_activation_own_in(sid) AS TABLE
SELECT _iao_sa.scenario_id, _iao_ea.entity_id, _iao_ea.active, _iao_sa.rank
FROM entity_alternative _iao_ea
JOIN scenario_alternative _iao_sa
  ON _iao_sa.alternative_id = _iao_ea.alternative_id AND _iao_sa.valid_to_commit IS NULL
JOIN (SELECT _iao_s.id FROM scenario _iao_s
      WHERE _iao_s.valid_to_commit IS NULL AND (sid IS NULL OR _iao_s.id = sid)) _iao_sel
  ON _iao_sel.id = _iao_sa.scenario_id
JOIN alternative _iao_al
  ON _iao_al.id = _iao_ea.alternative_id AND _iao_al.valid_to_commit IS NULL  -- currency (critique F1)
WHERE _iao_ea.valid_to_commit IS NULL
QUALIFY row_number() OVER (
  PARTITION BY _iao_sa.scenario_id, _iao_ea.entity_id ORDER BY _iao_sa.rank DESC) = 1;

-- @surface: internal
CREATE VIEW entity_activation_own AS
SELECT scenario_id, entity_id, active, rank FROM entity_activation_own_in(NULL);

-- Deactivation edges for the pass-2 fixpoint: the
-- ONE directed "deactivates" graph, unifying two edge kinds so the recursive
-- CTE needs a single recursive term (DuckDB allows only one). Membership
-- edges are scenario-scoped; realizes edges are scenario-independent
-- (structural), so they apply in every current scenario — inactive coarse
-- deactivates fine identically in each. Both are the same edge type in the
-- same graph (multifidelity_entity_linking §7.2).
-- @surface: internal
CREATE VIEW deact_edge AS
SELECT scenario_id, group_entity_id AS from_id, member_entity_id AS to_id
FROM membership_resolved WHERE included
UNION ALL
SELECT sc.id, re.coarse_id, re.fine_id
FROM realizes_edge re
CROSS JOIN scenario sc WHERE sc.valid_to_commit IS NULL;

-- Every (N-D entity, element) pair, transitively through nested N-D
-- elements (an element may itself be an N-D entity). Structural: current
-- rows, no scenario. The recursive UNION (distinct) is the cycle guard.
-- @surface: internal
CREATE VIEW entity_element_closure AS
WITH RECURSIVE elem(entity_id, element_id) AS (
  SELECT entity_id, element_entity_id FROM entity_element WHERE valid_to_commit IS NULL
  UNION
  SELECT el.entity_id, ee.element_entity_id
  FROM elem el
  JOIN entity_element ee ON ee.entity_id = el.element_id AND ee.valid_to_commit IS NULL
)
SELECT entity_id, element_id FROM elem;

-- THE activation rule (one definition; entity_activation_resolved,
-- resolved_value_rows and the single-scenario reads all read it): the
-- INACTIVE (scenario, entity) pairs, with why. `sid` NULL = every current
-- scenario, a scenario id = that one (every leaf is filtered before the
-- recursion, so one scenario costs one scenario's work). An entity is
-- inactive in a scenario when:
--   'own'        its own resolved entity_alternative row says inactive;
--   'propagated' (no own row) an own-inactive entity reaches it over
--                resolved membership (group -> member) or refinement
--                (coarse -> fine) edges through entities without an own
--                row. Only an explicit deactivation propagates: a
--                default-inactive entity is NOT a seed (#3010), and an own
--                row is a barrier (own wins);
--   'default'    (no own row, not propagated) its class is not
--                active_by_default;
--   'element'    it is an N-D entity and any of its elements, transitively,
--                is inactive by one of the three rules above (own,
--                propagated or default). This overrides the N-D entity's own
--                active row, and it is not a seed for propagation (spinedb_api
--                scenario filter, filter_by_active_elements; owner decision
--                2026-12-04).
-- Pairs of closed-out entities may appear; readers join current entities.
-- Aliases and CTE names are prefixed `_ia_` (hygiene: see
-- entity_activation_own_in).
-- @surface: internal
CREATE MACRO entity_inactive_in(sid) AS TABLE
WITH RECURSIVE
_ia_sel AS (
  SELECT _ia_s0.id FROM scenario _ia_s0
  WHERE _ia_s0.valid_to_commit IS NULL AND (sid IS NULL OR _ia_s0.id = sid)
),
_ia_own AS (
  SELECT _ia_o0.scenario_id, _ia_o0.entity_id, _ia_o0.active
  FROM entity_activation_own_in(sid) _ia_o0
),
_ia_edge AS (
  SELECT _ia_de0.scenario_id, _ia_de0.from_id, _ia_de0.to_id
  FROM deact_edge _ia_de0
  JOIN _ia_sel _ia_sl0 ON _ia_sl0.id = _ia_de0.scenario_id
),
_ia_deact(scenario_id, entity_id) AS (
  SELECT _ia_o1.scenario_id, _ia_o1.entity_id FROM _ia_own _ia_o1 WHERE NOT _ia_o1.active
  UNION   -- distinct fixpoint = cycle guard (terminates membership AND realizes cycles)
  SELECT _ia_de.scenario_id, _ia_de.to_id
  FROM _ia_deact _ia_d
  JOIN _ia_edge _ia_de
    ON _ia_de.scenario_id = _ia_d.scenario_id AND _ia_de.from_id = _ia_d.entity_id
  WHERE NOT EXISTS (SELECT 1 FROM _ia_own _ia_o2
                    WHERE _ia_o2.scenario_id = _ia_de.scenario_id
                      AND _ia_o2.entity_id = _ia_de.to_id)
),
_ia_base AS (
  -- a seed has its own (inactive) row; a propagated entity has none (barrier)
  SELECT _ia_dd.scenario_id, _ia_dd.entity_id,
         CASE WHEN _ia_o3.entity_id IS NOT NULL THEN 'own' ELSE 'propagated' END AS active_source
  FROM (SELECT DISTINCT _ia_d2.scenario_id, _ia_d2.entity_id FROM _ia_deact _ia_d2) _ia_dd
  LEFT JOIN _ia_own _ia_o3
         ON _ia_o3.scenario_id = _ia_dd.scenario_id AND _ia_o3.entity_id = _ia_dd.entity_id
  UNION ALL
  SELECT _ia_s.id, _ia_e.id, 'default'
  FROM entity _ia_e
  JOIN entity_class _ia_ec
    ON _ia_ec.id = _ia_e.entity_class_id AND _ia_ec.valid_to_commit IS NULL
   AND NOT _ia_ec.active_by_default
  CROSS JOIN _ia_sel _ia_s
  WHERE _ia_e.valid_to_commit IS NULL
    AND NOT EXISTS (SELECT 1 FROM _ia_own _ia_o4
                    WHERE _ia_o4.scenario_id = _ia_s.id AND _ia_o4.entity_id = _ia_e.id)
    AND NOT EXISTS (SELECT 1 FROM _ia_deact _ia_d3
                    WHERE _ia_d3.scenario_id = _ia_s.id AND _ia_d3.entity_id = _ia_e.id)
)
SELECT _ia_b0.scenario_id, _ia_b0.entity_id, _ia_b0.active_source FROM _ia_base _ia_b0
UNION ALL
SELECT DISTINCT _ia_b.scenario_id, _ia_c.entity_id, 'element'
FROM entity_element_closure _ia_c
JOIN _ia_base _ia_b ON _ia_b.entity_id = _ia_c.element_id
WHERE NOT EXISTS (SELECT 1 FROM _ia_base _ia_x
                  WHERE _ia_x.scenario_id = _ia_b.scenario_id
                    AND _ia_x.entity_id = _ia_c.entity_id);

-- Activation per (current scenario, current entity), in
-- entity_activation_resolved's columns, from the one rule
-- (entity_inactive_in); `sid` NULL = every scenario, an id = that one (the
-- fast path for single-scenario reads: scenario_diff, the audits).
-- Aliases prefixed `_iar_` (hygiene: see entity_activation_own_in).
-- @surface: internal
CREATE MACRO entity_activation_resolved_in(sid) AS TABLE
SELECT _iar_s.id AS scenario_id, _iar_e.id AS entity_id,
       _iar_ia.entity_id IS NULL AS active,
       coalesce(_iar_ia.active_source,
                CASE WHEN _iar_own.entity_id IS NOT NULL THEN 'own' ELSE 'default' END) AS active_source
FROM entity _iar_e
JOIN entity_class _iar_ec ON _iar_ec.id = _iar_e.entity_class_id AND _iar_ec.valid_to_commit IS NULL
CROSS JOIN (SELECT _iar_s0.id FROM scenario _iar_s0
            WHERE _iar_s0.valid_to_commit IS NULL AND (sid IS NULL OR _iar_s0.id = sid)) _iar_s
LEFT JOIN entity_inactive_in(sid) _iar_ia
       ON _iar_ia.scenario_id = _iar_s.id AND _iar_ia.entity_id = _iar_e.id
LEFT JOIN entity_activation_own_in(sid) _iar_own
       ON _iar_own.scenario_id = _iar_s.id AND _iar_own.entity_id = _iar_e.id
WHERE _iar_e.valid_to_commit IS NULL;

-- Activation per (current scenario, current entity), from the one rule
-- (entity_inactive_in): `active_source` is 'own', 'propagated', 'default'
-- or 'element' (see there). An entity's own entity_alternative row wins over
-- propagation (deactivation-wins on overlap of groups); absent both, the
-- class's active_by_default applies (which is why clients must not write
-- rows restating the default, #3010); an N-D entity with an inactive element
-- is inactive whatever its own row says. Differences from spinedb_api's
-- scenario filter: a group's explicit deactivation also switches off its
-- members, and refinement links propagate (nodal-db concepts).
-- Computed per scenario (LATERAL over the current scenarios), with
-- scenario_id taken from the outer scenario row, so a filter on scenario_id
-- reaches the per-scenario computation.
-- @surface: stable
CREATE VIEW entity_activation_resolved AS
SELECT _ear_s.id AS scenario_id, _ear_a.entity_id, _ear_a.active, _ear_a.active_source
FROM scenario _ear_s,
     LATERAL entity_activation_resolved_in(_ear_s.id) _ear_a
WHERE _ear_s.valid_to_commit IS NULL;

-- Activation in ONE scenario, by name (case-insensitive, like
-- resolved_value_rows): entity_activation_resolved's columns, in its order,
-- computed for that scenario only (the fast path for a single scenario;
-- the view computes every scenario unless filtered by a constant
-- scenario_id). An unknown name yields no rows. Aliases are prefixed
-- `_eai_` so a caller's correlated argument cannot rebind.
-- @surface: stable
CREATE MACRO entity_activation_in(scenario_name) AS TABLE
SELECT _eai_a.scenario_id, _eai_a.entity_id, _eai_a.active, _eai_a.active_source
FROM entity_activation_resolved_in(coalesce(
       (SELECT _eai_s.id FROM scenario _eai_s
        WHERE _eai_s.valid_to_commit IS NULL
          AND lower(_eai_s.name) = lower(scenario_name)), -1)) _eai_a;

-- resolved long-shape read for one scenario (macro because views take no
-- parameters; joins the collapsed winner back to the canonical rows).
-- A cleared winner yields NO row: the scenario has no value for that entity
-- and parameter (scenario_value_resolved keeps it, with `cleared` TRUE).
-- The values of entities INACTIVE in the scenario (entity_activation_resolved,
-- incl. N-D entities with an inactive element) are left out, as spinedb_api's
-- scenario filter does; `include_inactive := TRUE` keeps them, and the
-- trailing `active` column says which (constant TRUE by default). The
-- inactive set is computed for this one scenario only (entity_inactive_in
-- with its id; -1 for an unknown name, which matches no scenario — NULL
-- would mean every scenario). Cleared and inactive are independent.
-- The ordinal, coordinate and period-end columns are appended after the
-- value columns (read_surface_contract_PLAN A-D3), and `active` after them,
-- so the order of the earlier columns is unchanged. Aliases are prefixed
-- `_rvr_` so a caller's correlated argument (`resolved_value_rows(s.name)`
-- over its own `scenario s`) cannot rebind to an alias inside.
-- @surface: stable
CREATE MACRO resolved_value_rows(scenario_name, include_inactive := FALSE) AS TABLE
WITH _rvr_inactive AS (
  SELECT _rvr_i.entity_id FROM entity_inactive_in(
    coalesce((SELECT _rvr_s.id FROM scenario _rvr_s
              WHERE _rvr_s.valid_to_commit IS NULL
                AND lower(_rvr_s.name) = lower(scenario_name)), -1)) _rvr_i
)
SELECT * FROM (
SELECT _rvr_s.name AS scenario, _rvr_e.name AS entity, _rvr_ec.name AS entity_class,
       _rvr_pd.name AS parameter, _rvr_al.name AS alternative, _rvr_r.rank, _rvr_vr.tier, _rvr_vr.value_kind,
       _rvr_vr.idx1_text, _rvr_vr.idx2_text, _rvr_vr.idx3_text, _rvr_vr.idx4_text,
       _rvr_vr.idx1_ts, _rvr_vr.idx2_ts, _rvr_vr.idx3_ts, _rvr_vr.idx4_ts,
       _rvr_vr.idx1_num, _rvr_vr.idx2_num, _rvr_vr.idx3_num, _rvr_vr.idx4_num,
       _rvr_vr.v_float, _rvr_vr.v_int, _rvr_vr.v_bool, _rvr_vr.v_str, _rvr_vr.v_datetime,
       _rvr_vr.v_dur_months, _rvr_vr.v_dur_micros,
       _rvr_vr.idx1_ordinal, _rvr_vr.idx2_ordinal, _rvr_vr.idx3_ordinal, _rvr_vr.idx4_ordinal,
       _rvr_vr.idx1_coord, _rvr_vr.idx2_coord, _rvr_vr.idx3_coord, _rvr_vr.idx4_coord,
       _rvr_vr.idx1_end_ts, _rvr_vr.idx2_end_ts, _rvr_vr.idx3_end_ts, _rvr_vr.idx4_end_ts,
       _rvr_r.entity_id NOT IN (SELECT _rvr_x.entity_id FROM _rvr_inactive _rvr_x) AS active
FROM scenario_value_resolved _rvr_r
JOIN scenario _rvr_s ON _rvr_s.id = _rvr_r.scenario_id AND _rvr_s.valid_to_commit IS NULL
JOIN value_rows _rvr_vr ON _rvr_vr.entity_id = _rvr_r.entity_id
                  AND _rvr_vr.parameter_definition_id = _rvr_r.parameter_definition_id
                  AND _rvr_vr.alternative_id = _rvr_r.alternative_id
JOIN entity _rvr_e ON _rvr_e.id = _rvr_r.entity_id AND _rvr_e.valid_to_commit IS NULL
JOIN entity_class _rvr_ec ON _rvr_ec.id = _rvr_e.entity_class_id AND _rvr_ec.valid_to_commit IS NULL
JOIN parameter_definition _rvr_pd ON _rvr_pd.id = _rvr_r.parameter_definition_id AND _rvr_pd.valid_to_commit IS NULL
JOIN alternative _rvr_al ON _rvr_al.id = _rvr_r.alternative_id AND _rvr_al.valid_to_commit IS NULL
WHERE lower(_rvr_s.name) = lower(scenario_name) AND NOT _rvr_r.cleared
) _rvr_q WHERE include_inactive OR _rvr_q.active;

-- ---------------------------------------------------------------------------
-- The two binding views of Decision 3 ("they are what makes
-- alternative-scoped membership acceptable"), as parameterized macros.

-- Resolved-scenario-contents: full flattened membership plus activation for
-- one scenario. One row per (entity, containing-group); ungrouped entities
-- appear with NULL group. Model-facing by default (owner decision
-- 2026-12-04, item 3: a model is never handed inactive structure):
-- entities inactive in the scenario are left out; so is a membership in an
-- inactive group; and membership is flattened only through ACTIVE
-- intermediate groups (A ⊃ B ⊃ m with B inactive does not list m in A). An
-- entity left with no active group appears once with NULL group.
-- `include_inactive := TRUE` lists every entity and every flattened
-- membership with its activation, as before (the editor's view). Storage
-- and the membership views (membership_resolved, membership_flat) are
-- unchanged. Activation is computed for this one scenario only
-- (entity_activation_resolved_in). Aliases are prefixed `_sc_`.
-- @surface: stable
CREATE MACRO scenario_contents(scenario_name, include_inactive := FALSE) AS TABLE
WITH RECURSIVE
_sc_sel AS (
  SELECT _sc_s.id FROM scenario _sc_s
  WHERE _sc_s.valid_to_commit IS NULL AND lower(_sc_s.name) = lower(scenario_name)
),
_sc_act AS (
  SELECT _sc_a.entity_id, _sc_a.active, _sc_a.active_source
  FROM entity_activation_resolved_in(coalesce((SELECT _sc_s1.id FROM _sc_sel _sc_s1), -1)) _sc_a
),
_sc_edge AS (
  SELECT _sc_m.group_entity_id, _sc_m.member_entity_id
  FROM membership_resolved _sc_m
  JOIN _sc_sel _sc_s2 ON _sc_s2.id = _sc_m.scenario_id
  WHERE _sc_m.included
),
-- membership_flat for this scenario; by default the recursion passes only
-- through active intermediate groups
_sc_flat(group_entity_id, member_entity_id) AS (
  SELECT _sc_e0.group_entity_id, _sc_e0.member_entity_id FROM _sc_edge _sc_e0
  UNION   -- distinct fixpoint = cycle guard
  SELECT _sc_f.group_entity_id, _sc_e1.member_entity_id
  FROM _sc_flat _sc_f
  JOIN _sc_edge _sc_e1 ON _sc_e1.group_entity_id = _sc_f.member_entity_id
  WHERE include_inactive
     OR EXISTS (SELECT 1 FROM _sc_act _sc_ga0
                WHERE _sc_ga0.entity_id = _sc_f.member_entity_id AND _sc_ga0.active)
)
SELECT _sc_e.name AS entity, _sc_ec.name AS entity_class,
       _sc_act.active, _sc_act.active_source,
       _sc_ge.name AS in_group
FROM _sc_act
JOIN entity _sc_e ON _sc_e.id = _sc_act.entity_id AND _sc_e.valid_to_commit IS NULL
JOIN entity_class _sc_ec ON _sc_ec.id = _sc_e.entity_class_id AND _sc_ec.valid_to_commit IS NULL
LEFT JOIN (SELECT _sc_f2.member_entity_id, _sc_f2.group_entity_id,
                  _sc_ga.active AS group_active
           FROM _sc_flat _sc_f2
           LEFT JOIN _sc_act _sc_ga ON _sc_ga.entity_id = _sc_f2.group_entity_id) _sc_mf
       ON _sc_mf.member_entity_id = _sc_e.id AND (include_inactive OR _sc_mf.group_active)
LEFT JOIN entity _sc_ge ON _sc_ge.id = _sc_mf.group_entity_id AND _sc_ge.valid_to_commit IS NULL
WHERE include_inactive OR _sc_act.active;

-- Scenario-diff: membership/activation delta between two scenarios
-- (Decision 3 rider). Both names must resolve to a current scenario
-- (critique F8): a NULL sid previously made one side empty and rendered a
-- typo as a plausible "everything removed" diff; now a nonexistent name
-- yields the empty result, matching scenario_contents. Activation is
-- computed for the two scenarios only (entity_activation_resolved_in).
-- @surface: stable
CREATE MACRO scenario_diff(scenario_a, scenario_b) AS TABLE
WITH sid AS (
  SELECT
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_a)) AS a,
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_b)) AS b
),
ok AS (SELECT 1 AS ok FROM sid WHERE sid.a IS NOT NULL AND sid.b IS NOT NULL),
ma AS (SELECT group_entity_id, member_entity_id FROM membership_flat, sid, ok WHERE scenario_id = sid.a),
mb AS (SELECT group_entity_id, member_entity_id FROM membership_flat, sid, ok WHERE scenario_id = sid.b),
aa AS (SELECT _sd_a.entity_id, _sd_a.active
       FROM entity_activation_resolved_in(coalesce(
              (SELECT _sd_sa.id FROM scenario _sd_sa WHERE _sd_sa.valid_to_commit IS NULL
                 AND lower(_sd_sa.name) = lower(scenario_a)), -1)) _sd_a, ok),
ab AS (SELECT _sd_b.entity_id, _sd_b.active
       FROM entity_activation_resolved_in(coalesce(
              (SELECT _sd_sb.id FROM scenario _sd_sb WHERE _sd_sb.valid_to_commit IS NULL
                 AND lower(_sd_sb.name) = lower(scenario_b)), -1)) _sd_b, ok)
SELECT 'membership' AS kind,
       ge.name AS group_name, me.name AS entity_name,
       (ma.member_entity_id IS NOT NULL) AS in_a,
       (mb.member_entity_id IS NOT NULL) AS in_b,
       NULL::BOOLEAN AS active_a, NULL::BOOLEAN AS active_b
FROM ma
FULL OUTER JOIN mb ON ma.group_entity_id = mb.group_entity_id
                  AND ma.member_entity_id = mb.member_entity_id
JOIN entity ge ON ge.id = coalesce(ma.group_entity_id, mb.group_entity_id) AND ge.valid_to_commit IS NULL
JOIN entity me ON me.id = coalesce(ma.member_entity_id, mb.member_entity_id) AND me.valid_to_commit IS NULL
WHERE ma.member_entity_id IS NULL OR mb.member_entity_id IS NULL
UNION ALL
SELECT 'activation', NULL, e.name, NULL, NULL, aa.active, ab.active
FROM aa
JOIN ab ON aa.entity_id = ab.entity_id
JOIN entity e ON e.id = aa.entity_id AND e.valid_to_commit IS NULL
WHERE aa.active <> ab.active;
