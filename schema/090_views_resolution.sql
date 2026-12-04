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

-- Own activation rows: per (scenario, entity), the entity_alternative row of
-- the highest-ranked current alternative of the scenario. `sid` NULL = every
-- scenario; a scenario id restricts the leaves to that scenario before the
-- window runs (DuckDB does not push a join key or a scalar subquery through
-- the window of a view; resolved_value_rows depends on this).
-- @surface: internal
CREATE MACRO entity_activation_own_in(sid) AS TABLE
SELECT sa.scenario_id, ea.entity_id, ea.active, sa.rank
FROM entity_alternative ea
JOIN scenario_alternative sa
  ON sa.alternative_id = ea.alternative_id AND sa.valid_to_commit IS NULL
JOIN alternative al ON al.id = ea.alternative_id AND al.valid_to_commit IS NULL  -- currency (critique F1)
WHERE ea.valid_to_commit IS NULL AND (sid IS NULL OR sa.scenario_id = sid)
QUALIFY row_number() OVER (
  PARTITION BY sa.scenario_id, ea.entity_id ORDER BY sa.rank DESC) = 1;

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

-- THE activation rule (one definition; entity_activation_resolved and
-- resolved_value_rows both read it): the INACTIVE (scenario, entity) pairs,
-- with why. `sid` NULL = every current scenario, a scenario id = that one
-- (every leaf is filtered before the recursion, so one scenario costs one
-- scenario's work). An entity is inactive in a scenario when:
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
-- @surface: internal
CREATE MACRO entity_inactive_in(sid) AS TABLE
WITH RECURSIVE
own AS (SELECT scenario_id, entity_id, active FROM entity_activation_own_in(sid)),
edge AS (
  SELECT scenario_id, from_id, to_id FROM deact_edge
  WHERE sid IS NULL OR scenario_id = sid
),
deact(scenario_id, entity_id) AS (
  SELECT scenario_id, entity_id FROM own WHERE NOT active
  UNION   -- distinct fixpoint = cycle guard (terminates membership AND realizes cycles)
  SELECT de.scenario_id, de.to_id
  FROM deact d
  JOIN edge de ON de.scenario_id = d.scenario_id AND de.from_id = d.entity_id
  WHERE NOT EXISTS (SELECT 1 FROM own o
                    WHERE o.scenario_id = de.scenario_id AND o.entity_id = de.to_id)
),
base AS (
  -- a seed has its own (inactive) row; a propagated entity has none (barrier)
  SELECT d.scenario_id, d.entity_id,
         CASE WHEN o.entity_id IS NOT NULL THEN 'own' ELSE 'propagated' END AS active_source
  FROM (SELECT DISTINCT scenario_id, entity_id FROM deact) d
  LEFT JOIN own o ON o.scenario_id = d.scenario_id AND o.entity_id = d.entity_id
  UNION ALL
  SELECT s.id, e.id, 'default'
  FROM entity e
  JOIN entity_class ec
    ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL AND NOT ec.active_by_default
  CROSS JOIN scenario s
  WHERE e.valid_to_commit IS NULL AND s.valid_to_commit IS NULL
    AND (sid IS NULL OR s.id = sid)
    AND NOT EXISTS (SELECT 1 FROM own o WHERE o.scenario_id = s.id AND o.entity_id = e.id)
    AND NOT EXISTS (SELECT 1 FROM deact d WHERE d.scenario_id = s.id AND d.entity_id = e.id)
)
SELECT scenario_id, entity_id, active_source FROM base
UNION ALL
SELECT DISTINCT b.scenario_id, c.entity_id, 'element'
FROM entity_element_closure c
JOIN base b ON b.entity_id = c.element_id
WHERE NOT EXISTS (SELECT 1 FROM base x
                  WHERE x.scenario_id = b.scenario_id AND x.entity_id = c.entity_id);

-- Activation per (current scenario, current entity), from the one rule
-- (entity_inactive_in): `active_source` is 'own', 'propagated', 'default'
-- or 'element' (see there). An entity's own entity_alternative row wins over
-- propagation (deactivation-wins on overlap of groups); absent both, the
-- class's active_by_default applies (which is why clients must not write
-- rows restating the default, #3010); an N-D entity with an inactive element
-- is inactive whatever its own row says. Differences from spinedb_api's
-- scenario filter: a group's explicit deactivation also switches off its
-- members, and refinement links propagate (nodal-db concepts).
-- @surface: stable
CREATE VIEW entity_activation_resolved AS
SELECT s.id AS scenario_id, e.id AS entity_id,
       ia.entity_id IS NULL AS active,
       coalesce(ia.active_source,
                CASE WHEN own.entity_id IS NOT NULL THEN 'own' ELSE 'default' END) AS active_source
FROM entity e
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
CROSS JOIN scenario s
LEFT JOIN entity_inactive_in(NULL) ia
       ON ia.scenario_id = s.id AND ia.entity_id = e.id
LEFT JOIN entity_activation_own own
       ON own.scenario_id = s.id AND own.entity_id = e.id
WHERE e.valid_to_commit IS NULL AND s.valid_to_commit IS NULL;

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
-- so the order of the earlier columns is unchanged.
-- @surface: stable
CREATE MACRO resolved_value_rows(scenario_name, include_inactive := FALSE) AS TABLE
WITH inactive AS (
  SELECT entity_id FROM entity_inactive_in(
    coalesce((SELECT id FROM scenario
              WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_name)), -1))
)
SELECT * FROM (
SELECT s.name AS scenario, e.name AS entity, ec.name AS entity_class,
       pd.name AS parameter, al.name AS alternative, r.rank, vr.tier, vr.value_kind,
       vr.idx1_text, vr.idx2_text, vr.idx3_text, vr.idx4_text,
       vr.idx1_ts, vr.idx2_ts, vr.idx3_ts, vr.idx4_ts,
       vr.idx1_num, vr.idx2_num, vr.idx3_num, vr.idx4_num,
       vr.v_float, vr.v_int, vr.v_bool, vr.v_str, vr.v_datetime,
       vr.v_dur_months, vr.v_dur_micros,
       vr.idx1_ordinal, vr.idx2_ordinal, vr.idx3_ordinal, vr.idx4_ordinal,
       vr.idx1_coord, vr.idx2_coord, vr.idx3_coord, vr.idx4_coord,
       vr.idx1_end_ts, vr.idx2_end_ts, vr.idx3_end_ts, vr.idx4_end_ts,
       r.entity_id NOT IN (SELECT entity_id FROM inactive) AS active
FROM scenario_value_resolved r
JOIN scenario s ON s.id = r.scenario_id AND s.valid_to_commit IS NULL
JOIN value_rows vr ON vr.entity_id = r.entity_id
                  AND vr.parameter_definition_id = r.parameter_definition_id
                  AND vr.alternative_id = r.alternative_id
JOIN entity e ON e.id = r.entity_id AND e.valid_to_commit IS NULL
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
JOIN parameter_definition pd ON pd.id = r.parameter_definition_id AND pd.valid_to_commit IS NULL
JOIN alternative al ON al.id = r.alternative_id AND al.valid_to_commit IS NULL
WHERE lower(s.name) = lower(scenario_name) AND NOT r.cleared
) WHERE include_inactive OR active;

-- ---------------------------------------------------------------------------
-- The two binding views of Decision 3 ("they are what makes
-- alternative-scoped membership acceptable"), as parameterized macros.

-- Resolved-scenario-contents: full flattened membership plus activation for
-- one scenario. One row per (entity, containing-group); ungrouped entities
-- appear with NULL group.
-- @surface: stable
CREATE MACRO scenario_contents(scenario_name) AS TABLE
SELECT e.name AS entity, ec.name AS entity_class,
       act.active, act.active_source,
       ge.name AS in_group
FROM scenario s
JOIN entity_activation_resolved act ON act.scenario_id = s.id
JOIN entity e ON e.id = act.entity_id AND e.valid_to_commit IS NULL
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
LEFT JOIN membership_flat mf
       ON mf.scenario_id = s.id AND mf.member_entity_id = e.id
LEFT JOIN entity ge ON ge.id = mf.group_entity_id AND ge.valid_to_commit IS NULL
WHERE s.valid_to_commit IS NULL AND lower(s.name) = lower(scenario_name);

-- Scenario-diff: membership/activation delta between two scenarios
-- (Decision 3 rider). Both names must resolve to a current scenario
-- (critique F8): a NULL sid previously made one side empty and rendered a
-- typo as a plausible "everything removed" diff; now a nonexistent name
-- yields the empty result, matching scenario_contents.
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
aa AS (SELECT entity_id, active FROM entity_activation_resolved, sid, ok WHERE scenario_id = sid.a),
ab AS (SELECT entity_id, active FROM entity_activation_resolved, sid, ok WHERE scenario_id = sid.b)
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
