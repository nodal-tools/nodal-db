-- 090_views_resolution.sql — scenario resolution in SQL (SDP Part 2
-- "Scenario and alternative resolution": rank-ordered deterministic
-- last-wins #2409, pre-collapse conflict exposure, entity activation with
-- the binding scenario-contents and scenario-diff surfaces). Group
-- membership is stored as N-D entities of membership-role classes and
-- resolves as their activation (element rule); there is no membership
-- resolution of its own.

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

-- The value candidates of scenario_value_candidate for `sid`: NULL = every
-- current scenario; a scenario id = that one, filtered at the scenario
-- scan, before any window over the candidates (a filter on a view's output
-- does not reach through a join to the window, so every scoped reader
-- calls this; engine_rules §13). Aliases prefixed `_svc_` (hygiene: see
-- entity_activation_own_in).
-- @surface: internal
CREATE MACRO scenario_value_candidate_in(sid) AS TABLE
SELECT _svc_sa.scenario_id, _svc_vk.entity_id, _svc_vk.parameter_definition_id,
       _svc_vk.alternative_id, _svc_sa.rank, _svc_vk.tier, _svc_vk.cleared
FROM value_keys _svc_vk
JOIN scenario_alternative _svc_sa
  ON _svc_sa.alternative_id = _svc_vk.alternative_id AND _svc_sa.valid_to_commit IS NULL
JOIN alternative _svc_al
  ON _svc_al.id = _svc_vk.alternative_id AND _svc_al.valid_to_commit IS NULL
JOIN (SELECT _svc_s0.id FROM scenario _svc_s0
      WHERE _svc_s0.valid_to_commit IS NULL AND (sid IS NULL OR _svc_s0.id = sid)) _svc_s
  ON _svc_s.id = _svc_sa.scenario_id;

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
-- Defined by scenario_value_candidate_in (every scenario).
-- @surface: stable
CREATE VIEW scenario_value_candidate AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier, cleared
FROM scenario_value_candidate_in(NULL);

-- The winners of scenario_value_resolved for `sid` (as
-- scenario_value_candidate_in). Aliases prefixed `_svr_`.
-- @surface: internal
CREATE MACRO scenario_value_resolved_in(sid) AS TABLE
SELECT _svr_c.scenario_id, _svr_c.entity_id, _svr_c.parameter_definition_id,
       _svr_c.alternative_id, _svr_c.rank, _svr_c.tier, _svr_c.cleared
FROM scenario_value_candidate_in(sid) _svr_c
QUALIFY row_number() OVER (
  PARTITION BY _svr_c.scenario_id, _svr_c.entity_id, _svr_c.parameter_definition_id
  ORDER BY _svr_c.rank DESC) = 1;

-- collapsed result: highest rank wins, deterministically (#2409). A winner
-- with `cleared` TRUE means the scenario has NO value for that entity and
-- parameter: the cleared alternative masks every lower-ranked one. The
-- store never substitutes the definition's default_value (a declared
-- fallback a client may apply as it chooses).
-- Every entity's winner is listed, also an entity inactive in the scenario:
-- join entity_activation_resolved on (scenario_id, entity_id) for activity
-- (resolved_value_rows leaves inactive entities out by default).
-- Defined by scenario_value_resolved_in (every scenario); a constant
-- `scenario_id` filter on the view still reaches the window.
-- @surface: stable
CREATE VIEW scenario_value_resolved AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier, cleared
FROM scenario_value_resolved_in(NULL);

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

-- Link entities: the current entities of the link classes, the classes
-- whose `entity_class.role` is 'requires' or 'excludes' (set by the core:
-- `CreateClass` / `SetClassRole`, `verbs::set_class_role`, Python
-- `db.set_class_role`, a template's `role:`; a class name means nothing
-- here). A link entity's activation is its own rows only (else its class
-- default): it is never a propagation target and the element rule does not
-- apply to it (entity_inactive_in, entity_element_closure). Found by class
-- (no element joins), so a file without link classes prunes it from the
-- statistics.
-- @surface: internal
CREATE VIEW link_entity AS
SELECT _lk_e.id AS link_id
FROM entity _lk_e
JOIN entity_class _lk_ec
  ON _lk_ec.id = _lk_e.entity_class_id AND _lk_ec.valid_to_commit IS NULL
 AND _lk_ec.role IN ('requires', 'excludes')
WHERE _lk_e.valid_to_commit IS NULL;

-- Links as edges: element 1 is `a_id`, element 2 `b_id`, both current
-- entities (a link whose endpoint is closed, possible only by a raw edit
-- since the core closes the links of a deleted entity, is no edge).
-- Structural and scenario-independent. Whether a link APPLIES in a
-- scenario is the link entity's own activation (its own entity_alternative
-- row, else its class's active_by_default, carried here). What a link
-- means beyond the activation logic (representation, shares, which tool
-- reads which side) is the tools' convention.
-- @surface: internal
CREATE VIEW link_edge AS
SELECT ec.role, r.id AS link_id,
       ee1.element_entity_id AS a_id, ee2.element_entity_id AS b_id,
       ec.active_by_default
FROM entity r
JOIN entity_class ec ON ec.id = r.entity_class_id AND ec.valid_to_commit IS NULL
JOIN entity_element ee1 ON ee1.entity_id = r.id AND ee1.position = 1 AND ee1.valid_to_commit IS NULL
JOIN entity_element ee2 ON ee2.entity_id = r.id AND ee2.position = 2 AND ee2.valid_to_commit IS NULL
JOIN entity ea ON ea.id = ee1.element_entity_id AND ea.valid_to_commit IS NULL
JOIN entity eb ON eb.id = ee2.element_entity_id AND eb.valid_to_commit IS NULL
WHERE r.valid_to_commit IS NULL
  AND ec.role IN ('requires', 'excludes');

-- The links of the 'requires' classes: `entity_id` requires `required_id`
-- (element 1 requires element 2). In a scenario where the link applies, an
-- explicit deactivation of `required_id` (its own inactive row, or one
-- propagated to it) makes `entity_id` inactive unless `entity_id` has its
-- own row (own row wins). Every current link, whether it applies or not:
-- join `link_id` to entity_activation_resolved for that.
-- @surface: stable
CREATE VIEW requires_edge AS
SELECT link_id, a_id AS entity_id, b_id AS required_id
FROM link_edge WHERE role = 'requires';

-- The links of the 'excludes' classes: `entity_id` and `excluded_id`
-- should not both be active in a scenario where the link applies. No
-- effect on resolution; `audit_excludes_violation` reports the scenarios
-- where both are. Every current link, whether it applies or not.
-- @surface: stable
CREATE VIEW excludes_edge AS
SELECT link_id, a_id AS entity_id, b_id AS excluded_id
FROM link_edge WHERE role = 'excludes';

-- Group members: every current entity of a membership-role class
-- ('membership', 'membership_param'), with element 1 as the group and the
-- elements 2..n, in position order, as the member tuple. Structural: no
-- activation (join `link_id` to entity_activation_resolved; a member link
-- follows the element rule, and a group never switches its members off).
-- Only current elements are listed (the core closes the links of a
-- deleted entity).
-- @surface: stable
CREATE VIEW group_member AS
SELECT _gm_e.entity_class_id AS class_id,
       _gm_e.id AS link_id,
       max(_gm_ee.element_entity_id) FILTER (WHERE _gm_ee.position = 1) AS group_entity_id,
       list(_gm_ee.element_entity_id ORDER BY _gm_ee.position)
         FILTER (WHERE _gm_ee.position > 1) AS member_ids,
       list(_gm_m.name ORDER BY _gm_ee.position)
         FILTER (WHERE _gm_ee.position > 1) AS member_names
FROM entity _gm_e
JOIN entity_class _gm_ec
  ON _gm_ec.id = _gm_e.entity_class_id AND _gm_ec.valid_to_commit IS NULL
 AND _gm_ec.role IN ('membership', 'membership_param')
JOIN entity_element _gm_ee
  ON _gm_ee.entity_id = _gm_e.id AND _gm_ee.valid_to_commit IS NULL
JOIN entity _gm_m
  ON _gm_m.id = _gm_ee.element_entity_id AND _gm_m.valid_to_commit IS NULL
WHERE _gm_e.valid_to_commit IS NULL
GROUP BY _gm_e.entity_class_id, _gm_e.id;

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

-- The requires links that APPLY in each selected scenario (`sid` NULL =
-- every current scenario; a scenario id = that one, filtered before the
-- own-row window, engine_rules §13): a link applies when its own resolved
-- entity_alternative row is active, or it has none and its class is
-- active_by_default. Own rows only: a link is never switched off by
-- propagation or by the element rule (that would make the edge set depend
-- on the fixpoint that reads it). The activation rule applies the same
-- test inline to its own materialized own rows (entity_inactive_in: one
-- own-row computation instead of two); the equality test guards both
-- against the oracle. Read by audit_requires_violation. Aliases prefixed
-- `_rei_`.
-- @surface: internal
CREATE MACRO requires_edge_in(sid) AS TABLE
SELECT _rei_s.id AS scenario_id, _rei_l.link_id, _rei_l.a_id AS entity_id,
       _rei_l.b_id AS required_id
FROM link_edge _rei_l
CROSS JOIN (SELECT _rei_s0.id FROM scenario _rei_s0
            WHERE _rei_s0.valid_to_commit IS NULL AND (sid IS NULL OR _rei_s0.id = sid)) _rei_s
LEFT JOIN entity_activation_own_in(sid) _rei_o
       ON _rei_o.scenario_id = _rei_s.id AND _rei_o.entity_id = _rei_l.link_id
WHERE _rei_l.role = 'requires'
  AND coalesce(_rei_o.active, _rei_l.active_by_default);

-- Candidate deactivation edges for the propagation fixpoint: the requires
-- links (required -> requiring entity), the one edge kind that propagates.
-- An edge carries its `link_id` and the class default (`link_default`):
-- entity_inactive_in keeps it only in the scenarios where the link applies
-- (by its own rows), and drops every edge into a link entity (a link's
-- activation is its own rows only). `sid` NULL = every current scenario; a
-- scenario id = that one (engine_rules §13). Aliases prefixed `_dei_`.
-- @surface: internal
CREATE MACRO deact_edge_in(sid) AS TABLE
SELECT _dei_s.id AS scenario_id, _dei_l.b_id AS from_id, _dei_l.a_id AS to_id,
       _dei_l.link_id, _dei_l.active_by_default AS link_default
FROM link_edge _dei_l
CROSS JOIN (SELECT _dei_s0.id FROM scenario _dei_s0
            WHERE _dei_s0.valid_to_commit IS NULL AND (sid IS NULL OR _dei_s0.id = sid)) _dei_s
WHERE _dei_l.role = 'requires';

-- Every current scenario's deactivation edges (deact_edge_in).
-- @surface: internal
CREATE VIEW deact_edge AS
SELECT scenario_id, from_id, to_id, link_id, link_default FROM deact_edge_in(NULL);

-- The element rule's closure: every (N-D entity, element) pair,
-- transitively through nested N-D elements (an element may itself be an
-- N-D entity), for the entities the element rule applies to. Link
-- entities are exempt: their element rows are left out once, when the
-- current rows are MATERIALIZED, so a link is no subject and a path stops
-- at a link element (an entity with a link as an element looks at the
-- link's own activation, not at the link's endpoints). Structural: current
-- rows, no scenario. The recursive UNION (distinct) is the cycle guard
-- (engine_rules §14).
-- @surface: internal
CREATE VIEW entity_element_closure AS
WITH RECURSIVE
_eec_cur AS MATERIALIZED (
  SELECT ee.entity_id, ee.element_entity_id FROM entity_element ee
  WHERE ee.valid_to_commit IS NULL
    AND ee.entity_id NOT IN (SELECT _eec_l.link_id FROM link_entity _eec_l)
),
elem(entity_id, element_id) AS (
  SELECT entity_id, element_entity_id FROM _eec_cur
  UNION
  SELECT el.entity_id, ee.element_entity_id
  FROM elem el
  JOIN _eec_cur ee ON ee.entity_id = el.element_id
)
SELECT entity_id, element_id FROM elem;

-- THE activation rule (one definition; entity_activation_resolved,
-- resolved_value_rows and the single-scenario reads all read it): the
-- INACTIVE (scenario, entity) pairs, with why. `sid` NULL = every current
-- scenario, a scenario id = that one (every leaf is filtered before the
-- recursion, so one scenario costs one scenario's work). An entity is
-- inactive in a scenario when:
--   'own'        its own resolved entity_alternative row says inactive;
--   'propagated' (no own row, not a link) an own-inactive entity reaches
--                it over requires edges (required -> requiring, links that
--                apply in the scenario) through entities without an own
--                row. Only an
--                explicit deactivation propagates: a default-inactive
--                entity is NOT a seed (#3010), and an own row is a barrier
--                (own wins);
--   'default'    (no own row, not propagated) its class is not
--                active_by_default;
--   'element'    it is an N-D entity, not a link, and any of its elements,
--                transitively (not through a link element), is inactive by
--                one of the three rules above (own, propagated or default).
--                This overrides the N-D entity's own active row, and it is
--                not a seed for propagation (spinedb_api scenario filter,
--                filter_by_active_elements; owner decision 2026-12-04).
-- A link entity (class role 'requires' or 'excludes') is inactive only by
-- 'own' or 'default': its activation says whether the link applies.
-- Pairs of closed-out entities may appear; readers join current entities.
-- Cost (engine_rules §13, §14): the own rows and edges are those of the
-- selected scenarios only (`deact_edge_in(sid)`), MATERIALIZED once, and
-- the propagation runs in two stages: the fixpoint (`_ia_reach`, one
-- iteration per level of nesting) follows only the edges into entities
-- that have outgoing edges themselves (`_ia_mid`: required entities that
-- are themselves required-by; the only ones propagation can pass through;
-- on a file without requires links the edge set is empty and the recursion
-- does no work), then one last
-- step over all edges reaches the leaves. The same set as one fixpoint
-- over all edges. Aliases and CTE names are prefixed `_ia_` (hygiene: see
-- entity_activation_own_in).
-- @surface: internal
CREATE MACRO entity_inactive_in(sid) AS TABLE
WITH RECURSIVE
_ia_sel AS (
  SELECT _ia_s0.id FROM scenario _ia_s0
  WHERE _ia_s0.valid_to_commit IS NULL AND (sid IS NULL OR _ia_s0.id = sid)
),
_ia_own AS MATERIALIZED (
  SELECT _ia_o0.scenario_id, _ia_o0.entity_id, _ia_o0.active
  FROM entity_activation_own_in(sid) _ia_o0
),
-- the edges that count: requires edges whose link applies (its own row,
-- else its class default: requires_edge_in's test, on the own rows above);
-- never into a link entity
_ia_edge AS MATERIALIZED (
  SELECT _ia_de0.scenario_id, _ia_de0.from_id, _ia_de0.to_id
  FROM deact_edge_in(sid) _ia_de0
  LEFT JOIN _ia_own _ia_lo
         ON _ia_lo.scenario_id = _ia_de0.scenario_id AND _ia_lo.entity_id = _ia_de0.link_id
  WHERE coalesce(_ia_lo.active, _ia_de0.link_default)
    AND _ia_de0.to_id NOT IN (SELECT _ia_lk.link_id FROM link_entity _ia_lk)
),
-- edges into entities that have edges out and no own row (an own row is
-- a barrier): the only steps the fixpoint needs
_ia_mid AS MATERIALIZED (
  SELECT _ia_de1.scenario_id, _ia_de1.from_id, _ia_de1.to_id
  FROM _ia_edge _ia_de1
  WHERE _ia_de1.to_id IN (SELECT _ia_de2.from_id FROM _ia_edge _ia_de2)
    AND NOT EXISTS (SELECT 1 FROM _ia_own _ia_o2
                    WHERE _ia_o2.scenario_id = _ia_de1.scenario_id
                      AND _ia_o2.entity_id = _ia_de1.to_id)
),
_ia_reach(scenario_id, entity_id) AS (
  SELECT _ia_o1.scenario_id, _ia_o1.entity_id FROM _ia_own _ia_o1 WHERE NOT _ia_o1.active
  UNION   -- distinct fixpoint = cycle guard (terminates requires cycles)
  SELECT _ia_de.scenario_id, _ia_de.to_id
  FROM _ia_reach _ia_d
  JOIN _ia_mid _ia_de
    ON _ia_de.scenario_id = _ia_d.scenario_id AND _ia_de.from_id = _ia_d.entity_id
),
-- the seeds and every entity they deactivate: the fixpoint plus one last
-- step over all edges (into entities without an own row)
_ia_deact AS MATERIALIZED (
  SELECT _ia_r0.scenario_id, _ia_r0.entity_id FROM _ia_reach _ia_r0
  UNION
  SELECT _ia_de3.scenario_id, _ia_de3.to_id
  FROM _ia_reach _ia_r1
  JOIN _ia_edge _ia_de3
    ON _ia_de3.scenario_id = _ia_r1.scenario_id AND _ia_de3.from_id = _ia_r1.entity_id
  WHERE NOT EXISTS (SELECT 1 FROM _ia_own _ia_o5
                    WHERE _ia_o5.scenario_id = _ia_de3.scenario_id
                      AND _ia_o5.entity_id = _ia_de3.to_id)
),
_ia_base AS (
  -- a seed has its own (inactive) row; a propagated entity has none (barrier)
  SELECT _ia_dd.scenario_id, _ia_dd.entity_id,
         CASE WHEN _ia_o3.entity_id IS NOT NULL THEN 'own' ELSE 'propagated' END AS active_source
  FROM _ia_deact _ia_dd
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
-- propagation; absent both, the class's active_by_default applies (which is
-- why clients must not write rows restating the default, #3010); an N-D
-- entity with an inactive element is inactive whatever its own row says
-- (membership links included: a group switched off drops its links, not
-- its members). Differences from spinedb_api's scenario filter: requires
-- links propagate, and links are exempt from the element rule (nodal-db
-- concepts).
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
-- over its own `scenario s`) cannot rebind to an alias inside. The values
-- are resolved for this one scenario only (scenario_value_resolved_in;
-- engine_rules §13). The value rows are a MATERIALIZED CTE (`_rvr_v`, the
-- entity id carried as `_rvr_eid` and dropped from the output) and the
-- activation is applied to them afterwards: the fence keeps the activation
-- subplan's estimates out of the value join's plan (without it the link
-- roles' applicability subplan made this read ~10-15 % slower on a file
-- with no links at all; specs/link_roles_REVIEW.md P1).
-- @surface: stable
CREATE MACRO resolved_value_rows(scenario_name, include_inactive := FALSE) AS TABLE
WITH _rvr_inactive AS (
  SELECT _rvr_i.entity_id FROM entity_inactive_in(
    coalesce((SELECT _rvr_s.id FROM scenario _rvr_s
              WHERE _rvr_s.valid_to_commit IS NULL
                AND lower(_rvr_s.name) = lower(scenario_name)), -1)) _rvr_i
),
_rvr_v AS MATERIALIZED (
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
       _rvr_r.entity_id AS _rvr_eid
FROM scenario_value_resolved_in(coalesce(
       (SELECT _rvr_s1.id FROM scenario _rvr_s1
        WHERE _rvr_s1.valid_to_commit IS NULL
          AND lower(_rvr_s1.name) = lower(scenario_name)), -1)) _rvr_r
JOIN scenario _rvr_s ON _rvr_s.id = _rvr_r.scenario_id AND _rvr_s.valid_to_commit IS NULL
JOIN value_rows _rvr_vr ON _rvr_vr.entity_id = _rvr_r.entity_id
                  AND _rvr_vr.parameter_definition_id = _rvr_r.parameter_definition_id
                  AND _rvr_vr.alternative_id = _rvr_r.alternative_id
JOIN entity _rvr_e ON _rvr_e.id = _rvr_r.entity_id AND _rvr_e.valid_to_commit IS NULL
JOIN entity_class _rvr_ec ON _rvr_ec.id = _rvr_e.entity_class_id AND _rvr_ec.valid_to_commit IS NULL
JOIN parameter_definition _rvr_pd ON _rvr_pd.id = _rvr_r.parameter_definition_id AND _rvr_pd.valid_to_commit IS NULL
JOIN alternative _rvr_al ON _rvr_al.id = _rvr_r.alternative_id AND _rvr_al.valid_to_commit IS NULL
WHERE lower(_rvr_s.name) = lower(scenario_name) AND NOT _rvr_r.cleared
)
SELECT * FROM (
SELECT _rvr_v.* EXCLUDE (_rvr_eid),
       _rvr_v._rvr_eid NOT IN (SELECT _rvr_x.entity_id FROM _rvr_inactive _rvr_x) AS active
FROM _rvr_v) _rvr_q WHERE include_inactive OR _rvr_q.active;

-- ---------------------------------------------------------------------------
-- The two binding scenario views of Decision 3, as parameterized macros.

-- Resolved-scenario-contents: every current entity with its activation in
-- one scenario. Membership links (entities of membership-role classes)
-- appear as entities of their class, like any entity. Model-facing by
-- default (owner decision 2026-12-04, item 3: a model is never handed
-- inactive structure): entities inactive in the scenario are left out;
-- `include_inactive := TRUE` lists every entity with its activation (the
-- editor's view). Activation is computed for this one scenario only
-- (entity_activation_resolved_in), MATERIALIZED: a correlated call
-- (`LATERAL scenario_contents(s.name)`) with the activation inlined hits
-- a DuckDB 2.0 binder error. Aliases are prefixed `_sc_`.
-- @surface: stable
CREATE MACRO scenario_contents(scenario_name, include_inactive := FALSE) AS TABLE
WITH _sc_sel AS (
  SELECT _sc_s.id FROM scenario _sc_s
  WHERE _sc_s.valid_to_commit IS NULL AND lower(_sc_s.name) = lower(scenario_name)
),
_sc_act AS MATERIALIZED (
  SELECT _sc_a.entity_id, _sc_a.active, _sc_a.active_source
  FROM entity_activation_resolved_in(coalesce((SELECT _sc_s1.id FROM _sc_sel _sc_s1), -1)) _sc_a
)
SELECT _sc_e.name AS entity, _sc_ec.name AS entity_class,
       _sc_act.active, _sc_act.active_source
FROM _sc_act
JOIN entity _sc_e ON _sc_e.id = _sc_act.entity_id AND _sc_e.valid_to_commit IS NULL
JOIN entity_class _sc_ec ON _sc_ec.id = _sc_e.entity_class_id AND _sc_ec.valid_to_commit IS NULL
WHERE include_inactive OR _sc_act.active;

-- Scenario-diff: the activation delta between two scenarios (Decision 3
-- rider): one row per current entity whose activation differs. The class
-- is listed because derived link names repeat across classes; membership
-- changes show as activation changes of membership links. Both names must
-- resolve to a current scenario (critique F8): a nonexistent name yields
-- the empty result, matching scenario_contents. Activation is computed for
-- the two scenarios only (entity_activation_resolved_in).
-- @surface: stable
CREATE MACRO scenario_diff(scenario_a, scenario_b) AS TABLE
WITH sid AS (
  SELECT
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_a)) AS a,
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_b)) AS b
),
ok AS (SELECT 1 AS ok FROM sid WHERE sid.a IS NOT NULL AND sid.b IS NOT NULL),
aa AS (SELECT _sd_a.entity_id, _sd_a.active
       FROM entity_activation_resolved_in(coalesce(
              (SELECT _sd_sa.id FROM scenario _sd_sa WHERE _sd_sa.valid_to_commit IS NULL
                 AND lower(_sd_sa.name) = lower(scenario_a)), -1)) _sd_a, ok),
ab AS (SELECT _sd_b.entity_id, _sd_b.active
       FROM entity_activation_resolved_in(coalesce(
              (SELECT _sd_sb.id FROM scenario _sd_sb WHERE _sd_sb.valid_to_commit IS NULL
                 AND lower(_sd_sb.name) = lower(scenario_b)), -1)) _sd_b, ok)
SELECT ec.name AS entity_class, e.name AS entity, aa.active AS active_a, ab.active AS active_b
FROM aa
JOIN ab ON aa.entity_id = ab.entity_id
JOIN entity e ON e.id = aa.entity_id AND e.valid_to_commit IS NULL
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
WHERE aa.active <> ab.active;
