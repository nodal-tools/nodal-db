-- FROZEN pre-change scenario resolution (main 2086c15, before
-- membership_resolution_perf): the value, membership, activation and
-- contents views and macros of 090, and the audits of 100 and 120 that read them,
-- verbatim except that each is a TEMP object named *_old that reads the
-- other *_old objects (unchanged objects, such as membership_in_group_class
-- and entity_activation_own_in, are read from the file). The equality
-- oracle of tests/resolution_equality.rs (invariant 2: the rewritten
-- resolution must return identical rows). Never edit it to make a test
-- pass: a difference is drift in the new text.
--
-- ONE DELIBERATE SEMANTIC UPDATE (branch link-roles, 2026-12-18,
-- specs/link_roles_PLAN.md; owner decisions): the role `refinement`
-- (coarse -> fine) became `requires` (a requires b: b -> a), links apply
-- per their own rows only (else the class default), link entities are
-- never propagation targets and are exempt from the element rule (whose
-- closure stops at a link), and the role `excludes` adds an advisory
-- audit. The parts written for that, in the same plain style (raw tables,
-- one fixpoint over every edge), are marked `-- LINK ROLES`:
-- link_entity_old, link_old, requires_edge_old, excludes_edge_old,
-- requires_edge_applies_old, deact_edge_old (now the candidate edges with
-- the link and its class default, as deact_edge_in returns them),
-- applied_edge_old (what the fixpoint follows), entity_element_closure_old,
-- audit_requires_cycle_old (replacing audit_realizes_cycle_old),
-- audit_excludes_violation_old and audit_requires_violation_old.
-- Everything else is unchanged.

CREATE OR REPLACE TEMP VIEW scenario_value_candidate_old AS
SELECT sa.scenario_id, vk.entity_id, vk.parameter_definition_id,
       vk.alternative_id, sa.rank, vk.tier, vk.cleared
FROM value_keys vk
JOIN scenario_alternative sa
  ON sa.alternative_id = vk.alternative_id AND sa.valid_to_commit IS NULL
JOIN alternative al ON al.id = vk.alternative_id AND al.valid_to_commit IS NULL
JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL;

CREATE OR REPLACE TEMP VIEW scenario_value_resolved_old AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier, cleared
FROM scenario_value_candidate_old
QUALIFY row_number() OVER (
  PARTITION BY scenario_id, entity_id, parameter_definition_id
  ORDER BY rank DESC) = 1;

CREATE OR REPLACE TEMP VIEW scenario_value_conflict_old AS
SELECT scenario_id, entity_id, parameter_definition_id, alternative_id, rank, tier,
       count(*) OVER (
         PARTITION BY scenario_id, entity_id, parameter_definition_id) AS n_candidates,
       cleared
FROM scenario_value_candidate_old
QUALIFY n_candidates > 1;

CREATE OR REPLACE TEMP VIEW membership_resolved_old AS
WITH cand AS (
  SELECT s.id AS scenario_id, m.group_entity_id, m.member_entity_id, m.included, 0::INTEGER AS rank
  FROM membership_in_group_class m
  CROSS JOIN scenario s
  WHERE m.alternative_id IS NULL AND s.valid_to_commit IS NULL
  UNION ALL
  -- alternative-scoped rows require a current alternative and scenario
  -- (critique F1, same currency rule as value candidacy):
  SELECT sa.scenario_id, m.group_entity_id, m.member_entity_id, m.included, sa.rank
  FROM membership_in_group_class m
  JOIN scenario_alternative sa
    ON sa.alternative_id = m.alternative_id AND sa.valid_to_commit IS NULL
  JOIN alternative al ON al.id = m.alternative_id AND al.valid_to_commit IS NULL
  JOIN scenario s ON s.id = sa.scenario_id AND s.valid_to_commit IS NULL
)
SELECT scenario_id, group_entity_id, member_entity_id, included, rank
FROM cand
QUALIFY row_number() OVER (
  PARTITION BY scenario_id, group_entity_id, member_entity_id
  ORDER BY rank DESC) = 1;

CREATE OR REPLACE TEMP VIEW membership_flat_old AS
WITH RECURSIVE flat(scenario_id, group_entity_id, member_entity_id) AS (
  SELECT scenario_id, group_entity_id, member_entity_id
  FROM membership_resolved_old WHERE included
  UNION
  SELECT f.scenario_id, f.group_entity_id, m.member_entity_id
  FROM flat f
  JOIN membership_resolved_old m
    ON m.scenario_id = f.scenario_id
   AND m.group_entity_id = f.member_entity_id
   AND m.included
)
SELECT * FROM flat;

CREATE OR REPLACE TEMP VIEW membership_base_flat_old AS
WITH RECURSIVE
_mb_base AS (
  SELECT group_entity_id, member_entity_id
  FROM membership_in_group_class
  WHERE alternative_id IS NULL AND included
),
flat(group_entity_id, member_entity_id) AS (
  SELECT group_entity_id, member_entity_id FROM _mb_base
  UNION
  SELECT f.group_entity_id, m.member_entity_id
  FROM flat f
  JOIN _mb_base m ON m.group_entity_id = f.member_entity_id
)
SELECT * FROM flat;

-- LINK ROLES: the link entities (current entities of a requires/excludes
-- class): exempt from propagation and from the element rule
CREATE OR REPLACE TEMP VIEW link_entity_old AS
SELECT e.id AS link_id FROM entity e
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
WHERE e.valid_to_commit IS NULL AND ec.role IN ('requires', 'excludes');

-- LINK ROLES: every current link with both endpoints current
CREATE OR REPLACE TEMP VIEW link_old AS
SELECT ec.role, r.id AS link_id, ee1.element_entity_id AS a_id,
       ee2.element_entity_id AS b_id, ec.active_by_default
FROM entity r
JOIN entity_class ec ON ec.id = r.entity_class_id AND ec.valid_to_commit IS NULL
JOIN entity_element ee1 ON ee1.entity_id = r.id AND ee1.position = 1 AND ee1.valid_to_commit IS NULL
JOIN entity_element ee2 ON ee2.entity_id = r.id AND ee2.position = 2 AND ee2.valid_to_commit IS NULL
WHERE r.valid_to_commit IS NULL AND ec.role IN ('requires', 'excludes')
  AND ee1.element_entity_id IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
  AND ee2.element_entity_id IN (SELECT id FROM entity WHERE valid_to_commit IS NULL);

-- LINK ROLES
CREATE OR REPLACE TEMP VIEW requires_edge_old AS
SELECT link_id, a_id AS entity_id, b_id AS required_id FROM link_old WHERE role = 'requires';

-- LINK ROLES
CREATE OR REPLACE TEMP VIEW excludes_edge_old AS
SELECT link_id, a_id AS entity_id, b_id AS excluded_id FROM link_old WHERE role = 'excludes';

-- LINK ROLES: a requires link applies in a scenario by its own row, else
-- its class default
CREATE OR REPLACE TEMP VIEW requires_edge_applies_old AS
SELECT sc.id AS scenario_id, l.link_id, l.a_id AS entity_id, l.b_id AS required_id
FROM link_old l
CROSS JOIN scenario sc
LEFT JOIN entity_activation_own o ON o.scenario_id = sc.id AND o.entity_id = l.link_id
WHERE sc.valid_to_commit IS NULL AND l.role = 'requires'
  AND coalesce(o.active, l.active_by_default);

-- LINK ROLES: candidate edges; requires edges (required -> requiring) carry
-- their link and its class default
CREATE OR REPLACE TEMP VIEW deact_edge_old AS
SELECT scenario_id, group_entity_id AS from_id, member_entity_id AS to_id,
       NULL::BIGINT AS link_id, NULL::BOOLEAN AS link_default
FROM membership_resolved_old WHERE included
UNION ALL
SELECT sc.id, l.b_id, l.a_id, l.link_id, l.active_by_default
FROM link_old l CROSS JOIN scenario sc
WHERE sc.valid_to_commit IS NULL AND l.role = 'requires';

-- LINK ROLES: the edges the fixpoint follows: membership, and requires
-- links that apply; never into a link
CREATE OR REPLACE TEMP VIEW applied_edge_old AS
SELECT * FROM (
  SELECT scenario_id, group_entity_id AS from_id, member_entity_id AS to_id
  FROM membership_resolved_old WHERE included
  UNION ALL
  SELECT scenario_id, required_id, entity_id FROM requires_edge_applies_old
)
WHERE to_id NOT IN (SELECT link_id FROM link_entity_old);

-- LINK ROLES: links are not subjects, and a path stops at a link element
CREATE OR REPLACE TEMP VIEW entity_element_closure_old AS
WITH RECURSIVE elem(entity_id, element_id) AS (
  SELECT entity_id, element_entity_id FROM entity_element
  WHERE valid_to_commit IS NULL AND entity_id NOT IN (SELECT link_id FROM link_entity_old)
  UNION
  SELECT el.entity_id, ee.element_entity_id
  FROM elem el
  JOIN entity_element ee ON ee.entity_id = el.element_id AND ee.valid_to_commit IS NULL
  WHERE el.element_id NOT IN (SELECT link_id FROM link_entity_old)
)
SELECT entity_id, element_id FROM elem;

CREATE OR REPLACE TEMP MACRO entity_inactive_in_old(sid) AS TABLE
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
  FROM applied_edge_old _ia_de0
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
FROM entity_element_closure_old _ia_c
JOIN _ia_base _ia_b ON _ia_b.entity_id = _ia_c.element_id
WHERE NOT EXISTS (SELECT 1 FROM _ia_base _ia_x
                  WHERE _ia_x.scenario_id = _ia_b.scenario_id
                    AND _ia_x.entity_id = _ia_c.entity_id);

CREATE OR REPLACE TEMP MACRO entity_activation_resolved_in_old(sid) AS TABLE
SELECT _iar_s.id AS scenario_id, _iar_e.id AS entity_id,
       _iar_ia.entity_id IS NULL AS active,
       coalesce(_iar_ia.active_source,
                CASE WHEN _iar_own.entity_id IS NOT NULL THEN 'own' ELSE 'default' END) AS active_source
FROM entity _iar_e
JOIN entity_class _iar_ec ON _iar_ec.id = _iar_e.entity_class_id AND _iar_ec.valid_to_commit IS NULL
CROSS JOIN (SELECT _iar_s0.id FROM scenario _iar_s0
            WHERE _iar_s0.valid_to_commit IS NULL AND (sid IS NULL OR _iar_s0.id = sid)) _iar_s
LEFT JOIN entity_inactive_in_old(sid) _iar_ia
       ON _iar_ia.scenario_id = _iar_s.id AND _iar_ia.entity_id = _iar_e.id
LEFT JOIN entity_activation_own_in(sid) _iar_own
       ON _iar_own.scenario_id = _iar_s.id AND _iar_own.entity_id = _iar_e.id
WHERE _iar_e.valid_to_commit IS NULL;

CREATE OR REPLACE TEMP VIEW entity_activation_resolved_old AS
SELECT _ear_s.id AS scenario_id, _ear_a.entity_id, _ear_a.active, _ear_a.active_source
FROM scenario _ear_s,
     LATERAL entity_activation_resolved_in_old(_ear_s.id) _ear_a
WHERE _ear_s.valid_to_commit IS NULL;

CREATE OR REPLACE TEMP MACRO entity_activation_in_old(scenario_name) AS TABLE
SELECT _eai_a.scenario_id, _eai_a.entity_id, _eai_a.active, _eai_a.active_source
FROM entity_activation_resolved_in_old(coalesce(
       (SELECT _eai_s.id FROM scenario _eai_s
        WHERE _eai_s.valid_to_commit IS NULL
          AND lower(_eai_s.name) = lower(scenario_name)), -1)) _eai_a;

CREATE OR REPLACE TEMP MACRO resolved_value_rows_old(scenario_name, include_inactive := FALSE) AS TABLE
WITH _rvr_inactive AS (
  SELECT _rvr_i.entity_id FROM entity_inactive_in_old(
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
FROM scenario_value_resolved_old _rvr_r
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

CREATE OR REPLACE TEMP MACRO scenario_contents_old(scenario_name, include_inactive := FALSE) AS TABLE
WITH RECURSIVE
_sc_sel AS (
  SELECT _sc_s.id FROM scenario _sc_s
  WHERE _sc_s.valid_to_commit IS NULL AND lower(_sc_s.name) = lower(scenario_name)
),
_sc_act AS (
  SELECT _sc_a.entity_id, _sc_a.active, _sc_a.active_source
  FROM entity_activation_resolved_in_old(coalesce((SELECT _sc_s1.id FROM _sc_sel _sc_s1), -1)) _sc_a
),
_sc_edge AS (
  SELECT _sc_m.group_entity_id, _sc_m.member_entity_id
  FROM membership_resolved_old _sc_m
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

CREATE OR REPLACE TEMP MACRO scenario_diff_old(scenario_a, scenario_b) AS TABLE
WITH sid AS (
  SELECT
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_a)) AS a,
    (SELECT id FROM scenario WHERE valid_to_commit IS NULL AND lower(name) = lower(scenario_b)) AS b
),
ok AS (SELECT 1 AS ok FROM sid WHERE sid.a IS NOT NULL AND sid.b IS NOT NULL),
ma AS (SELECT group_entity_id, member_entity_id FROM membership_flat_old, sid, ok WHERE scenario_id = sid.a),
mb AS (SELECT group_entity_id, member_entity_id FROM membership_flat_old, sid, ok WHERE scenario_id = sid.b),
aa AS (SELECT _sd_a.entity_id, _sd_a.active
       FROM entity_activation_resolved_in_old(coalesce(
              (SELECT _sd_sa.id FROM scenario _sd_sa WHERE _sd_sa.valid_to_commit IS NULL
                 AND lower(_sd_sa.name) = lower(scenario_a)), -1)) _sd_a, ok),
ab AS (SELECT _sd_b.entity_id, _sd_b.active
       FROM entity_activation_resolved_in_old(coalesce(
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

CREATE OR REPLACE TEMP VIEW audit_missing_required_value_old AS
SELECT act.scenario_id, s.name AS scenario, e.id AS entity_id, e.name AS entity,
       pd.id AS parameter_definition_id, pd.name AS parameter
FROM entity e
JOIN parameter_definition pd
  ON pd.entity_class_id = e.entity_class_id AND pd.required AND pd.valid_to_commit IS NULL
JOIN entity_activation_resolved_old act ON act.entity_id = e.id AND act.active
JOIN scenario s ON s.id = act.scenario_id AND s.valid_to_commit IS NULL
WHERE e.valid_to_commit IS NULL
  AND EXISTS (SELECT 1 FROM scenario_alternative sa
              WHERE sa.scenario_id = act.scenario_id AND sa.valid_to_commit IS NULL)
  AND NOT EXISTS (SELECT 1 FROM scenario_value_resolved_old r
                  WHERE r.scenario_id = act.scenario_id
                    AND r.entity_id = e.id
                    AND r.parameter_definition_id = pd.id
                    AND NOT r.cleared)
  AND NOT EXISTS (SELECT 1 FROM definition_value_scalar d
                  WHERE d.parameter_definition_id = pd.id
                    AND d.slot = 'default_value' AND d.valid_to_commit IS NULL)
  AND NOT EXISTS (SELECT 1 FROM definition_value_long d
                  WHERE d.parameter_definition_id = pd.id
                    AND d.slot = 'default_value' AND d.valid_to_commit IS NULL)
  AND NOT EXISTS (SELECT 1 FROM definition_value_array d
                  WHERE d.parameter_definition_id = pd.id
                    AND d.slot = 'default_value' AND d.valid_to_commit IS NULL);

CREATE OR REPLACE TEMP VIEW audit_required_class_empty_old AS
SELECT s.id AS scenario_id, s.name AS scenario,
       ec.id AS entity_class_id, ec.name AS entity_class
FROM entity_class ec
CROSS JOIN scenario s
WHERE ec.required AND ec.valid_to_commit IS NULL AND s.valid_to_commit IS NULL
  AND NOT EXISTS (SELECT 1
                  FROM entity e
                  JOIN entity_activation_resolved_old act
                    ON act.entity_id = e.id AND act.scenario_id = s.id AND act.active
                  WHERE e.entity_class_id = ec.id AND e.valid_to_commit IS NULL);

CREATE OR REPLACE TEMP VIEW audit_membership_cycle_old AS
SELECT scenario_id, group_entity_id AS entity_id
FROM membership_flat_old
WHERE group_entity_id = member_entity_id
UNION ALL
SELECT NULL::BIGINT, group_entity_id
FROM membership_base_flat_old
WHERE group_entity_id = member_entity_id;

-- LINK ROLES (replaces audit_realizes_cycle_old)
CREATE OR REPLACE TEMP VIEW audit_requires_cycle_old AS
WITH RECURSIVE edge AS (
  -- links whose `a` is a link never propagate
  SELECT entity_id, required_id FROM requires_edge_old
  WHERE entity_id NOT IN (SELECT link_id FROM link_entity_old)
),
reach(entity_id, required_id) AS (
  SELECT entity_id, required_id FROM edge
  UNION
  SELECT r.entity_id, e.required_id
  FROM reach r JOIN edge e ON e.entity_id = r.required_id
)
SELECT entity_id FROM reach WHERE entity_id = required_id;

-- LINK ROLES: an excludes link that applies (the link entity is active)
-- with both entities active
CREATE OR REPLACE TEMP VIEW audit_excludes_violation_old AS
SELECT s.id AS scenario_id, x.link_id, x.entity_id, x.excluded_id
FROM excludes_edge_old x
CROSS JOIN scenario s
JOIN entity_activation_resolved_old al ON al.scenario_id = s.id AND al.entity_id = x.link_id AND al.active
JOIN entity_activation_resolved_old aa ON aa.scenario_id = s.id AND aa.entity_id = x.entity_id AND aa.active
JOIN entity_activation_resolved_old ab ON ab.scenario_id = s.id AND ab.entity_id = x.excluded_id AND ab.active
WHERE s.valid_to_commit IS NULL;

-- LINK ROLES: a requires link that applies with the requiring entity
-- active and the required one inactive (any reason)
CREATE OR REPLACE TEMP VIEW audit_requires_violation_old AS
SELECT r.scenario_id, r.link_id, r.entity_id, r.required_id
FROM requires_edge_applies_old r
JOIN entity_activation_resolved_old aa ON aa.scenario_id = r.scenario_id AND aa.entity_id = r.entity_id AND aa.active
JOIN entity_activation_resolved_old ab ON ab.scenario_id = r.scenario_id AND ab.entity_id = r.required_id AND NOT ab.active;
