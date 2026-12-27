-- 120_views_audit.sql — validation and health views (VMP Part 7 "Views, not
-- blocks"; SDP Part 2 "Validation philosophy": enforce structure at entry,
-- color-code everything else, never hard-block editing). Also the
-- referential-integrity fallback for FK intent DuckDB cannot enforce on
-- versioned tables (deviation D1).

-- ---------------------------------------------------------------------------
-- Referential integrity (FK-intent fallback): current rows referencing ids
-- with no current row in the target table.
-- @surface: advisory
CREATE VIEW audit_dangling_ref AS
SELECT 'entity' AS src_table, 'id=' || id AS src_key,
       'entity_class' AS ref_table, entity_class_id AS ref_id
FROM entity WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_class_dimension', 'class=' || entity_class_id || ',pos=' || position, 'entity_class', entity_class_id
FROM entity_class_dimension WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_class_dimension', 'class=' || entity_class_id || ',pos=' || position, 'entity_class', dimension_class_id
FROM entity_class_dimension WHERE valid_to_commit IS NULL AND dimension_class_id IS NOT NULL
  AND dimension_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_class_dimension', 'class=' || entity_class_id || ',pos=' || position, 'class_set', dimension_class_set_id
FROM entity_class_dimension WHERE valid_to_commit IS NULL AND dimension_class_set_id IS NOT NULL
  AND dimension_class_set_id NOT IN (SELECT id FROM class_set WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'class_set_member', 'set=' || class_set_id, 'class_set', class_set_id
FROM class_set_member WHERE valid_to_commit IS NULL
  AND class_set_id NOT IN (SELECT id FROM class_set WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'class_set_member', 'set=' || class_set_id, 'entity_class', member_class_id
FROM class_set_member WHERE valid_to_commit IS NULL
  AND member_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'relevance_rule', 'class=' || entity_class_id || ',pos=' || positions, 'entity_class', entity_class_id
FROM relevance_rule WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'relevance_rule', 'class=' || entity_class_id || ',pos=' || positions, 'entity_class', target_class_id
FROM relevance_rule WHERE valid_to_commit IS NULL
  AND target_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
-- the FK-enforced import intent of #1015 lands here (deviation D1)
SELECT 'entity_element', 'entity=' || entity_id || ',pos=' || position, 'entity', entity_id
FROM entity_element WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_element', 'entity=' || entity_id || ',pos=' || position, 'entity', element_entity_id
FROM entity_element WHERE valid_to_commit IS NULL
  AND element_entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_location', 'entity=' || entity_id, 'entity', entity_id
FROM entity_location WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_layout', 'entity=' || entity_id, 'entity', entity_id
FROM entity_layout WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_alternative', 'entity=' || entity_id, 'entity', entity_id
FROM entity_alternative WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_alternative', 'entity=' || entity_id, 'alternative', alternative_id
FROM entity_alternative WHERE valid_to_commit IS NULL
  AND alternative_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'scenario_alternative', 'scenario=' || scenario_id, 'scenario', scenario_id
FROM scenario_alternative WHERE valid_to_commit IS NULL
  AND scenario_id NOT IN (SELECT id FROM scenario WHERE valid_to_commit IS NULL)
UNION ALL
-- alternative -> RESTRICT intent (#2606): a deleted alternative still
-- referenced surfaces here; the explicit-cascade report is writer-library
SELECT 'scenario_alternative', 'scenario=' || scenario_id, 'alternative', alternative_id
FROM scenario_alternative WHERE valid_to_commit IS NULL
  AND alternative_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_definition', 'id=' || id, 'entity_class', entity_class_id
FROM parameter_definition WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_definition', 'id=' || id, 'parameter_value_list', parameter_value_list_id
FROM parameter_definition WHERE valid_to_commit IS NULL AND parameter_value_list_id IS NOT NULL
  AND parameter_value_list_id NOT IN (SELECT id FROM parameter_value_list WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_definition', 'id=' || id, 'units_of_measure', unit_id
FROM parameter_definition WHERE valid_to_commit IS NULL AND unit_id IS NOT NULL
  AND unit_id NOT IN (SELECT id FROM units_of_measure WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'list_value', 'id=' || id, 'parameter_value_list', parameter_value_list_id
FROM list_value WHERE valid_to_commit IS NULL
  AND parameter_value_list_id NOT IN (SELECT id FROM parameter_value_list WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_type', 'id=' || id, 'parameter_definition', parameter_definition_id
FROM parameter_type WHERE valid_to_commit IS NULL
  AND parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_type_dimension', 'type=' || parameter_type_id || ',pos=' || position, 'parameter_type', parameter_type_id
FROM parameter_type_dimension WHERE valid_to_commit IS NULL
  AND parameter_type_id NOT IN (SELECT id FROM parameter_type WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_parameter_unit', 'entity=' || entity_id, 'entity', entity_id
FROM entity_parameter_unit WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_parameter_unit', 'entity=' || entity_id, 'parameter_definition', parameter_definition_id
FROM entity_parameter_unit WHERE valid_to_commit IS NULL
  AND parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_parameter_unit', 'entity=' || entity_id, 'units_of_measure', unit_id
FROM entity_parameter_unit WHERE valid_to_commit IS NULL
  AND unit_id NOT IN (SELECT id FROM units_of_measure WHERE valid_to_commit IS NULL)
UNION ALL
-- metadata links: the subject per object type, the target per kind, the
-- role, and (value links) the key triple itself
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'entity', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'entity'
  AND object_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'entity_class', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'entity_class'
  AND object_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'parameter_definition', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'parameter_definition'
  AND object_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'alternative', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'alternative'
  AND object_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'scenario', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'scenario'
  AND object_id NOT IN (SELECT id FROM scenario WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'source', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'source'
  AND object_id NOT IN (SELECT id FROM source WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'license', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'license'
  AND object_id NOT IN (SELECT id FROM license WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'parameter_value_list', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'parameter_value_list'
  AND object_id NOT IN (SELECT id FROM parameter_value_list WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'units_of_measure', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'units_of_measure'
  AND object_id NOT IN (SELECT id FROM units_of_measure WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'run', object_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND object_type = 'run'
  AND object_id NOT IN (SELECT id FROM run)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'source', target_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND target_kind = 'source'
  AND target_id NOT IN (SELECT id FROM source WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'license', target_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND target_kind = 'license'
  AND target_id NOT IN (SELECT id FROM license WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'metadata_pair', target_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND target_kind = 'pair'
  AND target_id NOT IN (SELECT id FROM metadata_pair WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'object_metadata_link', object_type || '=' || object_id || ',' || target_kind || '=' || target_id, 'metadata_role', role_id
FROM object_metadata_link WHERE valid_to_commit IS NULL AND role_id IS NOT NULL
  AND role_id NOT IN (SELECT id FROM metadata_role WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'entity', entity_id
FROM value_metadata_link WHERE valid_to_commit IS NULL
  AND entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'parameter_definition', parameter_definition_id
FROM value_metadata_link WHERE valid_to_commit IS NULL
  AND parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'alternative', alternative_id
FROM value_metadata_link WHERE valid_to_commit IS NULL
  AND alternative_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'source', target_id
FROM value_metadata_link WHERE valid_to_commit IS NULL AND target_kind = 'source'
  AND target_id NOT IN (SELECT id FROM source WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'metadata_pair', target_id
FROM value_metadata_link WHERE valid_to_commit IS NULL AND target_kind = 'pair'
  AND target_id NOT IN (SELECT id FROM metadata_pair WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_metadata_link', 'entity=' || entity_id || ',pd=' || parameter_definition_id || ',alt=' || alternative_id || ',' || target_kind || '=' || target_id, 'metadata_role', role_id
FROM value_metadata_link WHERE valid_to_commit IS NULL AND role_id IS NOT NULL
  AND role_id NOT IN (SELECT id FROM metadata_role WHERE valid_to_commit IS NULL)
UNION ALL
-- a link whose triple matches no current value in any tier is dangling (the
-- tiered model has no value id)
SELECT 'value_metadata_link',
       'entity=' || vml.entity_id || ',pd=' || vml.parameter_definition_id
         || ',alt=' || vml.alternative_id,
       'value_keys (triple)', vml.entity_id
FROM value_metadata_link vml
WHERE vml.valid_to_commit IS NULL
  AND NOT EXISTS (SELECT 1 FROM value_keys vk
                  WHERE vk.entity_id = vml.entity_id
                    AND vk.parameter_definition_id = vml.parameter_definition_id
                    AND vk.alternative_id = vml.alternative_id)
UNION ALL
SELECT 'source_license', 'source=' || source_id || ',license=' || license_id, 'source', source_id
FROM source_license WHERE valid_to_commit IS NULL
  AND source_id NOT IN (SELECT id FROM source WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'source_license', 'source=' || source_id || ',license=' || license_id, 'license', license_id
FROM source_license WHERE valid_to_commit IS NULL
  AND license_id NOT IN (SELECT id FROM license WHERE valid_to_commit IS NULL)
UNION ALL
-- value tiers via value_keys (covers all three current surfaces)
SELECT 'value_' || tier, 'entity=' || entity_id || ',pd=' || parameter_definition_id, 'entity', entity_id
FROM value_keys WHERE entity_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_' || tier, 'entity=' || entity_id || ',pd=' || parameter_definition_id, 'parameter_definition', parameter_definition_id
FROM value_keys WHERE parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'value_' || tier, 'entity=' || entity_id || ',pd=' || parameter_definition_id, 'alternative', alternative_id
FROM value_keys WHERE alternative_id NOT IN (SELECT id FROM alternative WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'definition_value', 'pd=' || parameter_definition_id || ',' || slot, 'parameter_definition', parameter_definition_id
FROM (SELECT parameter_definition_id, slot FROM definition_value_scalar WHERE valid_to_commit IS NULL
      UNION ALL SELECT parameter_definition_id, slot FROM definition_value_long WHERE valid_to_commit IS NULL
      UNION ALL SELECT parameter_definition_id, slot FROM definition_value_array WHERE valid_to_commit IS NULL)
WHERE parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
-- D11 member binding (2026-09-18): a non-NULL parameter_type_id on a payload
-- row must reference a parameter_type row of the SAME definition. Any
-- validity — a binding to a since-closed member is legal history (narrowing);
-- a binding to a vanished row or another definition's member is damage.
-- NULL bindings (pre-column data, out-of-contract writers) are legal, ignored.
SELECT 'value_scalar', 'entity=' || v.entity_id || ',pd=' || v.parameter_definition_id, 'parameter_type', v.parameter_type_id
FROM value_scalar v WHERE v.valid_to_commit IS NULL AND v.parameter_type_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM parameter_type pt WHERE pt.id = v.parameter_type_id
                  AND pt.parameter_definition_id = v.parameter_definition_id)
UNION ALL
SELECT 'value_long', 'entity=' || v.entity_id || ',pd=' || v.parameter_definition_id, 'parameter_type', v.parameter_type_id
FROM value_long v WHERE v.valid_to_commit IS NULL AND v.parameter_type_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM parameter_type pt WHERE pt.id = v.parameter_type_id
                  AND pt.parameter_definition_id = v.parameter_definition_id)
UNION ALL
SELECT 'value_array', 'entity=' || v.entity_id || ',pd=' || v.parameter_definition_id, 'parameter_type', v.parameter_type_id
FROM value_array v WHERE v.parameter_type_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM parameter_type pt WHERE pt.id = v.parameter_type_id
                  AND pt.parameter_definition_id = v.parameter_definition_id)
UNION ALL
SELECT 'definition_value', 'pd=' || parameter_definition_id || ',' || slot, 'parameter_type', parameter_type_id
FROM (SELECT parameter_definition_id, slot, parameter_type_id FROM definition_value_scalar WHERE valid_to_commit IS NULL
      UNION ALL SELECT parameter_definition_id, slot, parameter_type_id FROM definition_value_long WHERE valid_to_commit IS NULL
      UNION ALL SELECT parameter_definition_id, slot, parameter_type_id FROM definition_value_array WHERE valid_to_commit IS NULL) d
WHERE d.parameter_type_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM parameter_type pt WHERE pt.id = d.parameter_type_id
                  AND pt.parameter_definition_id = d.parameter_definition_id)
UNION ALL
-- entity_class_display_mode FK intent to versioned display_mode / entity_class
-- (deviation D1; Decision 12): lifecycle is writer-owned — closing out a class
-- closes out its ecdm rows; a stale row lands here, never hard-blocks.
SELECT 'entity_class_display_mode', 'mode=' || display_mode_id || ',class=' || entity_class_id,
       'display_mode', display_mode_id
FROM entity_class_display_mode WHERE valid_to_commit IS NULL
  AND display_mode_id NOT IN (SELECT id FROM display_mode WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity_class_display_mode', 'mode=' || display_mode_id || ',class=' || entity_class_id,
       'entity_class', entity_class_id
FROM entity_class_display_mode WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
-- direction_rule FK intent to versioned entity_class / parameter_definition
-- (deviation D1): writer-owned, closing with the class or the parameter.
SELECT 'direction_rule', 'class=' || entity_class_id || ',kind=' || value_kind || ',value=' || value_text,
       'entity_class', entity_class_id
FROM direction_rule WHERE valid_to_commit IS NULL
  AND entity_class_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'direction_rule', 'class=' || entity_class_id || ',kind=' || value_kind || ',value=' || value_text,
       'parameter_definition', parameter_definition_id
FROM direction_rule WHERE valid_to_commit IS NULL AND parameter_definition_id IS NOT NULL
  AND parameter_definition_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
-- run FK intent to versioned entity / alternative (deviation D1; Decision 13).
-- run is append-only so all its rows are "current"; the commit columns are
-- real FKs enforced at the table, only these two versioned targets fall here.
-- Change-model ruling 2 (object_delete plan §10): a run leg to a CLOSED-OUT
-- (not absent) entity/alternative is coherent as-of — provenance intentionally
-- outlives the object it references, and object-delete cascade never touches
-- run. So these two legs test membership against ALL versions of the target
-- (no `valid_to_commit IS NULL` filter): they fire only on a TRULY-ABSENT id
-- (one that never existed / corruption), not on a deliberately deleted one.
SELECT 'run', 'id=' || id, 'entity', tool_entity_id
FROM run
  WHERE tool_entity_id NOT IN (SELECT id FROM entity)
UNION ALL
SELECT 'run', 'id=' || id, 'alternative', result_alternative_id
FROM run
  WHERE result_alternative_id NOT IN (SELECT id FROM alternative);

-- semantic_annotation FK intent (view-validated, not engine-enforced): the
-- polymorphic
-- (object_type, object_id) reference cannot be an engine FK, so each object
-- type with a clean stable id is checked against its table's current rows. A
-- dangling term mapping is surfaced, never blocked (express-never-assert).
-- object_type values with no clean id (e.g. 'class_dimension', keyed via
-- object_subkey) are validated by writer convention, not here.
-- @surface: advisory
CREATE VIEW audit_dangling_semantic_ref AS
SELECT 'entity_class' AS object_type, object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'entity_class'
  AND object_id NOT IN (SELECT id FROM entity_class WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_definition', object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'parameter_definition'
  AND object_id NOT IN (SELECT id FROM parameter_definition WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'entity', object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'entity'
  AND object_id NOT IN (SELECT id FROM entity WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'unit', object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'unit'
  AND object_id NOT IN (SELECT id FROM units_of_measure WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'parameter_value_list', object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'parameter_value_list'
  AND object_id NOT IN (SELECT id FROM parameter_value_list WHERE valid_to_commit IS NULL)
UNION ALL
SELECT 'list_value', object_id, term_iri
FROM semantic_annotation WHERE valid_to_commit IS NULL AND object_type = 'list_value'
  AND object_id NOT IN (SELECT id FROM list_value WHERE valid_to_commit IS NULL);

-- Entity-name uniqueness across a class-set's members (#2364 —
-- cross-table, so a view rather than an index).
-- @surface: advisory
CREATE VIEW audit_class_set_entity_name_dup AS
SELECT cs.id AS class_set_id, cs.name AS class_set, lower(e.name) AS entity_name,
       count(*) AS n, list(e.id) AS entity_ids
FROM class_set cs
JOIN class_set_member m ON m.class_set_id = cs.id AND m.valid_to_commit IS NULL
JOIN entity e ON e.entity_class_id = m.member_class_id AND e.valid_to_commit IS NULL
WHERE cs.valid_to_commit IS NULL
GROUP BY cs.id, cs.name, lower(e.name)
HAVING count(*) > 1;

-- Live entities of one class that hold the same element tuple. The writer
-- refuses to create such a duplicate (an N-D entity's identity is its
-- tuple); this view finds the ones written before that rule, or by direct
-- SQL. One row per duplicated tuple: the element names (current, in
-- position order) and every holder.
-- @surface: advisory
CREATE VIEW audit_entity_tuple_dup AS
WITH t AS (
  SELECT ee.entity_id,
         list(ee.element_entity_id ORDER BY ee.position) AS element_ids,
         list(el.name ORDER BY ee.position) AS element_names
  FROM entity_element ee
  LEFT JOIN entity el ON el.id = ee.element_entity_id AND el.valid_to_commit IS NULL
  WHERE ee.valid_to_commit IS NULL
  GROUP BY ee.entity_id
)
SELECT ec.id AS class_id, ec.name AS class, any_value(t.element_names) AS element_names,
       count(*) AS n, list(e.id ORDER BY e.id) AS entity_ids,
       list(e.name ORDER BY e.id) AS entity_names
FROM t
JOIN entity e ON e.id = t.entity_id AND e.valid_to_commit IS NULL
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
GROUP BY ec.id, ec.name, t.element_ids
HAVING count(*) > 1;

-- Element class conformance (set-typed dimensions accept
-- entities of any member class; class-typed accept that class).
-- LEFT JOIN on the dimension (critique F6): an element at an UNDECLARED
-- position previously dropped out of this audit — the exact malformed shape
-- it exists to catch — and now fires instead.
-- @surface: advisory
CREATE VIEW audit_element_class_mismatch AS
SELECT ee.entity_id, ee.position, ee.element_entity_id,
       el.entity_class_id AS element_class_id,
       (d.entity_class_id IS NULL) AS undeclared_position
FROM entity_element ee
JOIN entity pe ON pe.id = ee.entity_id AND pe.valid_to_commit IS NULL
JOIN entity el ON el.id = ee.element_entity_id AND el.valid_to_commit IS NULL
LEFT JOIN entity_class_dimension d
  ON d.entity_class_id = pe.entity_class_id AND d.position = ee.position
 AND d.valid_to_commit IS NULL
WHERE ee.valid_to_commit IS NULL
  AND CASE
        WHEN d.entity_class_id IS NULL THEN TRUE   -- undeclared position
        WHEN d.dimension_class_id IS NOT NULL THEN el.entity_class_id <> d.dimension_class_id
        ELSE NOT EXISTS (SELECT 1 FROM class_set_member m
                         WHERE m.class_set_id = d.dimension_class_set_id
                           AND m.member_class_id = el.entity_class_id
                           AND m.valid_to_commit IS NULL)
      END;

-- Element arity (the #1015 import-typo class): per current
-- entity of a dimensional class, the set of current element positions must
-- equal the declared dimension positions. Reports both directions —
-- declared-but-missing (incl. entities with zero elements) and
-- present-but-undeclared.
-- @surface: advisory
CREATE VIEW audit_element_arity AS
WITH expected AS (
  SELECT e.id AS entity_id, d.position
  FROM entity e
  JOIN entity_class_dimension d
    ON d.entity_class_id = e.entity_class_id AND d.valid_to_commit IS NULL
  WHERE e.valid_to_commit IS NULL
),
actual AS (
  SELECT ee.entity_id, ee.position
  FROM entity_element ee
  JOIN entity pe ON pe.id = ee.entity_id AND pe.valid_to_commit IS NULL
  WHERE ee.valid_to_commit IS NULL
)
SELECT coalesce(x.entity_id, a.entity_id) AS entity_id,
       coalesce(x.position, a.position) AS position,
       CASE WHEN a.entity_id IS NULL THEN 'missing element at declared position'
            ELSE 'element at undeclared position' END AS problem
FROM expected x
FULL OUTER JOIN actual a
  ON a.entity_id = x.entity_id AND a.position = x.position
WHERE x.entity_id IS NULL OR a.entity_id IS NULL;

-- Values whose definition belongs to a different class than the entity.
-- @surface: advisory
CREATE VIEW audit_value_class_mismatch AS
SELECT vk.*
FROM value_keys vk
JOIN entity e ON e.id = vk.entity_id AND e.valid_to_commit IS NULL
JOIN parameter_definition pd ON pd.id = vk.parameter_definition_id AND pd.valid_to_commit IS NULL
WHERE e.entity_class_id <> pd.entity_class_id;

-- ---------------------------------------------------------------------------
-- Axis-content integrity. Axes are writer-created and
-- immutable with no engine checks tying children to the header; a corrupt
-- axis renders values with silently-NULL index labels — the round-trip
-- guarantee (VMP Part 1) defeated. One row per (axis, problem).

-- @surface: advisory
CREATE VIEW audit_axis_integrity AS
WITH child_stats AS (
  SELECT axis_id, count(*) AS n, min(pos) AS pmin, max(pos) AS pmax,
         count(DISTINCT pos) AS ndist
  FROM (
    SELECT axis_id, pos FROM axis_datetime
    UNION ALL SELECT axis_id, pos FROM axis_period
    UNION ALL SELECT axis_id, pos FROM axis_label
    UNION ALL SELECT axis_id, pos FROM axis_integer
    UNION ALL SELECT axis_id, pos FROM axis_float
    UNION ALL SELECT DISTINCT axis_id, pos FROM axis_time_pattern
  )
  GROUP BY axis_id
),
nonmono AS (   -- sortable kinds must be strictly increasing (CF rule)
  SELECT DISTINCT axis_id FROM (
    SELECT axis_id, ts >= lead(ts) OVER (PARTITION BY axis_id ORDER BY pos) AS bad
    FROM axis_datetime
    UNION ALL
    SELECT axis_id, num >= lead(num) OVER (PARTITION BY axis_id ORDER BY pos)
    FROM axis_integer
    UNION ALL
    SELECT axis_id, start_ts >= lead(start_ts) OVER (PARTITION BY axis_id ORDER BY pos)
    FROM axis_period
    UNION ALL
    SELECT axis_id, coord >= lead(coord) OVER (PARTITION BY axis_id ORDER BY pos)
    FROM axis_float
  ) WHERE bad
)
-- materialized kinds: child rows must exist, count = length, pos tile 0..length-1
SELECT a.id AS axis_id, a.kind, a.length,
       'child rows do not tile 0..length-1 (n=' || coalesce(cs.n, 0) || ')' AS problem
FROM axis a
LEFT JOIN child_stats cs ON cs.axis_id = a.id
WHERE ((a.kind = 'datetime' AND a.p_start_ts IS NULL)
    OR (a.kind = 'integer' AND a.p_start_int IS NULL)
    OR (a.kind = 'float' AND a.p_start_dbl IS NULL)
    OR a.kind IN ('period', 'label', 'time_pattern'))
  AND (coalesce(cs.n, 0) <> a.length OR cs.pmin <> 0
       OR cs.pmax <> a.length - 1 OR cs.ndist <> cs.n)
UNION ALL
SELECT a.id, a.kind, a.length, 'sortable axis children not strictly increasing'
FROM axis a JOIN nonmono nm ON nm.axis_id = a.id
UNION ALL
-- parametric completeness (critique M7: a NULL step renders ts = NULL)
SELECT a.id, a.kind, a.length, 'parametric datetime axis missing step field(s)'
FROM axis a
WHERE a.kind = 'datetime' AND a.p_start_ts IS NOT NULL
  AND (a.p_step_months IS NULL OR a.p_step_micros IS NULL)
UNION ALL
SELECT a.id, a.kind, a.length, 'parametric integer axis missing p_step_int'
FROM axis a
WHERE a.kind = 'integer' AND a.p_start_int IS NOT NULL AND a.p_step_int IS NULL
UNION ALL
SELECT a.id, a.kind, a.length, 'parametric float axis missing/invalid p_step_dbl'
FROM axis a
WHERE a.kind = 'float' AND a.p_start_dbl IS NOT NULL
  AND (a.p_step_dbl IS NULL OR a.p_step_dbl <= 0)   -- <=0 breaks strict-increasing
UNION ALL
-- parametric XOR materialized
SELECT a.id, a.kind, a.length, 'parametric fields and child rows both populated'
FROM axis a
JOIN child_stats cs ON cs.axis_id = a.id
WHERE (a.kind = 'datetime' AND a.p_start_ts IS NOT NULL)
   OR (a.kind = 'integer' AND a.p_start_int IS NOT NULL)
   OR (a.kind = 'float' AND a.p_start_dbl IS NOT NULL);

-- Long-tier positions must fall inside the bound axis (otherwise an
-- out-of-range iN_pos would escape every audit and render a NULL index). Covers value_long and its definition mirror, all dims.
-- @surface: advisory
CREATE VIEW audit_position_range AS
SELECT d.src_table, d.entity_id, d.parameter_definition_id, d.alternative_id,
       d.dim, d.axis_id, d.pos, a.length
FROM (
  SELECT 'value_long' AS src_table, entity_id, parameter_definition_id, alternative_id,
         1 AS dim, axis1_id AS axis_id, i1_pos AS pos
  FROM value_long WHERE valid_to_commit IS NULL
  UNION ALL
  SELECT 'value_long', entity_id, parameter_definition_id, alternative_id, 2, axis2_id, i2_pos
  FROM value_long WHERE valid_to_commit IS NULL AND axis2_id IS NOT NULL
  UNION ALL
  SELECT 'value_long', entity_id, parameter_definition_id, alternative_id, 3, axis3_id, i3_pos
  FROM value_long WHERE valid_to_commit IS NULL AND axis3_id IS NOT NULL
  UNION ALL
  SELECT 'value_long', entity_id, parameter_definition_id, alternative_id, 4, axis4_id, i4_pos
  FROM value_long WHERE valid_to_commit IS NULL AND axis4_id IS NOT NULL
  UNION ALL
  SELECT 'definition_value_long', NULL, parameter_definition_id, NULL, 1, axis1_id, i1_pos
  FROM definition_value_long WHERE valid_to_commit IS NULL
  UNION ALL
  SELECT 'definition_value_long', NULL, parameter_definition_id, NULL, 2, axis2_id, i2_pos
  FROM definition_value_long WHERE valid_to_commit IS NULL AND axis2_id IS NOT NULL
  UNION ALL
  SELECT 'definition_value_long', NULL, parameter_definition_id, NULL, 3, axis3_id, i3_pos
  FROM definition_value_long WHERE valid_to_commit IS NULL AND axis3_id IS NOT NULL
  UNION ALL
  SELECT 'definition_value_long', NULL, parameter_definition_id, NULL, 4, axis4_id, i4_pos
  FROM definition_value_long WHERE valid_to_commit IS NULL AND axis4_id IS NOT NULL
) d
JOIN axis a ON a.id = d.axis_id
WHERE d.pos < 0 OR d.pos >= a.length;

-- ---------------------------------------------------------------------------
-- Type/structure audits (VMP Part 7).

-- Type-conformance: populated value columns must agree with value_kind
-- (possible only for out-of-contract writers). Unknown future kinds are
-- skipped (Decision 4 additive door). A 'cleared' row has no payload and
-- no member binding, and exists only in value_scalar: a cleared scalar row
-- with a payload or a binding, and a 'cleared' long row or definition
-- value row, are findings.
-- @surface: advisory
CREATE VIEW audit_type_conformance AS
SELECT 'value_scalar' AS src_table, entity_id, parameter_definition_id, alternative_id, value_kind
FROM value_scalar
WHERE valid_to_commit IS NULL AND value_kind = 'cleared'
  AND (v_float IS NOT NULL OR v_int IS NOT NULL OR v_bool IS NOT NULL OR v_str IS NOT NULL
       OR v_datetime IS NOT NULL OR v_dur_months IS NOT NULL OR v_dur_micros IS NOT NULL
       OR parameter_type_id IS NOT NULL)
UNION ALL
SELECT 'value_long', entity_id, parameter_definition_id, alternative_id, value_kind
FROM value_long
WHERE valid_to_commit IS NULL AND value_kind = 'cleared'
UNION ALL
SELECT 'definition_value_scalar', NULL::BIGINT, parameter_definition_id, NULL::BIGINT, value_kind
FROM definition_value_scalar
WHERE valid_to_commit IS NULL AND value_kind = 'cleared'
UNION ALL
SELECT 'definition_value_long', NULL::BIGINT, parameter_definition_id, NULL::BIGINT, value_kind
FROM definition_value_long
WHERE valid_to_commit IS NULL AND value_kind = 'cleared'
UNION ALL
SELECT 'value_scalar' AS src_table, entity_id, parameter_definition_id, alternative_id, value_kind
FROM value_scalar
WHERE valid_to_commit IS NULL AND content_retained
  AND value_kind IN ('float', 'int', 'bool', 'string', 'date_time', 'duration')
  AND NOT (
    ((v_float IS NOT NULL)::INT + (v_int IS NOT NULL)::INT + (v_bool IS NOT NULL)::INT
     + (v_str IS NOT NULL)::INT + (v_datetime IS NOT NULL)::INT
     + (v_dur_months IS NOT NULL OR v_dur_micros IS NOT NULL)::INT) = 1
    AND CASE value_kind
          WHEN 'float' THEN v_float IS NOT NULL
          WHEN 'int' THEN v_int IS NOT NULL
          WHEN 'bool' THEN v_bool IS NOT NULL
          WHEN 'string' THEN v_str IS NOT NULL
          WHEN 'date_time' THEN v_datetime IS NOT NULL
          WHEN 'duration' THEN v_dur_months IS NOT NULL AND v_dur_micros IS NOT NULL
        END)
UNION ALL
SELECT 'value_long', entity_id, parameter_definition_id, alternative_id, value_kind
FROM value_long
WHERE valid_to_commit IS NULL AND content_retained
  AND value_kind IN ('float', 'int', 'bool', 'string', 'date_time', 'duration')  -- full kind set (critique F9)
  AND NOT (
    ((v_float IS NOT NULL)::INT + (v_int IS NOT NULL)::INT
     + (v_bool IS NOT NULL)::INT + (v_str IS NOT NULL)::INT
     + (v_datetime IS NOT NULL)::INT
     + (v_dur_months IS NOT NULL OR v_dur_micros IS NOT NULL)::INT) = 1
    AND CASE value_kind
          WHEN 'float' THEN v_float IS NOT NULL
          WHEN 'int' THEN v_int IS NOT NULL
          WHEN 'bool' THEN v_bool IS NOT NULL
          WHEN 'string' THEN v_str IS NOT NULL
          WHEN 'date_time' THEN v_datetime IS NOT NULL
          WHEN 'duration' THEN v_dur_months IS NOT NULL AND v_dur_micros IS NOT NULL
        END)
UNION ALL
-- array tier (owner decision H, redesigned under D2(a) — set-aware LICENSING
-- check). value_array carries no value_kind of its own: the XOR CHECK
-- guarantees exactly one payload but cannot check it against the declaration.
-- Under the canonical convention a rank>=1 member's value_kind is 'indexed'
-- (030_parameters.sql: "scalar kinds or 'indexed'"), which does NOT declare
-- the measure kind — so this branch checks whether the definition's current
-- declared set licenses an array payload of the populated kind AT ALL, not
-- per-member measure agreement. It fires on:
--   (a) an array row on a definition declaring only rank-0 members (e.g. a
--       scalar 'int' member beside a hand-seeded values_int row — the
--       whitewash false negative of the pre-D2(a) branch);
--   (b) an array row on a definition with NO current declaration at all
--       (an out-of-contract writer bypassed the auto-materialize path);
--   (c) under legacy/explicit measure-kinded rank>=1 members ('float'/'int'
--       at rank>=1 — a convention the writer never emits), a payload of the
--       other measure kind.
-- It deliberately does NOT catch a wrong-measure payload under an 'indexed'
-- member: the declaration carries no measure kind to check against. Fires
-- once per offending value, reporting the actual payload kind.
SELECT 'value_array', va.entity_id, va.parameter_definition_id, va.alternative_id,
       CASE WHEN va.values IS NOT NULL THEN 'float' ELSE 'int' END AS value_kind
FROM value_array va
WHERE NOT EXISTS (
        SELECT 1 FROM parameter_type pt
        WHERE pt.parameter_definition_id = va.parameter_definition_id
          AND pt.valid_to_commit IS NULL
          AND pt.rank >= 1
          AND (pt.value_kind = 'indexed'
            OR (pt.value_kind = 'float' AND va.values     IS NOT NULL)
            OR (pt.value_kind = 'int'   AND va.values_int IS NOT NULL)));

-- Array-integrity: len(values) = product of axis lengths; no NULL cells
-- (canonicalization step 1); pruning metadata honest.
-- @surface: advisory
CREATE VIEW audit_array_integrity AS
SELECT va.entity_id, va.parameter_definition_id, va.alternative_id,
       coalesce(len(va.values), len(va.values_int)) AS actual_len,
       (a1.length * coalesce(a2.length, 1) * coalesce(a3.length, 1) * coalesce(a4.length, 1)) AS expected_len
FROM value_array va
JOIN axis a1 ON a1.id = va.axis1_id
LEFT JOIN axis a2 ON a2.id = va.axis2_id
LEFT JOIN axis a3 ON a3.id = va.axis3_id
LEFT JOIN axis a4 ON a4.id = va.axis4_id
WHERE coalesce(len(va.values), len(va.values_int)) <> (a1.length * coalesce(a2.length, 1) * coalesce(a3.length, 1) * coalesce(a4.length, 1))
   OR len(list_filter(coalesce(va.values, []) , lambda x: x IS NULL)) > 0
   OR len(list_filter(coalesce(va.values_int, []), lambda x: x IS NULL)) > 0
   OR (va.v_min IS NOT NULL AND va.values     IS NOT NULL AND va.v_min <> list_aggregate(va.values, 'min'))
   OR (va.v_max IS NOT NULL AND va.values     IS NOT NULL AND va.v_max <> list_aggregate(va.values, 'max'))
   OR (va.v_min IS NOT NULL AND va.values_int IS NOT NULL AND va.v_min <> list_aggregate(va.values_int, 'min'))
   OR (va.v_max IS NOT NULL AND va.values_int IS NOT NULL AND va.v_max <> list_aggregate(va.values_int, 'max'));

-- Retained-row payload XOR: value_array_hist / definition_value_array
-- drop the live-table XOR CHECK (stubs legitimately null BOTH payloads), so a
-- content-retained / non-stub row carrying both-or-neither payload is otherwise
-- unguarded at rest. The live value_array XOR catches such a row the moment it
-- would re-enter live state; this closes the at-rest hole. One row per offender.
-- @surface: advisory
CREATE VIEW audit_array_payload_xor AS
SELECT 'value_array_hist' AS src_table,
       'entity=' || entity_id || ',pd=' || parameter_definition_id
         || ',alt=' || alternative_id || ',v=' || version AS src_key
FROM value_array_hist
WHERE content_retained AND ((values IS NULL) = (values_int IS NULL))
UNION ALL
SELECT 'definition_value_array',
       'pd=' || parameter_definition_id || ',' || slot
FROM definition_value_array
WHERE content_retained AND ((values IS NULL) = (values_int IS NULL));

-- Coherence of array_id, the dense-array row handle: it maps to exactly ONE key triple
-- across value_array and value_array_hist, ever (ids are minted by the
-- sequence DEFAULT, kept across in-place replaces, copied verbatim into
-- `_hist`, and never re-used). One row per offending id, with its distinct
-- triples. Narrow: projects only array_id and the triple, never the payload.
-- (Per-triple version uniqueness is audit_history_tiling's job; together they
-- imply (array_id, version) is unique in `_hist`.)
-- @surface: advisory
CREATE VIEW audit_array_id_coherence AS
WITH ids AS (
  SELECT array_id, entity_id, parameter_definition_id, alternative_id FROM value_array
  UNION
  SELECT array_id, entity_id, parameter_definition_id, alternative_id FROM value_array_hist
)
SELECT array_id,
       count(*) AS n_triples,
       list({'entity_id': entity_id, 'parameter_definition_id': parameter_definition_id,
             'alternative_id': alternative_id}
            ORDER BY entity_id, parameter_definition_id, alternative_id) AS triples
FROM ids
GROUP BY array_id
HAVING count(*) > 1;

-- Index-accelerator audit: long-tier denormalized iN_dt/iN_num columns must
-- agree with the bound axis at iN_pos (derived, never authoritative).
-- LEFT JOIN on axis_position (critique F3): a position with no rendering
-- row — out of range, or a short/corrupt child table — fires here instead
-- of vanishing from the audit.
-- @surface: advisory
CREATE VIEW audit_index_accelerator AS
SELECT d.entity_id, d.parameter_definition_id, d.alternative_id, d.dim,
       d.axis_id, d.pos, d.acc_dt, d.acc_num, p.kind, p.ts, p.num
FROM (
  SELECT entity_id, parameter_definition_id, alternative_id,
         1 AS dim, axis1_id AS axis_id, i1_pos AS pos, i1_dt AS acc_dt, i1_num AS acc_num
  FROM value_long WHERE valid_to_commit IS NULL
  UNION ALL
  SELECT entity_id, parameter_definition_id, alternative_id, 2, axis2_id, i2_pos, i2_dt, i2_num
  FROM value_long WHERE valid_to_commit IS NULL AND axis2_id IS NOT NULL
  UNION ALL
  SELECT entity_id, parameter_definition_id, alternative_id, 3, axis3_id, i3_pos, i3_dt, i3_num
  FROM value_long WHERE valid_to_commit IS NULL AND axis3_id IS NOT NULL
  UNION ALL
  SELECT entity_id, parameter_definition_id, alternative_id, 4, axis4_id, i4_pos, i4_dt, i4_num
  FROM value_long WHERE valid_to_commit IS NULL AND axis4_id IS NOT NULL
) d
LEFT JOIN axis_position p ON p.axis_id = d.axis_id AND p.pos = d.pos
WHERE p.axis_id IS NULL   -- unrenderable position (critique F3)
   OR (p.kind IN ('datetime', 'period') AND (d.acc_dt IS DISTINCT FROM p.ts OR d.acc_num IS NOT NULL))
   OR (p.kind = 'integer' AND (d.acc_num IS DISTINCT FROM p.num OR d.acc_dt IS NOT NULL))
   OR (p.kind IN ('label', 'time_pattern', 'float') AND (d.acc_dt IS NOT NULL OR d.acc_num IS NOT NULL));

-- Cross-tier duplicate audit: no key triple current in more
-- than one tier — guards buggy tier transitions.
-- @surface: advisory
CREATE VIEW audit_cross_tier_duplicate AS
SELECT entity_id, parameter_definition_id, alternative_id,
       list(DISTINCT tier) AS tiers
FROM value_keys
GROUP BY entity_id, parameter_definition_id, alternative_id
HAVING count(DISTINCT tier) > 1;

-- Long-value coherence audit: the current
-- cells of one long value share ONE set of axis ids, ONE value_kind and ONE
-- binding. The long cell diff is the first writer that leaves cells of
-- different commits current together; a bug that mixed axes, kinds or
-- bindings would be silent elsewhere (audit_position_range checks each row
-- against its own axis). definition_value_long is written whole and is not
-- covered.
-- @surface: advisory
CREATE VIEW audit_long_value_coherence AS
SELECT entity_id, parameter_definition_id, alternative_id,
       count(DISTINCT (axis1_id, axis2_id, axis3_id, axis4_id,
                       value_kind, parameter_type_id)) AS n_variants
FROM value_long
WHERE valid_to_commit IS NULL
GROUP BY entity_id, parameter_definition_id, alternative_id
HAVING count(DISTINCT (axis1_id, axis2_id, axis3_id, axis4_id,
                       value_kind, parameter_type_id)) > 1;

-- Tier-intent audit: actual tier differs from the type's
-- expected_tier — surfaces raggedness at write time, never enforces.
-- Set-aware (D2(a), template_ir_plan §3.3): fires only when the actual tier
-- matches NONE of the current declared members' expected tiers — a value on
-- any one declared member's expected tier is in-intent, so a multi-member
-- declaration no longer row-multiplies into false positives. When none
-- matches, one row per expectation-carrying member (the expected set, listed).
-- @surface: advisory
CREATE VIEW audit_tier_intent AS
SELECT vk.entity_id, vk.parameter_definition_id, vk.alternative_id,
       vk.tier AS actual_tier, pt.expected_tier
FROM value_keys vk
JOIN parameter_type pt
  ON pt.parameter_definition_id = vk.parameter_definition_id
 AND pt.valid_to_commit IS NULL AND pt.expected_tier IS NOT NULL
WHERE vk.tier <> 'scalar'
  AND NOT EXISTS (
        SELECT 1 FROM parameter_type pt2
        WHERE pt2.parameter_definition_id = vk.parameter_definition_id
          AND pt2.valid_to_commit IS NULL AND pt2.expected_tier = vk.tier);

-- Value-list membership (writer-checked at entry, audited here). Two legs:
-- entity-scoped scalar values, and definition-scoped scalar defaults/prefills
-- (D2(a) bundle, template_ir_plan §3.3.4 / critique m5: a template-declared
-- DEFAULT violating its own value list — the exact authoring typo a loader
-- exists to catch — was previously invisible). Definition-scoped rows carry
-- no entity/alternative; src_table names the slot instead. A cleared value
-- has no measure, so it is never a list violation.
-- @surface: advisory
CREATE VIEW audit_value_list_membership AS
SELECT 'value_scalar' AS src_table,
       vs.entity_id, vs.parameter_definition_id, vs.alternative_id, vs.value_kind
FROM value_scalar vs
JOIN parameter_definition pd
  ON pd.id = vs.parameter_definition_id AND pd.valid_to_commit IS NULL
 AND pd.parameter_value_list_id IS NOT NULL
WHERE vs.valid_to_commit IS NULL AND vs.content_retained AND vs.value_kind <> 'cleared'
  AND NOT EXISTS (
    SELECT 1 FROM list_value lv
    WHERE lv.parameter_value_list_id = pd.parameter_value_list_id
      AND lv.valid_to_commit IS NULL
      AND lv.value_kind = vs.value_kind
      AND ((vs.value_kind = 'float' AND lv.v_float = vs.v_float)
        OR (vs.value_kind = 'int' AND lv.v_int = vs.v_int)
        OR (vs.value_kind = 'bool' AND lv.v_bool = vs.v_bool)
        OR (vs.value_kind = 'string' AND lv.v_str = vs.v_str)
        OR (vs.value_kind = 'date_time' AND lv.v_datetime = vs.v_datetime)
        OR (vs.value_kind = 'duration' AND lv.v_dur_months = vs.v_dur_months
                                       AND lv.v_dur_micros = vs.v_dur_micros)))
UNION ALL
SELECT 'definition_value_scalar:' || dv.slot AS src_table,
       NULL::BIGINT AS entity_id, dv.parameter_definition_id,
       NULL::BIGINT AS alternative_id, dv.value_kind
FROM definition_value_scalar dv
JOIN parameter_definition pd
  ON pd.id = dv.parameter_definition_id AND pd.valid_to_commit IS NULL
 AND pd.parameter_value_list_id IS NOT NULL
WHERE dv.valid_to_commit IS NULL AND dv.content_retained
  AND NOT EXISTS (
    SELECT 1 FROM list_value lv
    WHERE lv.parameter_value_list_id = pd.parameter_value_list_id
      AND lv.valid_to_commit IS NULL
      AND lv.value_kind = dv.value_kind
      AND ((dv.value_kind = 'float' AND lv.v_float = dv.v_float)
        OR (dv.value_kind = 'int' AND lv.v_int = dv.v_int)
        OR (dv.value_kind = 'bool' AND lv.v_bool = dv.v_bool)
        OR (dv.value_kind = 'string' AND lv.v_str = dv.v_str)
        OR (dv.value_kind = 'date_time' AND lv.v_datetime = dv.v_datetime)
        OR (dv.value_kind = 'duration' AND lv.v_dur_months = dv.v_dur_months
                                       AND lv.v_dur_micros = dv.v_dur_micros)));

-- Redundant activation rows (#3010): rows restating the class default.
-- Advisory only — under propagation semantics an own row equal to the
-- default can still act as a propagation barrier.
-- @surface: advisory
CREATE VIEW audit_entity_alternative_redundant AS
SELECT ea.entity_id, ea.alternative_id, ea.active
FROM entity_alternative ea
JOIN entity e ON e.id = ea.entity_id AND e.valid_to_commit IS NULL
JOIN entity_class ec ON ec.id = e.entity_class_id AND ec.valid_to_commit IS NULL
WHERE ea.valid_to_commit IS NULL AND ea.active = ec.active_by_default;

-- Requires cycles: the activation
-- fixpoint terminates on a cycle via the distinct UNION, but a cycle (a
-- requires b requires ... requires a) is a modelling error worth
-- surfacing. Structural: every current requires link, whether it applies
-- in any scenario or not, except the links whose `a` is itself a link
-- (they never propagate: a link's activation is its own rows only), so
-- every reported cycle is one the propagation can follow where its links
-- apply. Reports every entity reachable from itself. The edges are
-- MATERIALIZED once, not re-joined per iteration (engine_rules §14).
-- @surface: advisory
CREATE VIEW audit_requires_cycle AS
WITH RECURSIVE
_arc_edge AS MATERIALIZED (
  SELECT entity_id, required_id FROM requires_edge
  WHERE entity_id NOT IN (SELECT link_id FROM link_entity)
),
reach(entity_id, required_id) AS (
  SELECT entity_id, required_id FROM _arc_edge
  UNION
  SELECT r.entity_id, e.required_id
  FROM reach r JOIN _arc_edge e ON e.entity_id = r.required_id
)
SELECT entity_id FROM reach WHERE entity_id = required_id;

-- Group cycles: a group that is, through membership links whose member
-- elements are groups, a member of itself (g contains h contains ... g).
-- Edges g -> x for every current entity of a membership-role class with
-- element 1 g and an element x at a position >= 2 whose class has role
-- 'group'. Structural and advisory: membership links never propagate, so
-- a cycle is only a modelling smell; nothing in core loops. Reports every
-- entity reachable from itself. The edges are MATERIALIZED once, not
-- re-joined per iteration (engine_rules §14).
-- @surface: advisory
CREATE VIEW audit_group_cycle AS
WITH RECURSIVE
_agc_edge AS MATERIALIZED (
  SELECT DISTINCT g.element_entity_id AS group_id, x.element_entity_id AS member_id
  FROM entity l
  JOIN entity_class lc ON lc.id = l.entity_class_id AND lc.valid_to_commit IS NULL
   AND lc.role IN ('membership', 'membership_param')
  JOIN entity_element g ON g.entity_id = l.id AND g.position = 1 AND g.valid_to_commit IS NULL
  JOIN entity_element x ON x.entity_id = l.id AND x.position > 1 AND x.valid_to_commit IS NULL
  JOIN entity xe ON xe.id = x.element_entity_id AND xe.valid_to_commit IS NULL
  JOIN entity_class xc ON xc.id = xe.entity_class_id AND xc.valid_to_commit IS NULL
   AND xc.role = 'group'
  WHERE l.valid_to_commit IS NULL
),
reach(group_id, member_id) AS (
  SELECT group_id, member_id FROM _agc_edge
  UNION
  SELECT r.group_id, e.member_id
  FROM reach r JOIN _agc_edge e ON e.group_id = r.member_id
)
SELECT group_id AS entity_id FROM reach WHERE group_id = member_id;

-- Relevance violations (the rules of relevance_rule, class_relevance): the
-- current entities that break a current relevance rule, i.e. whose
-- elements at the rule's positions (`positions`, ascending; `element_ids`
-- in that order) are not the elements at the target positions of any
-- current entity of any of the rule's current sources. The writer refuses
-- such saves; this covers files written by raw SQL or with a rule added
-- outside the writer. Structural: no scenario, no activation. The rules
-- are few, so their rows are MATERIALIZED once.
-- @surface: advisory
CREATE VIEW audit_relevance_violation AS
WITH
_arv_src AS MATERIALIZED (
  SELECT entity_class_id AS class_id, positions, target_class_id,
         CAST(string_split(positions, ',') AS INTEGER[]) AS p,
         CAST(string_split(target_positions, ',') AS INTEGER[]) AS q
  FROM relevance_rule WHERE valid_to_commit IS NULL
),
_arv_rule AS MATERIALIZED (
  SELECT DISTINCT class_id, positions, p FROM _arv_src
),
_arv_cand AS (
  SELECT r.class_id, r.positions, r.p, e.id AS entity_id,
         list(x.element_entity_id ORDER BY x.position) AS element_ids
  FROM _arv_rule r
  JOIN entity e ON e.entity_class_id = r.class_id AND e.valid_to_commit IS NULL
  JOIN entity_element x ON x.entity_id = e.id AND x.valid_to_commit IS NULL
   AND list_contains(r.p, CAST(x.position AS INTEGER))
  GROUP BY r.class_id, r.positions, r.p, e.id
),
_arv_sup AS (
  SELECT s.class_id, s.positions,
         list(y.element_entity_id ORDER BY list_position(s.q, CAST(y.position AS INTEGER)))
           AS element_ids
  FROM _arv_src s
  JOIN entity f ON f.entity_class_id = s.target_class_id AND f.valid_to_commit IS NULL
  JOIN entity_element y ON y.entity_id = f.id AND y.valid_to_commit IS NULL
   AND list_contains(s.q, CAST(y.position AS INTEGER))
  GROUP BY s.class_id, s.positions, s.target_class_id, s.q, f.id
)
SELECT c.class_id, c.entity_id, c.p AS positions, c.element_ids
FROM _arv_cand c
WHERE NOT EXISTS (SELECT 1 FROM _arv_sup s
                  WHERE s.class_id = c.class_id AND s.positions = c.positions
                    AND s.element_ids = c.element_ids);

-- The requires violations of audit_requires_violation for `sid` (NULL =
-- every current scenario, a scenario id = that one): the requires links
-- that apply in the scenario (requires_edge_in) whose requiring entity
-- resolves ACTIVE while the required one resolves INACTIVE for any reason
-- (its own row, propagation, its class default, the element rule). The
-- activation rule propagates only explicit deactivations (an own inactive
-- row, or one propagated from such a row), so this lists the cases it does
-- not cover: a required entity off by its class default or by the element
-- rule, a requiring entity kept on by its own row, a requiring entity that
-- is a link. Each link is unpivoted into its two ids and joined once to
-- the scenario's inactive set (the form of excludes_violation_in; no
-- top-level CTE, so a correlated `sid` reaches the scenario scans,
-- engine_rules §15). A file without requires links passes -1 (no
-- scenario), so it computes no activation. Aliases prefixed `_rv_`.
-- @surface: internal
CREATE MACRO requires_violation_in(sid) AS TABLE
SELECT _rv_u.scenario_id, _rv_u.link_id, _rv_u.entity_id, _rv_u.required_id
FROM (SELECT _rv_r1.scenario_id, _rv_r1.link_id, _rv_r1.entity_id, _rv_r1.required_id,
             _rv_r1.entity_id AS id, FALSE AS is_b
      FROM requires_edge_in(CASE WHEN EXISTS (SELECT 1 FROM requires_edge _rv_e0)
                                 THEN sid ELSE -1 END) _rv_r1
      UNION ALL
      SELECT _rv_r2.scenario_id, _rv_r2.link_id, _rv_r2.entity_id, _rv_r2.required_id,
             _rv_r2.required_id, TRUE
      FROM requires_edge_in(CASE WHEN EXISTS (SELECT 1 FROM requires_edge _rv_e1)
                                 THEN sid ELSE -1 END) _rv_r2) _rv_u
LEFT JOIN entity_inactive_in(CASE WHEN EXISTS (SELECT 1 FROM requires_edge _rv_e2)
                                  THEN sid ELSE -1 END) _rv_i
       ON _rv_i.scenario_id = _rv_u.scenario_id AND _rv_i.entity_id = _rv_u.id
GROUP BY _rv_u.scenario_id, _rv_u.link_id, _rv_u.entity_id, _rv_u.required_id
HAVING bool_or(_rv_u.is_b AND _rv_i.entity_id IS NOT NULL)
   AND NOT bool_or(NOT _rv_u.is_b AND _rv_i.entity_id IS NOT NULL);

-- Requires violations: per current scenario, the requires links that apply
-- in it whose requiring entity (`entity_id`) is active while the required
-- one (`required_id`) is inactive (requires_violation_in). Advisory: the
-- activation rule switches the requiring entity off only when the
-- required one is EXPLICITLY deactivated (own row, or propagated from
-- one); this lists the rest (class default, element rule, an own row
-- keeping the requiring entity on). Computed per scenario (LATERAL), so a
-- filter on scenario_id costs one scenario (engine_rules §15).
-- @surface: advisory
CREATE VIEW audit_requires_violation AS
SELECT _arv_s.id AS scenario_id, _arv_v.link_id, _arv_v.entity_id, _arv_v.required_id
FROM scenario _arv_s,
     LATERAL requires_violation_in(_arv_s.id) _arv_v
WHERE _arv_s.valid_to_commit IS NULL;

-- The excludes violations of audit_excludes_violation for `sid` (NULL =
-- every current scenario, a scenario id = that one): the excludes links
-- that apply in the scenario (the link entity is active: its own row,
-- else its class default) whose two entities both resolve active (the
-- full activation rule, element rule included). Each link is unpivoted
-- into its three ids and joined once to the scenario's inactive set
-- (entity_inactive_in, scoped); a link none of whose ids is inactive is a
-- violation. No top-level CTE: a correlated `sid` (the LATERAL of
-- audit_excludes_violation) then still reaches the scenario scans
-- (engine_rules §15). A file without excludes links passes -1 (no
-- scenario) to the activation, so it computes none. Aliases prefixed
-- `_xv_` (hygiene: see entity_activation_own_in).
-- @surface: internal
CREATE MACRO excludes_violation_in(sid) AS TABLE
SELECT _xv_v.scenario_id, _xv_x.link_id, _xv_x.entity_id, _xv_x.excluded_id
FROM (
  SELECT _xv_s.id AS scenario_id, _xv_u.link_id
  FROM (SELECT _xv_e1.link_id, _xv_e1.link_id AS id FROM excludes_edge _xv_e1
        UNION ALL
        SELECT _xv_e2.link_id, _xv_e2.entity_id FROM excludes_edge _xv_e2
        UNION ALL
        SELECT _xv_e3.link_id, _xv_e3.excluded_id FROM excludes_edge _xv_e3) _xv_u
  CROSS JOIN (SELECT _xv_s0.id FROM scenario _xv_s0
              WHERE _xv_s0.valid_to_commit IS NULL AND (sid IS NULL OR _xv_s0.id = sid)) _xv_s
  LEFT JOIN entity_inactive_in(CASE WHEN EXISTS (SELECT 1 FROM excludes_edge _xv_e0)
                                    THEN sid ELSE -1 END) _xv_i
         ON _xv_i.scenario_id = _xv_s.id AND _xv_i.entity_id = _xv_u.id
  GROUP BY _xv_s.id, _xv_u.link_id
  HAVING count(_xv_i.entity_id) = 0
) _xv_v
JOIN excludes_edge _xv_x ON _xv_x.link_id = _xv_v.link_id
-- both entities current (a link whose element was closed by a raw edit; the
-- core closes the links of a deleted entity)
JOIN entity _xv_a ON _xv_a.id = _xv_x.entity_id AND _xv_a.valid_to_commit IS NULL
JOIN entity _xv_b ON _xv_b.id = _xv_x.excluded_id AND _xv_b.valid_to_commit IS NULL;

-- Excludes violations: per current scenario, the excludes links that apply
-- in it whose two entities both resolve active (excludes_violation_in).
-- Advisory only: nothing refuses such data, and resolution ignores
-- excludes links. Computed per scenario (LATERAL), so a filter on
-- scenario_id costs one scenario (engine_rules §15).
-- @surface: advisory
CREATE VIEW audit_excludes_violation AS
SELECT _aev_s.id AS scenario_id, _aev_v.link_id, _aev_v.entity_id, _aev_v.excluded_id
FROM scenario _aev_s,
     LATERAL excludes_violation_in(_aev_s.id) _aev_v
WHERE _aev_s.valid_to_commit IS NULL;

-- ---------------------------------------------------------------------------
-- History audits (these two read superseded/_hist rows by definition —
-- VMP Part 7 retraction note).

-- Horizon-aware: a history-free extract (an erasure_marker of
-- kind='horizon') keeps each key's surviving versions verbatim and drops
-- everything older, so its keys legitimately start above version 1. The
-- relaxation is PER KEY and only for keys that existed at the horizon: when
-- a key's lowest surviving version started at or before the newest horizon
-- commit, tiling is checked from that version (`base`); otherwise `base` is
-- 1, exactly as on a database without a horizon marker. A key created after
-- the horizon therefore still must start at 1, and a gap anywhere is still
-- caught. Contiguity is restated from the base: superseded versions tile
-- base..base+m-1 and the current version is base+m (base when nothing is
-- superseded).
--
-- Version-tiling + span coherence: superseded
-- rows per key must tile 1..m contiguously, with current version = m + 1
-- (or no current row after a delete); AND the validity spans must cohere in
-- version order — valid_from non-decreasing, each span closed before the
-- next opens, no reversed spans. Reversed spans are also blocked at entry
-- by the table CHECKs; the audit still watches for them (attached legacy
-- files, raw writes predating the CHECK). Any hit triggers the recovery
-- protocol (mark spans untrusted).
-- @surface: advisory
CREATE VIEW audit_history_tiling AS
WITH keyed AS (
  SELECT 'scalar' AS tier, entity_id, parameter_definition_id, alternative_id,
         0 AS i1_pos, 0 AS i2_pos, 0 AS i3_pos, 0 AS i4_pos,
         version, valid_from_commit, valid_to_commit
  FROM value_scalar
  UNION ALL
  SELECT 'long', entity_id, parameter_definition_id, alternative_id,
         i1_pos, i2_pos, i3_pos, i4_pos, version, valid_from_commit, valid_to_commit
  FROM value_long
  UNION ALL
  SELECT 'array', entity_id, parameter_definition_id, alternative_id,
         0, 0, 0, 0, version, valid_from_commit, NULL
  FROM value_array
  UNION ALL
  SELECT 'array', entity_id, parameter_definition_id, alternative_id,
         0, 0, 0, 0, version, valid_from_commit, valid_to_commit
  FROM value_array_hist
),
horizon AS (   -- newest history horizon (NULL on a database without one)
  SELECT max(horizon_commit) AS h FROM erasure_marker WHERE kind = 'horizon'
),
agg AS (
  SELECT tier, entity_id, parameter_definition_id, alternative_id,
         i1_pos, i2_pos, i3_pos, i4_pos,
         max(CASE WHEN valid_to_commit IS NULL THEN version END) AS current_version,
         count(*) FILTER (WHERE valid_to_commit IS NOT NULL) AS n_dead,
         min(version) FILTER (WHERE valid_to_commit IS NOT NULL) AS dead_min,
         max(version) FILTER (WHERE valid_to_commit IS NOT NULL) AS dead_max,
         count(DISTINCT version) FILTER (WHERE valid_to_commit IS NOT NULL) AS dead_distinct,
         min(version) AS min_version,
         arg_min(valid_from_commit, version) AS min_version_from
  FROM keyed
  GROUP BY ALL
),
based AS (
  SELECT agg.*,
         CASE WHEN horizon.h IS NOT NULL AND min_version_from <= horizon.h
              THEN min_version ELSE 1 END AS base
  FROM agg CROSS JOIN horizon
),
spans AS (   -- span coherence in version order, per key (critique F2)
  SELECT tier, entity_id, parameter_definition_id, alternative_id,
         i1_pos, i2_pos, i3_pos, i4_pos,
         version, valid_from_commit, valid_to_commit,
         lag(valid_from_commit) OVER w AS prev_from,
         lag(valid_to_commit)   OVER w AS prev_to
  FROM keyed
  WINDOW w AS (PARTITION BY tier, entity_id, parameter_definition_id,
                            alternative_id, i1_pos, i2_pos, i3_pos, i4_pos
               ORDER BY version)
)
SELECT tier, entity_id, parameter_definition_id, alternative_id,
       i1_pos, i2_pos, i3_pos, i4_pos,
       current_version, n_dead, dead_min, dead_max, dead_distinct,
       CASE
         WHEN n_dead = 0 AND current_version <> base
           THEN 'current version > 1 with no superseded rows'
         WHEN n_dead > 0 AND (dead_distinct <> n_dead OR dead_min <> base
                              OR dead_max <> base + n_dead - 1)
           THEN 'superseded versions do not tile 1..m'
         WHEN current_version IS NOT NULL AND n_dead > 0 AND current_version <> dead_max + 1
           THEN 'current version <> superseded max + 1'
       END AS problem
FROM based
WHERE problem IS NOT NULL
UNION ALL
SELECT tier, entity_id, parameter_definition_id, alternative_id,
       i1_pos, i2_pos, i3_pos, i4_pos,
       NULL AS current_version, NULL AS n_dead, NULL AS dead_min,
       NULL AS dead_max, NULL AS dead_distinct,
       CASE
         WHEN valid_to_commit IS NOT NULL AND valid_to_commit <= valid_from_commit
           THEN 'reversed validity span (to <= from)'
         WHEN prev_from IS NOT NULL AND valid_from_commit < prev_from
           THEN 'valid_from decreases with version'
         WHEN prev_to IS NOT NULL AND valid_from_commit < prev_to
           THEN 'validity spans overlap within key'
         WHEN prev_from IS NOT NULL AND prev_to IS NULL
           THEN 'non-final version has open span'
       END AS problem
FROM spans
WHERE problem IS NOT NULL;

-- Maintenance-health audit: per-tier dead fraction, _hist
-- volume, file size; advisory compaction thresholds (~30% dead — measured
-- 2.5x scan cost at 56% dead). Trigger is manual: compaction is a
-- first-class client-library operation, not a daemon.
-- @surface: advisory
CREATE VIEW audit_health AS
SELECT 'value_scalar' AS surface,
       count(*) FILTER (WHERE valid_to_commit IS NULL) AS live_rows,
       count(*) FILTER (WHERE valid_to_commit IS NOT NULL) AS dead_rows,
       round(count(*) FILTER (WHERE valid_to_commit IS NOT NULL)::DOUBLE / greatest(count(*), 1), 3) AS dead_fraction,
       count(*) FILTER (WHERE valid_to_commit IS NOT NULL)::DOUBLE / greatest(count(*), 1) > 0.30 AS compaction_advised,
       NULL::VARCHAR AS note
FROM value_scalar
UNION ALL
SELECT 'value_long',
       count(*) FILTER (WHERE valid_to_commit IS NULL),
       count(*) FILTER (WHERE valid_to_commit IS NOT NULL),
       round(count(*) FILTER (WHERE valid_to_commit IS NOT NULL)::DOUBLE / greatest(count(*), 1), 3),
       count(*) FILTER (WHERE valid_to_commit IS NOT NULL)::DOUBLE / greatest(count(*), 1) > 0.30,
       NULL
FROM value_long
UNION ALL
SELECT 'value_array (+_hist)',
       (SELECT count(*) FROM value_array),
       count(*),
       round(count(*)::DOUBLE / greatest((SELECT count(*) FROM value_array) + count(*), 1), 3),
       count(*)::DOUBLE / greatest((SELECT count(*) FROM value_array) + count(*), 1) > 0.30,
       'hist payload cells: ' || coalesce(sum(coalesce(len(values), len(values_int))), 0)
FROM value_array_hist
UNION ALL
-- one pass over the narrow tables (critique M8: the union used to run twice)
SELECT 'narrow tables (all)', live_rows, dead_rows, NULL, NULL, NULL
FROM (
  SELECT count(*) FILTER (WHERE valid_to_commit IS NULL) AS live_rows,
         count(*) FILTER (WHERE valid_to_commit IS NOT NULL) AS dead_rows
  FROM (
    SELECT valid_to_commit FROM database_property UNION ALL SELECT valid_to_commit FROM metadata_pair
    UNION ALL SELECT valid_to_commit FROM source UNION ALL SELECT valid_to_commit FROM license
    UNION ALL SELECT valid_to_commit FROM source_license UNION ALL SELECT valid_to_commit FROM metadata_role
    UNION ALL SELECT valid_to_commit FROM object_metadata_link
    UNION ALL SELECT valid_to_commit FROM value_metadata_link
    UNION ALL SELECT valid_to_commit FROM entity_class UNION ALL SELECT valid_to_commit FROM class_set
    UNION ALL SELECT valid_to_commit FROM class_set_member UNION ALL SELECT valid_to_commit FROM entity_class_dimension
    UNION ALL SELECT valid_to_commit FROM relevance_rule
    UNION ALL SELECT valid_to_commit FROM entity UNION ALL SELECT valid_to_commit FROM entity_element
    UNION ALL SELECT valid_to_commit FROM entity_location UNION ALL SELECT valid_to_commit FROM entity_layout
    UNION ALL SELECT valid_to_commit FROM alternative
    UNION ALL SELECT valid_to_commit FROM scenario UNION ALL SELECT valid_to_commit FROM scenario_alternative
    UNION ALL SELECT valid_to_commit FROM entity_alternative
    UNION ALL SELECT valid_to_commit FROM units_of_measure UNION ALL SELECT valid_to_commit FROM parameter_value_list
    UNION ALL SELECT valid_to_commit FROM list_value UNION ALL SELECT valid_to_commit FROM parameter_definition
    UNION ALL SELECT valid_to_commit FROM entity_parameter_unit UNION ALL SELECT valid_to_commit FROM parameter_type
    UNION ALL SELECT valid_to_commit FROM parameter_type_dimension
    UNION ALL SELECT valid_to_commit FROM definition_value_scalar
    UNION ALL SELECT valid_to_commit FROM definition_value_long
    UNION ALL SELECT valid_to_commit FROM definition_value_array
    UNION ALL SELECT valid_to_commit FROM display_mode
    UNION ALL SELECT valid_to_commit FROM entity_class_display_mode
    UNION ALL SELECT valid_to_commit FROM direction_rule
    UNION ALL SELECT valid_to_commit FROM semantic_annotation
  )
)
UNION ALL
SELECT 'database file', NULL, NULL, NULL, NULL, 'size: ' || database_size
FROM pragma_database_size();

-- A live value link older than its value's current version: every new value
-- version closes the value's links and reopens the kept ones at the same
-- commit, so a link that starts before the current version began means a
-- writer bypassed the keep / set / clear rule. Scoped to linked triples
-- before any span work. Both sides are clipped to the file's horizon (a
-- history-free extract's commit E: `value_timeline` clips long boundaries to
-- E while link rows keep their original valid_from), so extracts do not
-- fire it.
-- @surface: advisory
CREATE VIEW audit_value_link_version AS
WITH horizon AS (
  SELECT coalesce(max(at_commit), 0) AS e FROM erasure_marker WHERE kind = 'horizon'
), linked AS (
  SELECT entity_id, parameter_definition_id, alternative_id,
         min(valid_from_commit) AS link_from
  FROM value_metadata_link WHERE valid_to_commit IS NULL
  GROUP BY ALL
), version_start AS (
  SELECT l.entity_id, l.parameter_definition_id, l.alternative_id, l.link_from,
         coalesce(
           (SELECT max(s.valid_from_commit) FROM value_scalar s
             WHERE s.valid_to_commit IS NULL AND s.entity_id = l.entity_id
               AND s.parameter_definition_id = l.parameter_definition_id
               AND s.alternative_id = l.alternative_id),
           (SELECT max(g.valid_from_commit) FROM value_long g
             WHERE g.valid_to_commit IS NULL AND g.entity_id = l.entity_id
               AND g.parameter_definition_id = l.parameter_definition_id
               AND g.alternative_id = l.alternative_id),
           (SELECT max(a.valid_from_commit) FROM value_array a
             WHERE a.entity_id = l.entity_id
               AND a.parameter_definition_id = l.parameter_definition_id
               AND a.alternative_id = l.alternative_id)) AS value_from
  FROM linked l
)
SELECT v.entity_id, v.parameter_definition_id, v.alternative_id,
       v.link_from AS link_from_commit, v.value_from AS value_from_commit
FROM version_start v, horizon h
WHERE v.value_from IS NOT NULL
  AND greatest(v.link_from, h.e) < greatest(v.value_from, h.e);

-- Licenses not flagged as SPDX identifiers (free license names are allowed;
-- this lists them for review).
-- @surface: advisory
CREATE VIEW audit_license_non_spdx AS
SELECT id, name, title, path
FROM license WHERE valid_to_commit IS NULL AND NOT spdx;

-- ---------------------------------------------------------------------------
-- Erasure inventory (reporting, NOT blocking —
-- unlike the audit_* views above, a non-empty result is not damage: it is the
-- truthful record that hard erasure happened). One row per erasure_marker:
--   - scope resolution: the marker's id resolved to the RETAINED identity row
--     (D-E2 — identities are closed, never removed; `scope_unresolved` TRUE
--     means someone removed an identity row out of contract);
--   - the affected as-of range: any as-of at a commit < at_commit is refused
--     by the 110 guard (`last_unreliable_asof` = at_commit - 1 for the NEWEST
--     marker; earlier markers are subsumed by later ones);
--   - the erasure commit's who/when, for the history viewer's
--     "changed at commit C; content erased" rendering (VMP Part 5 UX).
-- Detection scope, stated honestly (erasure_compaction_plan §5.2): a PARTIAL
-- out-of-contract raw DELETE (some of a key's rows gone, no marker) breaks
-- version tiling and is surfaced by the Part-5 continuity audits
-- (audit_history_tiling), not here. A raw DELETE of EVERYTHING under an
-- alternative leaves no groups to tile and no marker — it is indistinguishable
-- from "never existed" and is NOT detectable by any audit; the sanctioned
-- erase path is safe against producing that state precisely because the
-- marker is written in the SAME transaction as the removal (atomicity: rows
-- gone ⇒ marker present, always).
-- @surface: advisory
CREATE VIEW audit_erasure AS
SELECT em.id AS marker_id,
       em.kind,
       em.alternative_id,
       em.entity_id,
       em.horizon_commit,
       CASE em.kind
         WHEN 'alternative' THEN
           (SELECT a.name FROM alternative a WHERE a.id = em.alternative_id
            ORDER BY a.version DESC LIMIT 1)
         WHEN 'entity' THEN
           (SELECT e.name FROM entity e WHERE e.id = em.entity_id
            ORDER BY e.version DESC LIMIT 1)
       END AS scope_name,
       CASE em.kind
         WHEN 'alternative' THEN
           NOT EXISTS (SELECT 1 FROM alternative a WHERE a.id = em.alternative_id)
         WHEN 'entity' THEN
           NOT EXISTS (SELECT 1 FROM entity e WHERE e.id = em.entity_id)
         WHEN 'horizon' THEN FALSE  -- scope is a commit id, engine-FK-enforced
         ELSE TRUE   -- unknown kind (should be unrepresentable under the DDL
                     -- CHECK; belt for attached out-of-contract files)
       END AS scope_unresolved,
       em.at_commit,
       em.at_commit - 1 AS last_unreliable_asof,
       c.timestamp AS erased_at,
       c.user AS erased_by,
       em.rows_removed,
       em.bytes_estimate,
       em.continuation_db,
       em.note
FROM erasure_marker em
JOIN commit c ON c.id = em.at_commit;
