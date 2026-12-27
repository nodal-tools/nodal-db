-- 010_entities.sql — entity classes, class-sets, dimensions, entities,
-- elements, locations.
-- SDP Part 1 rows `entity_class`, `entity_class_dimension`,
-- `superclass_subclass` (replaced by class-set, Decision 5), `entity`,
-- `entity_element`, `entity_location`; SDP Part 2 "Validation philosophy"
-- (name rules: #2373 charset relaxed to free-text — writer enforces a
-- non-empty/no-control-char/trimmed hygiene floor; #1302 case-insensitive
-- uniqueness retained); VMP Part 5 (from/to on all narrow mutable tables).

-- Entity class (SDP Part 1 `entity_class`): carried, pruned. Keeps
-- active_by_default (resolution semantics), display_order (authored template
-- presentation, #691), required (feeds completeness views, #3133).
-- display_icon / hidden are NOT carried (editor layer).
CREATE TABLE entity_class (
  id                BIGINT NOT NULL DEFAULT nextval('seq_entity_class'),
  name              VARCHAR NOT NULL,  -- name is free-text (was #2373 [A-Za-z0-9_]+; relaxed for Spine/FlexTool interop — writer enforces a non-empty/no-control-char/trimmed hygiene floor)
  description       VARCHAR,
  active_by_default BOOLEAN NOT NULL DEFAULT TRUE,   -- resolution semantics (SDP Part 1)
  required          BOOLEAN NOT NULL DEFAULT FALSE,  -- completeness marker (#3133)
  display_order     INTEGER,                         -- authored template order (#691)
  -- The class's role (the core checks the shape on every write that sets it):
  -- 'plain'; 'group' (0-D; its entities are groups: dimension 1 of the
  -- membership classes);
  -- the link roles, 2-D, whose entities are links between element 1 (a) and
  -- element 2 (b) that apply per their own activation rows only:
  -- 'requires' (a requires b: b deactivated => a inactive; `requires_edge`)
  -- and 'excludes' (a and b should not both be active; advisory,
  -- `excludes_edge`, `audit_excludes_violation`);
  -- the membership roles, 2 or more dimensions with a 'group' class at
  -- dimension 1: an entity (g, m2, ..., mn) says the tuple (m2, ..., mn) is
  -- a member of the group g (`group_member`); ordinary N-D entities for
  -- activation (the element rule, no propagation): 'membership' (no
  -- parameter definitions) and 'membership_param' (with parameters).
  role              VARCHAR NOT NULL DEFAULT 'plain'
                    CHECK (role IN ('plain', 'group', 'requires', 'excludes',
                                    'membership', 'membership_param')),
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_id   BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN id END) VIRTUAL,
  cur_name VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN lower(name) END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_entity_class ON entity_class (cur_id);
-- case-preserving storage, case-insensitive uniqueness (#1302, Decision 11):
CREATE UNIQUE INDEX uq_entity_class_name ON entity_class (cur_name);

-- Named class-set (Decision 5, replaces superclass_subclass): union-type
-- semantics with inheritance connotations stripped. Usable as a dimension
-- type wherever a class can be; not a class, cannot have entities, no
-- chains/nesting. Split into a header + member relation so a set has a
-- stable id referenceable from entity_class_dimension (deviation D2; the
-- member relation is the plan's (set, member_class) table).
CREATE TABLE class_set (
  id                BIGINT NOT NULL DEFAULT nextval('seq_class_set'),
  name              VARCHAR NOT NULL,  -- name is free-text (was #2373 [A-Za-z0-9_]+; relaxed for Spine/FlexTool interop — writer enforces a non-empty/no-control-char/trimmed hygiene floor)
  description       VARCHAR,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_id   BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN id END) VIRTUAL,
  cur_name VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN lower(name) END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_class_set ON class_set (cur_id);
CREATE UNIQUE INDEX uq_class_set_name ON class_set (cur_name);

CREATE TABLE class_set_member (
  class_set_id      BIGINT NOT NULL,
  member_class_id   BIGINT NOT NULL,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_s BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN class_set_id END) VIRTUAL,
  cur_c BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN member_class_id END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_class_set_member ON class_set_member (cur_s, cur_c);
-- Entity-name uniqueness across a set's members (#2364, composes with
-- Decision 11): cross-table -> audit_class_set_entity_name_dup view.

-- N-dimensional classes (SDP Part 1 `entity_class_dimension`, carried as-is;
-- Decision 5 rider: a dimension may be typed by a class OR by a class-set).
CREATE TABLE entity_class_dimension (
  entity_class_id        BIGINT NOT NULL,
  position               TINYINT NOT NULL CHECK (position >= 1),
  dimension_class_id     BIGINT,   -- exactly one of the two typing columns:
  dimension_class_set_id BIGINT,
  valid_from_commit      BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit        BIGINT REFERENCES commit(id),
  version                INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  CHECK ((dimension_class_id IS NULL) <> (dimension_class_set_id IS NULL)),
  cur_c BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_class_id END) VIRTUAL,
  cur_p TINYINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN position END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_ec_dimension ON entity_class_dimension (cur_c, cur_p);

-- Relevance rules (specs/membership_roles_2026-12-20.md §5). One row per
-- SOURCE of a rule; a rule is the current rows of one (entity_class_id,
-- positions). An entity of the ruled class K is valid iff, for some source
-- (target class C, target positions Q), a current entity f of C has
-- f.element[Q_i] = e.element[P_i] for every i. Positions are 1-based
-- entity_element positions in canonical text ('2,3'): P ascending, Q
-- permuted with it. Class ids, so class renames follow. Writer-enforced at
-- the end of each save; audit_relevance_violation finds the rest. Text
-- positions, not INTEGER[]: a unique index needs scalar keys. The rows are
-- few (tens per template), so the key order (engine_rules §4) costs
-- nothing; the class leads, as in the other class-keyed indexes.
CREATE TABLE relevance_rule (
  entity_class_id   BIGINT  NOT NULL,
  positions         VARCHAR NOT NULL,
  target_class_id   BIGINT  NOT NULL,
  target_positions  VARCHAR NOT NULL,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_k BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_class_id END) VIRTUAL,
  cur_p VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN positions END) VIRTUAL,
  cur_t BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN target_class_id END) VIRTUAL,
  cur_q VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN target_positions END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_relevance_rule ON relevance_rule (cur_k, cur_p, cur_t, cur_q);

-- Entity (SDP Part 1 `entity`): day-one name rules; ids durable (#3218).
CREATE TABLE entity (
  id                BIGINT NOT NULL DEFAULT nextval('seq_entity'),
  entity_class_id   BIGINT NOT NULL,
  name              VARCHAR NOT NULL,  -- name is free-text (was #2373 [A-Za-z0-9_]+; relaxed for Spine/FlexTool interop — writer enforces a non-empty/no-control-char/trimmed hygiene floor)
  description       VARCHAR,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_id   BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN id END) VIRTUAL,
  cur_cls  BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_class_id END) VIRTUAL,
  cur_name VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN lower(name) END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_entity ON entity (cur_id);
-- Base/base collisions impossible within a class (#1302):
CREATE UNIQUE INDEX uq_entity_name ON entity (cur_cls, cur_name);
-- Access path for single-name entity lookups (not integrity: uq_entity_name
-- is). DuckDB 2.0 scans through an index only when the scan carries no
-- other filter, so lookups query it behind a fence:
--   SELECT … FROM (SELECT … FROM entity WHERE lower(name) = lower(?) OFFSET 0)
--   WHERE entity_class_id = ? AND valid_to_commit IS NULL
-- Guard: crates/nodal-db-core/tests/entity_name_index_scan.rs.
CREATE INDEX ix_entity_lname ON entity (lower(name));

-- N-D entity membership (SDP Part 1 `entity_element`, carried as-is).
-- Plan intent: FK-enforced so importing over missing members fails (#1015).
-- DuckDB cannot FK a versioned target (no unique id) -> writer-enforced +
-- audit_dangling_ref view (deviation D1).
CREATE TABLE entity_element (
  entity_id         BIGINT NOT NULL,
  position          TINYINT NOT NULL CHECK (position >= 1),
  element_entity_id BIGINT NOT NULL,   -- may itself be an N-D entity (Decision 5 resolution of #2364)
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_e BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_id END) VIRTUAL,
  cur_p TINYINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN position END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_entity_element ON entity_element (cur_e, cur_p);

-- Geographic position is model data, not presentation (SDP Part 1
-- `entity_location`); graph-layout positions do NOT live here (Decision 7,
-- amended 2026-12-27: they are `entity_layout`, below).
CREATE TABLE entity_location (
  entity_id         BIGINT NOT NULL,
  lat               DOUBLE,    -- latitude, decimal degrees, WGS 84 (EPSG:4326), north positive
  lon               DOUBLE,    -- longitude, decimal degrees, WGS 84 (EPSG:4326), east positive
  alt               DOUBLE,    -- altitude, metres above mean sea level; optional (height above ground belongs in parameters, e.g. hub height)
  shape             VARCHAR,   -- geometry document (e.g. GeoJSON, whose coordinates are WGS 84 too); interpretation is client-layer
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_e BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_id END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_entity_location ON entity_location (cur_e);

-- Shared graph-layout position in abstract layout units: x right, y down.
-- Presentation, not geography (entity_location); one position per entity
-- (0-D or N-D), not per alternative (Decision 7, amended 2026-12-27). Its
-- own table, so a drag never writes a new version of the entity or its
-- location. Closes with its entity and never blocks a delete.
CREATE TABLE entity_layout (
  entity_id         BIGINT NOT NULL,
  graph_x           DOUBLE NOT NULL,
  graph_y           DOUBLE NOT NULL,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_e BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_id END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_entity_layout ON entity_layout (cur_e);
