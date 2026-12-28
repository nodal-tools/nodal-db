-- 060_display.sql — authored display modes (Spine-Toolbox #2492).
-- REOPENS the SDP Part 1 / Decision 7 drop (amended by Decision 12): display
-- modes are the tool developer's AUTHORED, shareable presentation model
-- (creator / user / result-checking), not one user's transient view state, so
-- they travel with the data. Per-user filters/zoom/selection stay editor-side
-- (sidecar), unchanged. See specs/display_mode_schema_proposal.md.
-- Category = authored schema-level config (same as entity_class): versioned
-- identically (from/to-commit), so the companion surface mirrors entity_class
-- (current view, as-of macro, dangling-ref audit).

-- A named display mode (Spine `display_mode`): carried as authored intent
-- (Decision 12).
CREATE TABLE display_mode (
  id                BIGINT NOT NULL DEFAULT nextval('seq_display_mode'),
  name              VARCHAR NOT NULL,  -- name is free-text (was #2373 [A-Za-z0-9_]+; relaxed for Spine/FlexTool interop — CreateDisplayMode enforces CreateAlternative's rule: not blank, stored as given in NFC (not trimmed), unique by lower(name))
  description       VARCHAR,
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_id   BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN id END) VIRTUAL,
  cur_name VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN lower(name) END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_display_mode ON display_mode (cur_id);
-- case-preserving storage, case-insensitive uniqueness (#1302, Decision 11):
CREATE UNIQUE INDEX uq_display_mode_name ON display_mode (cur_name);

-- Per (mode, entity_class) presentation (Spine `entity_class_display_mode`,
-- #2492): visibility (greyed-not-hidden per #2492), per-mode order, colours.
-- FK intent to display_mode / entity_class is view-validated (deviation D1:
-- DuckDB cannot FK a versioned target) -> audit_dangling_ref. display_status
-- CHECK matches Spine exactly (visible|hidden|greyed_out); the font (text),
-- background (fill) and outline colours are hex strings, written by the core
-- as `#rrggbb` (no CHECK: the writer checks the form). `shape` is how a graph
-- draws the class's entities: a word the writer checks against its list
-- (`hexagon`, `dot`, `hidden`; stored in lower case; `hidden` = no mark,
-- not the display status), no CHECK, so a new shape is one more word in the
-- code, not a schema change; NULL = not declared (the client's default). It is not `entity_location.shape`, which is a geometry.
-- `size` is how large a graph draws them, checked the same way (`small`,
-- `normal`, `large`); NULL = not declared (`normal`). `badge` is whether a
-- graph marks them with a badge, checked the same way (`on`, `off`); NULL =
-- not declared (the client draws `off`). Shape, size and badge are
-- independent. None of these ever blocks a class delete; they close with the
-- class.
CREATE TABLE entity_class_display_mode (
  display_mode_id   BIGINT NOT NULL,
  entity_class_id   BIGINT NOT NULL,
  display_status    VARCHAR NOT NULL DEFAULT 'visible' CHECK (display_status IN ('visible','hidden','greyed_out')),  -- #2492
  display_order     INTEGER,                             -- per-mode order (distinct from entity_class.display_order, #691)
  font_color        VARCHAR,
  background_color  VARCHAR,
  outline_color     VARCHAR,
  shape             VARCHAR,   -- how a graph draws the class's entities; NULL = not declared
  size              VARCHAR,   -- how large a graph draws them; NULL = not declared (normal)
  badge             VARCHAR,   -- whether a graph marks them with a badge; NULL = not declared (off)
  valid_from_commit BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit   BIGINT REFERENCES commit(id),
  version           INTEGER  NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_dm BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN display_mode_id END) VIRTUAL,
  cur_ec BIGINT GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_class_id END) VIRTUAL
);
CREATE UNIQUE INDEX one_current_ecdm ON entity_class_display_mode (cur_dm, cur_ec);

-- Arc direction of a class's entities (2+ dimensions): one rule per class,
-- the current rows of one entity_class_id. Exactly one `default` row
-- (value_text ''), plus one row per mapped value of the direction parameter
-- (value_kind string / bool / int; value_text the value: data, compared byte
-- for byte; 'true'/'false'; decimal int). parameter_definition_id is the same
-- on every row of a rule, NULL for a fixed direction. parameter_dimension
-- (same on every row) says whose parameter it is: NULL = the class's own;
-- k = the parameter of the class at dimension k (a class, not a class set),
-- read from the entity's element at position k (FlexTool:
-- connection__node__node reads connection.transfer_method at 1). An entity
-- takes the direction mapped to its value of the parameter, else the
-- default row's; a class without a rule is 'none'. forward = from the lower
-- to the higher element position. Ids, so class and parameter renames
-- follow. The rows close with their class (never blocking a delete) and
-- with their parameter (blocking a cascade: false delete of it).
CREATE TABLE direction_rule (
  entity_class_id         BIGINT  NOT NULL,
  value_kind              VARCHAR NOT NULL
    CHECK (value_kind IN ('default', 'string', 'bool', 'int')),
  value_text              VARCHAR NOT NULL,
  direction               VARCHAR NOT NULL
    CHECK (direction IN ('none', 'forward', 'reverse', 'both')),
  parameter_definition_id BIGINT,
  parameter_dimension     INTEGER CHECK (parameter_dimension >= 1),
  valid_from_commit       BIGINT NOT NULL REFERENCES commit(id),
  valid_to_commit         BIGINT REFERENCES commit(id),
  version                 INTEGER NOT NULL DEFAULT 1,
  CHECK (valid_to_commit IS NULL OR valid_to_commit > valid_from_commit),  -- span coherence (critique F2)
  cur_c BIGINT  GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN entity_class_id END) VIRTUAL,
  cur_k VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN value_kind END) VIRTUAL,
  cur_v VARCHAR GENERATED ALWAYS AS (CASE WHEN valid_to_commit IS NULL THEN value_text END) VIRTUAL
);
-- The class leads, as in the other class-keyed indexes; the rows are few
-- (one rule per arc class), so the key order (engine_rules §4) costs nothing.
CREATE UNIQUE INDEX one_current_direction_rule ON direction_rule (cur_c, cur_k, cur_v);
