-- A version belongs to the fixed set. Re-importing never updates old members.
CREATE TABLE study_factor_set_arena_versions (
    set_id           INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
    version          INTEGER NOT NULL CHECK (version > 0),
    segment_seq      INTEGER NOT NULL CHECK (segment_seq > 0),
    options_json     TEXT NOT NULL CHECK (json_valid(options_json)),
    created_at       TEXT NOT NULL,
    PRIMARY KEY (set_id, version)
) WITHOUT ROWID;

CREATE TABLE study_factor_set_arena_members (
    set_id             INTEGER NOT NULL,
    version            INTEGER NOT NULL,
    factor_id          INTEGER NOT NULL REFERENCES factors(id),
    discovery_end_date TEXT NOT NULL,
    expr_hash          TEXT NOT NULL,
    PRIMARY KEY (set_id, version, factor_id),
    FOREIGN KEY (set_id, version)
        REFERENCES study_factor_set_arena_versions(set_id, version) ON DELETE CASCADE
) WITHOUT ROWID;
CREATE INDEX idx_study_factor_set_arena_members_factor ON study_factor_set_arena_members(factor_id);

-- Readers of a fixed set see its latest complete snapshot. Rolling builds
-- resolve their pinned revision directly, never through this view.
CREATE VIEW study_factor_set_current_items AS
SELECT set_id, factor_id, folded_count, active_slices, total_slices
FROM study_factor_set_items
UNION ALL
SELECT m.set_id, m.factor_id, 0, 0, 0
FROM study_factor_set_arena_members m
WHERE m.version = (SELECT MAX(v.version) FROM study_factor_set_arena_versions v
                   WHERE v.set_id = m.set_id);
