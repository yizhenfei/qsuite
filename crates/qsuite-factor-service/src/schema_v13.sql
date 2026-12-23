CREATE TABLE study_factor_sets (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    study_id INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    name TEXT NOT NULL,
    description TEXT,
    source_kind TEXT NOT NULL CHECK (source_kind IN ('seed_import','derived','model_prune','manual')),
    parent_set_id INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL,
    secondary_set_id INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL,
    source_seed_run_id INTEGER REFERENCES study_seed_runs(id) ON DELETE SET NULL,
    source_model_id INTEGER REFERENCES factors(id) ON DELETE SET NULL,
    spec_json TEXT NOT NULL DEFAULT '{}',
    factor_count INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE (study_id, name)
);
CREATE TABLE study_factor_set_items (
    set_id INTEGER NOT NULL REFERENCES study_factor_sets(id) ON DELETE CASCADE,
    factor_id INTEGER NOT NULL REFERENCES factors(id) ON DELETE CASCADE,
    folded_count INTEGER NOT NULL DEFAULT 0,
    max_corr_to_rep REAL,
    PRIMARY KEY (set_id, factor_id)
);
CREATE INDEX idx_study_factor_sets_study ON study_factor_sets(study_id, id DESC);
CREATE INDEX idx_study_factor_set_items_factor ON study_factor_set_items(factor_id);
ALTER TABLE study_combine_runs ADD COLUMN factor_set_id INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL;
ALTER TABLE factor_lgbm_specs ADD COLUMN factor_set_id INTEGER REFERENCES study_factor_sets(id) ON DELETE SET NULL;

CREATE TEMP TABLE seed_members AS
SELECT DISTINCT r.id AS run_id, f.id AS factor_id
FROM study_seed_runs r
JOIN json_each(CASE WHEN json_valid(r.report_json) THEN r.report_json END, '$.accepted_factor_ids') j
JOIN study_factors sf ON sf.study_id=r.study_id AND sf.factor_id=CAST(j.value AS INTEGER) AND sf.status='accepted'
JOIN factors f ON f.id=sf.factor_id AND f.kind='expr'
WHERE r.status='completed';

INSERT INTO study_factor_sets(study_id,name,description,source_kind,source_seed_run_id,spec_json,factor_count,created_at,updated_at)
SELECT r.study_id,'导入批次 #' || r.id,NULL,'seed_import',r.id,'{}',count(*),
       coalesce(r.finished_at,r.created_at),r.updated_at
FROM study_seed_runs r JOIN seed_members m ON m.run_id=r.id
GROUP BY r.id ORDER BY r.id;

INSERT INTO study_factor_set_items(set_id,factor_id)
SELECT s.id,m.factor_id FROM seed_members m JOIN study_factor_sets s ON s.source_seed_run_id=m.run_id;
DROP TABLE temp.seed_members;
