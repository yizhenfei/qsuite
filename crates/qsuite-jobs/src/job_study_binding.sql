ALTER TABLE jobs ADD COLUMN study_id INTEGER;
CREATE INDEX jobs_study ON jobs(study_id, status, id);

UPDATE jobs
SET study_id = 1
WHERE study_id IS NULL
  AND EXISTS (SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'studies')
  AND EXISTS (SELECT 1 FROM studies WHERE id = 1);
