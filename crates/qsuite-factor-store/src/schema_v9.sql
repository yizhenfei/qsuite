CREATE TABLE study_templates (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    key         TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL UNIQUE,
    description TEXT NOT NULL DEFAULT '',
    is_default  INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    created_at  TEXT NOT NULL,
    updated_at  TEXT NOT NULL
);

CREATE UNIQUE INDEX idx_study_templates_single_default ON study_templates(is_default) WHERE is_default = 1;

CREATE TABLE study_template_segments (
    template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL CHECK (seq >= 1),
    name        TEXT NOT NULL,
    PRIMARY KEY (template_id, seq)
);

CREATE TABLE study_template_phases (
    template_id INTEGER NOT NULL REFERENCES study_templates(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_mining', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (template_id, phase_kind),
    FOREIGN KEY (template_id, segment_seq) REFERENCES study_template_segments(template_id, seq) ON DELETE CASCADE
);

CREATE TABLE studies (
    id                  INTEGER PRIMARY KEY AUTOINCREMENT,
    name                TEXT NOT NULL UNIQUE,
    description         TEXT NOT NULL DEFAULT '',
    universe            TEXT NOT NULL,
    benchmark           TEXT NOT NULL,
    min_list_days       INTEGER NOT NULL DEFAULT 60,
    neutralize          TEXT NOT NULL,
    exec_price          TEXT NOT NULL CHECK (exec_price IN ('open', 'vwap')),
    current_segment_seq INTEGER NOT NULL DEFAULT 1 CHECK (current_segment_seq >= 1),
    status              TEXT NOT NULL DEFAULT 'active'
                        CHECK (status IN ('active', 'completed', 'voided')),
    is_default          INTEGER NOT NULL DEFAULT 0 CHECK (is_default IN (0, 1)),
    created_at          TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE UNIQUE INDEX idx_studies_single_default ON studies(is_default) WHERE is_default = 1;

CREATE TABLE study_segments (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    seq         INTEGER NOT NULL CHECK (seq >= 1),
    name        TEXT NOT NULL,
    start_date  TEXT NOT NULL,
    end_date    TEXT,
    unlocked_at TEXT,
    PRIMARY KEY (study_id, seq)
);

CREATE TABLE study_phases (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    phase_kind  TEXT NOT NULL CHECK (phase_kind IN (
                    'factor_mining', 'factor_combine', 'strategy_backtest', 'holdout_audit'
                )),
    segment_seq INTEGER NOT NULL,
    PRIMARY KEY (study_id, phase_kind),
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

CREATE TABLE study_factors (
    study_id    INTEGER NOT NULL REFERENCES studies(id) ON DELETE CASCADE,
    factor_id   INTEGER NOT NULL REFERENCES factors(id),
    status      TEXT NOT NULL CHECK (status IN ('draft', 'evaluated', 'accepted', 'rejected')),
    status_note TEXT,
    origin      TEXT NOT NULL CHECK (origin IN ('mined', 'manual', 'combined')),
    added_at    TEXT NOT NULL,
    updated_at  TEXT NOT NULL,
    PRIMARY KEY (study_id, factor_id)
);

CREATE INDEX idx_study_factors_status ON study_factors(study_id, status);
CREATE INDEX idx_study_factors_factor ON study_factors(factor_id);

CREATE TABLE study_segment_evals (
    study_id    INTEGER NOT NULL,
    factor_id   INTEGER NOT NULL,
    segment_seq INTEGER NOT NULL,
    eval_id     INTEGER NOT NULL REFERENCES factor_evals(id),
    PRIMARY KEY (study_id, factor_id, segment_seq),
    FOREIGN KEY (study_id, factor_id) REFERENCES study_factors(study_id, factor_id) ON DELETE CASCADE,
    FOREIGN KEY (study_id, segment_seq) REFERENCES study_segments(study_id, seq) ON DELETE CASCADE
);

WITH seeds(id,key,name,description,is_default) AS (VALUES
    (1,'standard_2seg','标准两段（样本内研发 + 样本外留出）','常规全周期跨牛熊迭代研究；样本内联合完成挖掘、合成与策略回测，末段留出样本外验收',1),
    (2,'staged_3seg','分阶段三段（挖掘与合成回测隔离）','因子挖掘独立使用首段，合成与策略回测隔离在第二段，末段留出样本外验收',0),
    (3,'strict_4seg','严格四段（全环节独占）','历史充足且需分别深度调优 LightGBM 超参与复杂策略参数，各环节独占样本段',0),
    (4,'direct_3seg','无合成三段（公式直驱策略）','跳过 LightGBM 合成，直接以公式因子构建规则型交易策略',0)
)
INSERT INTO study_templates(id,key,name,description,is_default,created_at,updated_at)
SELECT *,strftime('%Y-%m-%dT%H:%M:%SZ','now'),strftime('%Y-%m-%dT%H:%M:%SZ','now') FROM seeds;

INSERT INTO study_template_segments(template_id,seq,name) VALUES
    (1,1,'样本内研发段'),(1,2,'样本外留出段'),
    (2,1,'因子训练段'),(2,2,'组合与策略验证段'),(2,3,'样本外留出段'),
    (3,1,'因子训练段'),(3,2,'组合验证段'),(3,3,'策略验证段'),(3,4,'样本外留出段'),
    (4,1,'因子训练段'),(4,2,'策略验证段'),(4,3,'样本外留出段');

INSERT INTO study_template_phases(template_id,phase_kind,segment_seq) VALUES
    (1,'factor_mining',1),(1,'factor_combine',1),(1,'strategy_backtest',1),(1,'holdout_audit',2),
    (2,'factor_mining',1),(2,'factor_combine',2),(2,'strategy_backtest',2),(2,'holdout_audit',3),
    (3,'factor_mining',1),(3,'factor_combine',2),(3,'strategy_backtest',3),(3,'holdout_audit',4),
    (4,'factor_mining',1),(4,'strategy_backtest',2),(4,'holdout_audit',3);

ALTER TABLE mining_runs ADD COLUMN study_id INTEGER REFERENCES studies(id);
CREATE INDEX idx_mining_runs_study ON mining_runs(study_id, id DESC);

WITH dominant AS (
    SELECT universe,benchmark,min_list_days,neutralize,exec_price FROM factor_evals
    GROUP BY universe,benchmark,min_list_days,neutralize,exec_price
    ORDER BY COUNT(*) DESC,MAX(id) DESC LIMIT 1
)
INSERT INTO studies(id,name,description,universe,benchmark,min_list_days,neutralize,exec_price,
                    current_segment_seq,status,is_default,created_at,updated_at)
SELECT 1,'legacy_baseline','系统升级自动归档的存量因子与挖掘基线课题',
       COALESCE(universe,'all-stock'),COALESCE(benchmark,'000300.SH'),COALESCE(min_list_days,60),
       COALESCE(neutralize,'sector'),CASE WHEN exec_price IN ('open','vwap') THEN exec_price ELSE 'open' END,
       1,'active',1,strftime('%Y-%m-%dT%H:%M:%SZ','now'),strftime('%Y-%m-%dT%H:%M:%SZ','now')
FROM (SELECT 1) LEFT JOIN dominant ON 1
WHERE EXISTS (SELECT 1 FROM factors) OR EXISTS (SELECT 1 FROM mining_runs);

INSERT INTO study_segments(study_id,seq,name,start_date,end_date,unlocked_at)
SELECT id,1,'存量研发全样本段',COALESCE((SELECT MIN(start_date) FROM factor_evals),'1990-01-01'),NULL,created_at
FROM studies WHERE id=1;

WITH legacy_phases(phase_kind) AS (VALUES ('factor_mining'),('factor_combine'),('strategy_backtest'))
INSERT INTO study_phases(study_id,phase_kind,segment_seq)
SELECT 1,phase_kind,1 FROM legacy_phases WHERE EXISTS(SELECT 1 FROM studies WHERE id=1);

INSERT INTO study_factors(study_id,factor_id,status,status_note,origin,added_at,updated_at)
SELECT 1,id,status,status_note,
       CASE WHEN kind='lgbm' THEN 'combined' WHEN source='llm' THEN 'mined' ELSE 'manual' END,
       created_at,updated_at FROM factors;

INSERT INTO study_segment_evals(study_id,factor_id,segment_seq,eval_id)
SELECT 1,f.id,1,e.id FROM factors f JOIN factor_evals e ON e.id=(
    SELECT id FROM factor_evals WHERE factor_id=f.id
    ORDER BY (universe=(SELECT universe FROM studies WHERE id=1)) DESC,evaluated_at DESC,id DESC LIMIT 1
);

UPDATE mining_runs SET study_id=1 WHERE study_id IS NULL;
ALTER TABLE factors DROP COLUMN status;
ALTER TABLE factors DROP COLUMN status_note;
