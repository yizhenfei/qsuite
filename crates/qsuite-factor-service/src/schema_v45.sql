-- Omitted keys inherit defaults, JSON null disables a gate, numbers set thresholds.
ALTER TABLE mining_arenas ADD COLUMN period_gates_json TEXT NOT NULL DEFAULT '{}'
    CHECK (json_valid(period_gates_json) AND json_type(period_gates_json) = 'object');
