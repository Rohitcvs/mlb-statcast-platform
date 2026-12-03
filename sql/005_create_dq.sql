-- 005: data-quality history. Every check (contract, schema drift, row rules, completeness, volume, freshness,
-- dbt tests) writes one row per subject per run, so failures can be queried, trended and explained later.

CREATE SCHEMA IF NOT EXISTS dq;

CREATE TABLE dq.check_results (
    result_id  bigserial   PRIMARY KEY,
    run_id     uuid        NOT NULL,                 -- one id per job run; groups the rows it wrote
    run_at     timestamptz NOT NULL,
    check_name text        NOT NULL,                 -- e.g. schema_drift.missing_required, completeness.missing_games
    layer      text        NOT NULL CHECK (layer IN ('bronze', 'silver', 'gold', 'dbt')),
    subject    text        NOT NULL,                 -- what was checked: a game date, a table, a dbt node
    severity   text        NOT NULL CHECK (severity IN ('error', 'warn')),       -- what a failure means
    status     text        NOT NULL CHECK (status IN ('pass', 'warn', 'fail', 'skip')),  -- what happened
    observed   text,                                 -- the measured value, human-readable
    expected   text,                                 -- the threshold or promise it was compared to
    details    jsonb       NOT NULL DEFAULT '{}'     -- machine-readable specifics (game ids, counts, ...)
);

-- "Latest result per check and subject" and "history of one check" both start from these columns.
CREATE INDEX idx_check_results_latest ON dq.check_results (check_name, subject, run_at DESC, result_id DESC);
CREATE INDEX idx_check_results_problems ON dq.check_results (run_at) WHERE status IN ('warn', 'fail');

-- What is true right now: the newest result for every (check_name, subject). A failure disappears from here
-- as soon as a later run passes the same check, while check_results keeps the history.
CREATE VIEW dq.latest AS
SELECT DISTINCT ON (check_name, subject)
    result_id, run_id, run_at, check_name, layer, subject, severity, status, observed, expected, details
FROM dq.check_results
ORDER BY check_name, subject, run_at DESC, result_id DESC;

-- The schema (column names + inferred types) of each Bronze file. One row per (day, schema); rereading the same
-- schema only bumps last_seen_at, so a second row for a day, or a new schema_hash, is visible drift.
CREATE TABLE dq.schema_snapshots (
    game_date        date        NOT NULL,
    schema_hash      text        NOT NULL,
    contract_version text        NOT NULL,
    column_count     integer     NOT NULL,
    columns          jsonb       NOT NULL,           -- [{"name": ..., "type": ...}, ...] in file order
    first_seen_at    timestamptz NOT NULL DEFAULT now(),
    last_seen_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (game_date, schema_hash)
);
