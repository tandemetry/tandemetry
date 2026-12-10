CREATE TABLE IF NOT EXISTS pull_request_attributions
(
    repo_id       UInt64,
    repo          String,
    pull_request  UInt32,
    label         LowCardinality(String),
    agent         LowCardinality(Nullable(String)),
    rule_kind     LowCardinality(Nullable(String)),
    rule_value    Nullable(String),
    confidence    LowCardinality(Nullable(String)),
    attributed_at DateTime64(6, 'UTC')
)
ENGINE = ReplacingMergeTree(attributed_at)
ORDER BY (repo_id, pull_request)
