CREATE TABLE IF NOT EXISTS rework_ignored_paths
(
    patterns  Array(String),
    regex     String,
    synced_at DateTime64(6, 'UTC') DEFAULT now64(6)
)
ENGINE = ReplacingMergeTree(synced_at)
ORDER BY tuple()
