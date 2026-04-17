CREATE TABLE IF NOT EXISTS data_input (
    player_id      UInt64,
    game_mode      LowCardinality(String),
    session_points Float64,
    played_at      DateTime
) ENGINE = ReplacingMergeTree(played_at)
PARTITION BY toYYYYMM(played_at)
ORDER BY player_id;

CREATE TABLE IF NOT EXISTS data_output (
    game_mode      LowCardinality(String),
    total_points   Float64,
    avg_points     Float64,
    session_count  UInt64,
    range_key      UInt32,
    calculated_at  DateTime
) ENGINE = ReplacingMergeTree(calculated_at)
ORDER BY (range_key, game_mode);
