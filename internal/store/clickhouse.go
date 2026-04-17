package store

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

type ClickHouse struct {
	conn driver.Conn
}

type Progress struct {
	Rows      uint64
	Bytes     uint64
	TotalRows uint64
}

func NewClickHouse(dsn string) (*ClickHouse, error) {
	opts, err := clickhouse.ParseDSN(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse clickhouse dsn: %w", err)
	}
	conn, err := clickhouse.Open(opts)
	if err != nil {
		return nil, err
	}
	return &ClickHouse{conn: conn}, conn.Ping(context.Background())
}

func NewClickHouseConn(conn driver.Conn) *ClickHouse {
	return &ClickHouse{conn: conn}
}

func (c *ClickHouse) Close() error { return c.conn.Close() }

func (c *ClickHouse) RunMigrations(ctx context.Context) error {
	queries := []string{
		`CREATE TABLE IF NOT EXISTS data_input (
			player_id      UInt64,
			game_mode      LowCardinality(String),
			session_points Float64,
			played_at      DateTime
		) ENGINE = ReplacingMergeTree(played_at)
		PARTITION BY toYYYYMM(played_at)
		ORDER BY player_id`,
		`CREATE TABLE IF NOT EXISTS data_output (
			game_mode      LowCardinality(String),
			total_points   Float64,
			avg_points     Float64,
			session_count  UInt64,
			range_key      UInt32,
			calculated_at  DateTime
		) ENGINE = ReplacingMergeTree(calculated_at)
		ORDER BY (range_key, game_mode)`,
	}
	for _, q := range queries {
		if err := c.conn.Exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

type DataInputRow struct {
	PlayerID      uint64
	GameMode      string
	SessionPoints float64
	PlayedAt      time.Time
}

func (c *ClickHouse) InsertDataInput(ctx context.Context, rows []DataInputRow) error {
	batch, err := c.conn.PrepareBatch(ctx, "INSERT INTO data_input (player_id, game_mode, session_points, played_at)")
	if err != nil {
		return err
	}
	for _, r := range rows {
		if err := batch.Append(r.PlayerID, r.GameMode, r.SessionPoints, r.PlayedAt); err != nil {
			return err
		}
	}
	return batch.Send()
}

func (c *ClickHouse) GetDistinctPartitions(ctx context.Context) ([]string, error) {
	rows, err := c.conn.Query(ctx,
		`SELECT DISTINCT toString(toYYYYMM(played_at)) AS ym FROM data_input ORDER BY ym`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var partitions []string
	for rows.Next() {
		var ym string
		if err := rows.Scan(&ym); err != nil {
			return nil, err
		}
		partitions = append(partitions, ym)
	}
	return partitions, rows.Err()
}

func (c *ClickHouse) CalculatePartition(ctx context.Context, rangeKey string, onProgress func(Progress)) (int64, error) {
	progressCtx := clickhouse.Context(ctx, clickhouse.WithProgress(func(p *clickhouse.Progress) {
		if onProgress != nil {
			onProgress(Progress{
				Rows:      p.Rows,
				Bytes:     p.Bytes,
				TotalRows: p.TotalRows,
			})
		}
	}))

	query := fmt.Sprintf(`
		INSERT INTO data_output (game_mode, total_points, avg_points, session_count, range_key, calculated_at)
		SELECT
			game_mode,
			sum(session_points) AS total_points,
			avg(session_points) AS avg_points,
			count()             AS session_count,
			toUInt32(%s)        AS range_key,
			now()               AS calculated_at
		FROM data_input FINAL
		WHERE toString(toYYYYMM(played_at)) = '%s'
		GROUP BY game_mode`, rangeKey, rangeKey)

	if err := c.conn.Exec(progressCtx, query); err != nil {
		return 0, err
	}

	row := c.conn.QueryRow(ctx,
		`SELECT count() FROM data_output WHERE range_key = toUInt32(?)`, rangeKey)
	var count uint64
	if err := row.Scan(&count); err != nil {
		return 0, err
	}
	return int64(count), nil
}

type DataOutputRow struct {
	GameMode     string
	TotalPoints  float64
	AvgPoints    float64
	SessionCount uint64
	RangeKey     uint32
	CalculatedAt time.Time
}

func (c *ClickHouse) GetDataOutput(ctx context.Context) ([]DataOutputRow, error) {
	rows, err := c.conn.Query(ctx,
		`SELECT game_mode, total_points, avg_points, session_count, range_key, calculated_at
		 FROM data_output FINAL ORDER BY range_key, game_mode`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []DataOutputRow
	for rows.Next() {
		var r DataOutputRow
		if err := rows.Scan(&r.GameMode, &r.TotalPoints, &r.AvgPoints, &r.SessionCount, &r.RangeKey, &r.CalculatedAt); err != nil {
			return nil, err
		}
		result = append(result, r)
	}
	return result, rows.Err()
}
