package store

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"

	"calcengine/internal/model"
)

type MySQL struct {
	db *sql.DB
}

func NewMySQL(dsn string) (*MySQL, error) {
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetConnMaxLifetime(time.Minute * 3)
	return &MySQL{db: db}, db.Ping()
}

func (s *MySQL) Close() error { return s.db.Close() }

func (s *MySQL) RunMigrations(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS calc_jobs (
		id                  VARCHAR(36) PRIMARY KEY,
		status              ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
		triggered_by        ENUM('pipeline','manual') NOT NULL,
		needs_recalculation TINYINT(1) NOT NULL DEFAULT 0,
		created_at          DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
		started_at          DATETIME NULL,
		completed_at        DATETIME NULL,
		error_message       TEXT NULL
	)`)
	if err != nil {
		return fmt.Errorf("create calc_jobs: %w", err)
	}
	_, err = s.db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS calc_checkpoints (
		job_id         VARCHAR(36) NOT NULL,
		range_key      VARCHAR(20) NOT NULL,
		status         ENUM('pending','running','completed','failed') NOT NULL DEFAULT 'pending',
		started_at     DATETIME NULL,
		completed_at   DATETIME NULL,
		rows_processed BIGINT NOT NULL DEFAULT 0,
		PRIMARY KEY (job_id, range_key),
		INDEX idx_job_id (job_id)
	)`)
	return err
}

func (s *MySQL) CreateJob(ctx context.Context, src model.TriggerSource) (*model.Job, error) {
	job := &model.Job{
		ID:          uuid.New().String(),
		Status:      model.JobPending,
		TriggeredBy: src,
		CreatedAt:   time.Now(),
	}
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO calc_jobs (id, status, triggered_by, created_at) VALUES (?, ?, ?, ?)`,
		job.ID, job.Status, job.TriggeredBy, job.CreatedAt,
	)
	return job, err
}

func (s *MySQL) UpdateJobStatus(ctx context.Context, id string, status model.JobStatus, errMsg string) error {
	now := time.Now()
	switch status {
	case model.JobRunning:
		_, err := s.db.ExecContext(ctx,
			`UPDATE calc_jobs SET status=?, started_at=? WHERE id=?`, status, now, id)
		return err
	case model.JobCompleted, model.JobFailed:
		_, err := s.db.ExecContext(ctx,
			`UPDATE calc_jobs SET status=?, completed_at=?, error_message=? WHERE id=?`,
			status, now, errMsg, id)
		return err
	default:
		_, err := s.db.ExecContext(ctx, `UPDATE calc_jobs SET status=? WHERE id=?`, status, id)
		return err
	}
}

func (s *MySQL) GetJob(ctx context.Context, id string) (*model.Job, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT id, status, triggered_by, needs_recalculation, created_at, started_at, completed_at, COALESCE(error_message,'')
		 FROM calc_jobs WHERE id=?`, id)
	var j model.Job
	var nr int
	err := row.Scan(&j.ID, &j.Status, &j.TriggeredBy, &nr, &j.CreatedAt, &j.StartedAt, &j.CompletedAt, &j.ErrorMessage)
	if err != nil {
		return nil, err
	}
	j.NeedsRecalculation = nr == 1
	return &j, nil
}

func (s *MySQL) ListJobs(ctx context.Context, limit int) ([]*model.Job, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT id, status, triggered_by, needs_recalculation, created_at, started_at, completed_at, COALESCE(error_message,'')
		 FROM calc_jobs ORDER BY created_at DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var jobs []*model.Job
	for rows.Next() {
		var j model.Job
		var nr int
		if err := rows.Scan(&j.ID, &j.Status, &j.TriggeredBy, &nr, &j.CreatedAt, &j.StartedAt, &j.CompletedAt, &j.ErrorMessage); err != nil {
			return nil, err
		}
		j.NeedsRecalculation = nr == 1
		jobs = append(jobs, &j)
	}
	return jobs, rows.Err()
}

func (s *MySQL) SetNeedsRecalculation(ctx context.Context, jobID string, v bool) error {
	val := 0
	if v {
		val = 1
	}
	_, err := s.db.ExecContext(ctx,
		`UPDATE calc_jobs SET needs_recalculation=? WHERE id=? AND status='running'`, val, jobID)
	return err
}

func (s *MySQL) GetRunningJob(ctx context.Context) (*model.Job, error) {
	row := s.db.QueryRowContext(ctx,
		`SELECT id, status, triggered_by, needs_recalculation, created_at, started_at, completed_at, COALESCE(error_message,'')
		 FROM calc_jobs WHERE status='running' ORDER BY created_at DESC LIMIT 1`)
	var j model.Job
	var nr int
	err := row.Scan(&j.ID, &j.Status, &j.TriggeredBy, &nr, &j.CreatedAt, &j.StartedAt, &j.CompletedAt, &j.ErrorMessage)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	j.NeedsRecalculation = nr == 1
	return &j, nil
}

func (s *MySQL) EnsureCheckpoints(ctx context.Context, jobID string, partitions []string) error {
	for _, p := range partitions {
		_, err := s.db.ExecContext(ctx,
			`INSERT IGNORE INTO calc_checkpoints (job_id, range_key, status) VALUES (?, ?, 'pending')`,
			jobID, p)
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *MySQL) GetPendingCheckpoints(ctx context.Context, jobID string) ([]*model.Checkpoint, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT job_id, range_key, status, started_at, completed_at, rows_processed
		 FROM calc_checkpoints WHERE job_id=? AND status IN ('pending','running','failed')
		 ORDER BY range_key ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanCheckpoints(rows)
}

func (s *MySQL) GetAllCheckpoints(ctx context.Context, jobID string) ([]*model.Checkpoint, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT job_id, range_key, status, started_at, completed_at, rows_processed
		 FROM calc_checkpoints WHERE job_id=? ORDER BY range_key ASC`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanCheckpoints(rows)
}

func scanCheckpoints(rows *sql.Rows) ([]*model.Checkpoint, error) {
	var cps []*model.Checkpoint
	for rows.Next() {
		var cp model.Checkpoint
		if err := rows.Scan(&cp.JobID, &cp.RangeKey, &cp.Status, &cp.StartedAt, &cp.CompletedAt, &cp.RowsProcessed); err != nil {
			return nil, err
		}
		cps = append(cps, &cp)
	}
	return cps, rows.Err()
}

func (s *MySQL) MarkCheckpointRunning(ctx context.Context, jobID, rangeKey string) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx,
		`UPDATE calc_checkpoints SET status='running', started_at=? WHERE job_id=? AND range_key=?`,
		now, jobID, rangeKey)
	return err
}

func (s *MySQL) UpdateCheckpointProgress(ctx context.Context, jobID, rangeKey string, rows int64) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE calc_checkpoints SET rows_processed=? WHERE job_id=? AND range_key=?`,
		rows, jobID, rangeKey)
	return err
}

func (s *MySQL) MarkCheckpointCompleted(ctx context.Context, jobID, rangeKey string, rows int64) error {
	now := time.Now()
	_, err := s.db.ExecContext(ctx,
		`UPDATE calc_checkpoints SET status='completed', completed_at=?, rows_processed=? WHERE job_id=? AND range_key=?`,
		now, rows, jobID, rangeKey)
	return err
}

func (s *MySQL) MarkCheckpointFailed(ctx context.Context, jobID, rangeKey string, calcErr error) error {
	_, err := s.db.ExecContext(ctx,
		`UPDATE calc_checkpoints SET status='failed' WHERE job_id=? AND range_key=?`,
		jobID, rangeKey)
	return err
}
