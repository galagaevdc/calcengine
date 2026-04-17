package calculator

import (
	"context"
	"fmt"
	"log"

	"calcengine/internal/model"
	"calcengine/internal/store"
)

type Engine struct {
	mysql *store.MySQL
	ch    *store.ClickHouse

	onCompleted func(ctx context.Context, job *model.Job)
}

func NewEngine(mysql *store.MySQL, ch *store.ClickHouse) *Engine {
	return &Engine{mysql: mysql, ch: ch}
}

func (e *Engine) SetOnCompleted(fn func(ctx context.Context, job *model.Job)) {
	e.onCompleted = fn
}

func (e *Engine) Run(ctx context.Context, job *model.Job) error {
	if err := e.mysql.UpdateJobStatus(ctx, job.ID, model.JobRunning, ""); err != nil {
		return fmt.Errorf("mark job running: %w", err)
	}

	partitions, err := e.ch.GetDistinctPartitions(ctx)
	if err != nil {
		_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobFailed, err.Error())
		return fmt.Errorf("get partitions: %w", err)
	}

	if len(partitions) == 0 {
		log.Printf("[job %s] no partitions found, completing immediately", job.ID)
		_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobCompleted, "")
		e.callOnCompleted(ctx, job)
		return nil
	}

	if err := e.mysql.EnsureCheckpoints(ctx, job.ID, partitions); err != nil {
		_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobFailed, err.Error())
		return fmt.Errorf("ensure checkpoints: %w", err)
	}

	pending, err := e.mysql.GetPendingCheckpoints(ctx, job.ID)
	if err != nil {
		_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobFailed, err.Error())
		return fmt.Errorf("get pending checkpoints: %w", err)
	}

	log.Printf("[job %s] processing %d/%d partitions", job.ID, len(pending), len(partitions))

	for _, cp := range pending {
		select {
		case <-ctx.Done():
			_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobFailed, "context cancelled")
			return ctx.Err()
		default:
		}

		log.Printf("[job %s] partition %s: starting", job.ID, cp.RangeKey)
		if err := e.mysql.MarkCheckpointRunning(ctx, job.ID, cp.RangeKey); err != nil {
			return err
		}

		rows, err := e.ch.CalculatePartition(ctx, cp.RangeKey, func(p store.Progress) {
			log.Printf("[job %s] partition %s: progress rows=%d total=%d",
				job.ID, cp.RangeKey, p.Rows, p.TotalRows)
			_ = e.mysql.UpdateCheckpointProgress(ctx, job.ID, cp.RangeKey, int64(p.Rows))
		})
		if err != nil {
			_ = e.mysql.MarkCheckpointFailed(ctx, job.ID, cp.RangeKey, err)
			_ = e.mysql.UpdateJobStatus(ctx, job.ID, model.JobFailed, err.Error())
			return fmt.Errorf("partition %s failed: %w", cp.RangeKey, err)
		}

		log.Printf("[job %s] partition %s: completed, rows=%d", job.ID, cp.RangeKey, rows)
		if err := e.mysql.MarkCheckpointCompleted(ctx, job.ID, cp.RangeKey, rows); err != nil {
			return err
		}
	}

	if err := e.mysql.UpdateJobStatus(ctx, job.ID, model.JobCompleted, ""); err != nil {
		return err
	}

	log.Printf("[job %s] completed", job.ID)
	e.callOnCompleted(ctx, job)
	return nil
}

func (e *Engine) callOnCompleted(ctx context.Context, job *model.Job) {
	if e.onCompleted != nil {
		e.onCompleted(ctx, job)
	}
}
