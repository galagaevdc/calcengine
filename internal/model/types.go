package model

import "time"

type JobStatus string
type CheckpointStatus string
type TriggerSource string

const (
	JobPending   JobStatus = "pending"
	JobRunning   JobStatus = "running"
	JobCompleted JobStatus = "completed"
	JobFailed    JobStatus = "failed"

	CpPending   CheckpointStatus = "pending"
	CpRunning   CheckpointStatus = "running"
	CpCompleted CheckpointStatus = "completed"
	CpFailed    CheckpointStatus = "failed"

	TriggerPipeline TriggerSource = "pipeline"
	TriggerManual   TriggerSource = "manual"
)

type Job struct {
	ID                 string
	Status             JobStatus
	TriggeredBy        TriggerSource
	NeedsRecalculation bool
	CreatedAt          time.Time
	StartedAt          *time.Time
	CompletedAt        *time.Time
	ErrorMessage       string
}

type Checkpoint struct {
	JobID         string
	RangeKey      string
	Status        CheckpointStatus
	StartedAt     *time.Time
	CompletedAt   *time.Time
	RowsProcessed int64
}
