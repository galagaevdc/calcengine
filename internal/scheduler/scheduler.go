package scheduler

import (
	"context"
	"log"
	"sync"
	"time"

	"calcengine/internal/calculator"
	"calcengine/internal/model"
	"calcengine/internal/store"
)

type Scheduler struct {
	mu     sync.Mutex
	timer  *time.Timer
	delay  time.Duration
	engine *calculator.Engine
	mysql  *store.MySQL

	runningJobID string
	ctx          context.Context
}

func New(delay time.Duration, engine *calculator.Engine, mysql *store.MySQL) *Scheduler {
	s := &Scheduler{
		delay:  delay,
		engine: engine,
		mysql:  mysql,
		ctx:    context.Background(),
	}
	engine.SetOnCompleted(s.onJobCompleted)
	return s
}

// Signal notifies the scheduler that data A was updated.
func (s *Scheduler) Signal() {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.runningJobID != "" {
		log.Printf("[scheduler] job running, setting needs_recalculation")
		_ = s.mysql.SetNeedsRecalculation(s.ctx, s.runningJobID, true)
		return
	}

	if s.timer != nil {
		s.timer.Reset(s.delay)
		log.Printf("[scheduler] debounce reset")
	} else {
		log.Printf("[scheduler] debounce started (%s)", s.delay)
		s.timer = time.AfterFunc(s.delay, s.triggerFromPipeline)
	}
}

// TriggerManual starts a calculation immediately (manual trigger).
func (s *Scheduler) TriggerManual(ctx context.Context) (*model.Job, error) {
	job, err := s.mysql.CreateJob(ctx, model.TriggerManual)
	if err != nil {
		return nil, err
	}

	s.mu.Lock()
	s.runningJobID = job.ID
	s.mu.Unlock()

	go func() {
		if err := s.engine.Run(context.Background(), job); err != nil {
			log.Printf("[scheduler] manual job %s error: %v", job.ID, err)
		}
	}()

	return job, nil
}

func (s *Scheduler) triggerFromPipeline() {
	s.mu.Lock()
	s.timer = nil
	s.mu.Unlock()

	ctx := context.Background()
	job, err := s.mysql.CreateJob(ctx, model.TriggerPipeline)
	if err != nil {
		log.Printf("[scheduler] failed to create job: %v", err)
		return
	}

	s.mu.Lock()
	s.runningJobID = job.ID
	s.mu.Unlock()

	log.Printf("[scheduler] starting pipeline job %s", job.ID)
	if err := s.engine.Run(ctx, job); err != nil {
		log.Printf("[scheduler] job %s error: %v", job.ID, err)
	}
}

func (s *Scheduler) onJobCompleted(ctx context.Context, job *model.Job) {
	s.mu.Lock()
	s.runningJobID = ""
	s.mu.Unlock()

	j, err := s.mysql.GetJob(ctx, job.ID)
	if err != nil {
		log.Printf("[scheduler] failed to reload job: %v", err)
		return
	}

	if j.NeedsRecalculation {
		log.Printf("[scheduler] needs_recalculation=true, starting new job")
		_ = s.mysql.SetNeedsRecalculation(ctx, job.ID, false)

		newJob, err := s.mysql.CreateJob(ctx, model.TriggerPipeline)
		if err != nil {
			log.Printf("[scheduler] failed to create follow-up job: %v", err)
			return
		}
		s.mu.Lock()
		s.runningJobID = newJob.ID
		s.mu.Unlock()

		go func() {
			if err := s.engine.Run(context.Background(), newJob); err != nil {
				log.Printf("[scheduler] follow-up job %s error: %v", newJob.ID, err)
			}
		}()
	}
}
