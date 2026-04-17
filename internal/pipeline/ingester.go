package pipeline

import (
	"context"
	"log"
	"math/rand"
	"time"

	"calcengine/internal/scheduler"
	"calcengine/internal/store"
)

type Ingester struct {
	ch        *store.ClickHouse
	scheduler *scheduler.Scheduler
}

func NewIngester(ch *store.ClickHouse, sched *scheduler.Scheduler) *Ingester {
	return &Ingester{ch: ch, scheduler: sched}
}

// IngestBatch inserts player session rows into data_input and signals the scheduler.
func (p *Ingester) IngestBatch(ctx context.Context, rows []store.DataInputRow) error {
	if err := p.ch.InsertDataInput(ctx, rows); err != nil {
		return err
	}
	log.Printf("[pipeline] ingested %d player sessions", len(rows))
	p.scheduler.Signal()
	return nil
}

// SimulateFrequentUpdates simulates a high-frequency session event stream.
func (p *Ingester) SimulateFrequentUpdates(ctx context.Context, count int, interval time.Duration) {
	gameModes := []string{"battle_royale", "ranked", "co_op", "story_mode", "pvp"}
	months := []time.Time{
		time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 2, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC),
	}

	for i := 0; i < count; i++ {
		select {
		case <-ctx.Done():
			return
		default:
		}

		month := months[i%len(months)]
		rows := make([]store.DataInputRow, 5)
		for j := range rows {
			rows[j] = store.DataInputRow{
				PlayerID:      uint64(i*10 + j + 1),
				GameMode:      gameModes[rand.Intn(len(gameModes))],
				SessionPoints: 100 + rand.Float64()*4900, // 100–5000 points per session
				PlayedAt:      month.Add(time.Duration(i) * time.Hour),
			}
		}

		if err := p.IngestBatch(ctx, rows); err != nil {
			log.Printf("[pipeline] ingest error: %v", err)
		}

		time.Sleep(interval)
	}
}
