package tests

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcclickhouse "github.com/testcontainers/testcontainers-go/modules/clickhouse"
	tcmysql "github.com/testcontainers/testcontainers-go/modules/mysql"

	"calcengine/internal/api"
	"calcengine/internal/calculator"
	"calcengine/internal/model"
	"calcengine/internal/scheduler"
	"calcengine/internal/store"
)

// TestCalcEngine is a single end-to-end scenario that demonstrates all system features:
//  1. Debounce: rapid signals → only 1 job triggered
//  2. Checkpoint resume: simulated crash mid-job → engine skips completed partitions on retry
//  3. Manual trigger via HTTP API
//  4. needs_recalculation: signal while job is running → second job auto-starts after first
//  5. Progress tracking: rows_processed saved per partition
//  6. Full pipeline: data_input → calculate → verify data_output
func TestCalcEngine(t *testing.T) {
	ctx := context.Background()

	// ── Setup containers ──────────────────────────────────────────────────────

	t.Log("==> Starting ClickHouse and MySQL containers")

	const chPassword = "clickhouse"
	chContainer, err := tcclickhouse.Run(ctx, "clickhouse/clickhouse-server:24.3",
		tcclickhouse.WithDatabase("default"),
		tcclickhouse.WithUsername("default"),
		tcclickhouse.WithPassword(chPassword),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = chContainer.Terminate(ctx) })

	chHost, err := chContainer.Host(ctx)
	require.NoError(t, err)
	chPort, err := chContainer.MappedPort(ctx, "9000")
	require.NoError(t, err)

	chConn, err := clickhouse.Open(&clickhouse.Options{
		Addr: []string{fmt.Sprintf("%s:%s", chHost, chPort.Port())},
		Auth: clickhouse.Auth{Database: "default", Username: "default", Password: chPassword},
	})
	require.NoError(t, err)
	chStore := store.NewClickHouseConn(chConn)
	require.NoError(t, chStore.RunMigrations(ctx))

	mysqlContainer, err := tcmysql.Run(ctx, "mysql:8.0",
		tcmysql.WithDatabase("calcengine"),
		tcmysql.WithUsername("root"),
		tcmysql.WithPassword("root"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = mysqlContainer.Terminate(ctx) })

	mysqlDSN, err := mysqlContainer.ConnectionString(ctx, "parseTime=true")
	require.NoError(t, err)
	mysqlStore, err := store.NewMySQL(mysqlDSN)
	require.NoError(t, err)
	require.NoError(t, mysqlStore.RunMigrations(ctx))

	t.Log("==> Containers ready")

	// ── Seed data_input (3 months, 30 rows each) ──────────────────────────────

	t.Log("==> Seeding data_input: 3 months × 30 player sessions")
	// game modes represent different play contexts in a multiplayer game
	gameModes := []string{"battle_royale", "ranked", "co_op", "story_mode", "pvp"}
	var inputRows []store.DataInputRow
	for m := 0; m < 3; m++ {
		month := time.Date(2024, time.Month(m+1), 1, 0, 0, 0, 0, time.UTC)
		for i := 0; i < 30; i++ {
			inputRows = append(inputRows, store.DataInputRow{
				PlayerID:      uint64(m*30 + i + 1),
				GameMode:      gameModes[i%len(gameModes)],
				SessionPoints: 100 + rand.Float64()*4900, // 100–5000 points per session
				PlayedAt:      month.Add(time.Duration(i) * time.Hour),
			})
		}
	}
	require.NoError(t, chStore.InsertDataInput(ctx, inputRows))

	// ── Step 1: Debounce — 10 rapid signals → exactly 1 job ──────────────────

	t.Log("==> Step 1: Debounce — sending 10 rapid signals, expecting 1 job")

	engine1 := calculator.NewEngine(mysqlStore, chStore)
	sched1 := scheduler.New(300*time.Millisecond, engine1, mysqlStore)

	for i := 0; i < 10; i++ {
		sched1.Signal()
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(2 * time.Second) // wait for debounce + calculation

	jobs, err := mysqlStore.ListJobs(ctx, 20)
	require.NoError(t, err)
	require.Len(t, jobs, 1, "debounce: expected exactly 1 job for 10 rapid signals")
	assert.Equal(t, model.JobCompleted, jobs[0].Status)
	assert.Equal(t, model.TriggerPipeline, jobs[0].TriggeredBy)
	t.Logf("    job %s: status=%s triggered_by=%s", jobs[0].ID, jobs[0].Status, jobs[0].TriggeredBy)

	// ── Step 2: Checkpoint resume ─────────────────────────────────────────────

	t.Log("==> Step 2: Checkpoint resume — simulating crash after 1st partition")

	partitions, err := chStore.GetDistinctPartitions(ctx)
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(partitions), 2)

	crashedJob, err := mysqlStore.CreateJob(ctx, model.TriggerManual)
	require.NoError(t, err)
	require.NoError(t, mysqlStore.EnsureCheckpoints(ctx, crashedJob.ID, partitions))
	// mark first partition done (simulates completed work before crash)
	require.NoError(t, mysqlStore.MarkCheckpointRunning(ctx, crashedJob.ID, partitions[0]))
	require.NoError(t, mysqlStore.MarkCheckpointCompleted(ctx, crashedJob.ID, partitions[0], 7))
	require.NoError(t, mysqlStore.UpdateJobStatus(ctx, crashedJob.ID, model.JobRunning, ""))

	t.Logf("    crashed job %s: partition[0]=%s marked completed with rows=7", crashedJob.ID, partitions[0])

	// resume from the same job — engine skips partition[0]
	engine2 := calculator.NewEngine(mysqlStore, chStore)
	require.NoError(t, engine2.Run(ctx, crashedJob))

	checkpoints, err := mysqlStore.GetAllCheckpoints(ctx, crashedJob.ID)
	require.NoError(t, err)
	for _, cp := range checkpoints {
		assert.Equal(t, model.CpCompleted, cp.Status, "all partitions should be completed after resume")
	}
	// first partition was not re-run: its rows_processed should still be 7
	assert.Equal(t, int64(7), checkpoints[0].RowsProcessed,
		"partition[0] was already done: should not be reprocessed")
	t.Logf("    resume verified: partition[0] rows_processed=%d (unchanged), remaining partitions completed",
		checkpoints[0].RowsProcessed)

	// ── Step 3: Manual trigger via HTTP ───────────────────────────────────────

	t.Log("==> Step 3: Manual trigger via POST /api/trigger")

	engine3 := calculator.NewEngine(mysqlStore, chStore)
	sched3 := scheduler.New(30*time.Second, engine3, mysqlStore)
	handler := api.NewHandler(sched3, mysqlStore)

	req := httptest.NewRequest(http.MethodPost, "/api/trigger", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Equal(t, http.StatusAccepted, rec.Code)

	var manualJob *model.Job
	require.Eventually(t, func() bool {
		jobs, _ := mysqlStore.ListJobs(ctx, 20)
		for _, j := range jobs {
			if j.TriggeredBy == model.TriggerManual && j.ID != crashedJob.ID {
				if j.Status == model.JobCompleted || j.Status == model.JobFailed {
					manualJob = j
					return true
				}
			}
		}
		return false
	}, 30*time.Second, 200*time.Millisecond, "manual job should complete")

	require.NotNil(t, manualJob)
	assert.Equal(t, model.JobCompleted, manualJob.Status)
	t.Logf("    manual job %s: status=%s", manualJob.ID, manualJob.Status)

	// ── Step 4: needs_recalculation ───────────────────────────────────────────

	t.Log("==> Step 4: needs_recalculation — signal while job runs → 2nd job auto-starts")

	engine4 := calculator.NewEngine(mysqlStore, chStore)
	sched4 := scheduler.New(100*time.Millisecond, engine4, mysqlStore)

	beforeCount, err := mysqlStore.ListJobs(ctx, 100)
	require.NoError(t, err)
	startCount := len(beforeCount)

	sched4.Signal()
	time.Sleep(150 * time.Millisecond) // let first job start
	sched4.Signal()                     // signal while first job may be running → needs_recalculation

	require.Eventually(t, func() bool {
		jobs, _ := mysqlStore.ListJobs(ctx, 100)
		completed := 0
		for _, j := range jobs[startCount:] {
			if j.Status == model.JobCompleted {
				completed++
			}
		}
		return completed >= 2
	}, 60*time.Second, 300*time.Millisecond, "expected at least 2 completed jobs from scheduler")

	afterJobs, err := mysqlStore.ListJobs(ctx, 100)
	require.NoError(t, err)
	newJobs := afterJobs[startCount:]
	t.Logf("    new jobs created: %d", len(newJobs))
	for _, j := range newJobs {
		t.Logf("      job %s: status=%s triggered_by=%s", j.ID, j.Status, j.TriggeredBy)
	}

	// ── Step 5: Progress tracking ─────────────────────────────────────────────

	t.Log("==> Step 5: Progress tracking — verify rows_processed saved per partition")

	for _, cp := range checkpoints {
		if cp.RangeKey != partitions[0] { // skip the simulated one
			assert.Greater(t, cp.RowsProcessed, int64(0),
				"partition %s: rows_processed should be tracked", cp.RangeKey)
			t.Logf("    partition %s: rows_processed=%d", cp.RangeKey, cp.RowsProcessed)
		}
	}

	// ── Step 6: Full pipeline — verify data_output ────────────────────────────

	t.Log("==> Step 6: Verify data_output contents")

	dataOutput, err := chStore.GetDataOutput(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, dataOutput, "data_output should have rows")

	t.Logf("    data_output rows: %d", len(dataOutput))
	for _, r := range dataOutput {
		assert.NotEmpty(t, r.GameMode)
		assert.Greater(t, r.SessionCount, uint64(0))
		assert.Greater(t, r.TotalPoints, float64(0))
		t.Logf("      game_mode=%-13s range_key=%d sessions=%d total_pts=%.0f avg_pts=%.0f",
			r.GameMode, r.RangeKey, r.SessionCount, r.TotalPoints, r.AvgPoints)
	}

	t.Log("==> All steps passed")
}
