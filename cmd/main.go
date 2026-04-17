package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"time"

	"calcengine/internal/api"
	"calcengine/internal/calculator"
	"calcengine/internal/pipeline"
	"calcengine/internal/scheduler"
	"calcengine/internal/store"
)

func main() {
	mysqlDSN := getenv("MYSQL_DSN", "root:root@tcp(localhost:3306)/calcengine?parseTime=true")
	chDSN := getenv("CLICKHOUSE_DSN", "clickhouse://default:clickhouse@localhost:9000/default")
	httpPort := getenv("HTTP_PORT", "8080")

	debounce, err := time.ParseDuration(getenv("DEBOUNCE_DELAY", "5s"))
	if err != nil {
		log.Fatalf("invalid DEBOUNCE_DELAY: %v", err)
	}

	ctx := context.Background()

	mysql, err := store.NewMySQL(mysqlDSN)
	if err != nil {
		log.Fatalf("mysql: %v", err)
	}
	defer mysql.Close()

	if err := mysql.RunMigrations(ctx); err != nil {
		log.Fatalf("mysql migrations: %v", err)
	}

	ch, err := store.NewClickHouse(chDSN)
	if err != nil {
		log.Fatalf("clickhouse: %v", err)
	}
	defer ch.Close()

	if err := ch.RunMigrations(ctx); err != nil {
		log.Fatalf("clickhouse migrations: %v", err)
	}

	engine := calculator.NewEngine(mysql, ch)
	sched := scheduler.New(debounce, engine, mysql)
	ingester := pipeline.NewIngester(ch, sched)
	handler := api.NewHandler(sched, mysql)

	go ingester.SimulateFrequentUpdates(ctx, 30, 200*time.Millisecond)

	addr := ":" + httpPort
	log.Printf("HTTP server on %s (debounce=%s)", addr, debounce)
	if err := http.ListenAndServe(addr, handler); err != nil {
		log.Fatal(err)
	}
}

func getenv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
