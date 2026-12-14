package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
	"github.com/riverqueue/river/rivermigrate"
)

const workers = 2

type BenchArgs struct {
	Key string `json:"key"`
	T   int64  `json:"t"`
}

func (BenchArgs) Kind() string { return "bench" }

type record struct {
	mu        sync.Mutex
	latencies []int64
	received  atomic.Int64
	expected  int64
	done      chan struct{}
}

func (r *record) handled(sent int64) {
	r.mu.Lock()
	r.latencies = append(r.latencies, max(time.Now().UnixMicro()-sent, 0))
	r.mu.Unlock()
	if r.received.Add(1) == r.expected {
		close(r.done)
	}
}

type benchWorker struct {
	river.WorkerDefaults[BenchArgs]
	record *record
}

func (w *benchWorker) Work(ctx context.Context, job *river.Job[BenchArgs]) error {
	w.record.handled(job.Args.T)
	return nil
}

type load struct {
	name      string
	producers int
	each      int
	pause     time.Duration
}

type outcome struct{ rate, p50, p99, commits, wal, fsyncs float64 }

func connect(ctx context.Context, url string) *pgxpool.Pool {
	config, err := pgxpool.ParseConfig(url)
	if err != nil {
		log.Fatal(err)
	}
	config.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		log.Fatal(err)
	}
	return pool
}

func stats(ctx context.Context, pool *pgxpool.Pool) [3]int64 {
	var s [3]int64
	err := pool.QueryRow(ctx, `SELECT
		(SELECT xact_commit FROM pg_stat_database WHERE datname = current_database()),
		(SELECT wal_bytes::bigint FROM pg_stat_wal),
		(SELECT sum(fsyncs)::bigint FROM pg_stat_io WHERE object = 'wal')`).Scan(&s[0], &s[1], &s[2])
	if err != nil {
		log.Fatal(err)
	}
	return s
}

func percentile(sorted []int64, p float64) float64 {
	i := int(float64(len(sorted)-1)*p + 0.5)
	return float64(sorted[i]) / 1000
}

func run(ctx context.Context, server string, round int, l load, maxWorkers int) outcome {
	admin, err := pgx.Connect(ctx, server+"/postgres")
	if err != nil {
		log.Fatal(err)
	}
	name := fmt.Sprintf("river_%s_%d_%d", l.name, maxWorkers, round)
	if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
		log.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		log.Fatal(err)
	}
	admin.Close(ctx)
	url := server + "/" + name

	setup := connect(ctx, url)
	migrator, err := rivermigrate.New(riverpgxv5.New(setup), nil)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := migrator.Migrate(ctx, rivermigrate.DirectionUp, nil); err != nil {
		log.Fatal(err)
	}
	if _, err := setup.Exec(ctx, "CREATE TABLE wallet (id text PRIMARY KEY, balance bigint NOT NULL)"); err != nil {
		log.Fatal(err)
	}

	expected := int64(l.producers * l.each)
	rec := &record{expected: expected, done: make(chan struct{}), latencies: make([]int64, 0, expected)}
	before := stats(ctx, setup)

	var clients []*river.Client[pgx.Tx]
	var pools []*pgxpool.Pool
	for range workers {
		pool := connect(ctx, url)
		pools = append(pools, pool)
		ws := river.NewWorkers()
		river.AddWorker(ws, &benchWorker{record: rec})
		client, err := river.NewClient(riverpgxv5.New(pool), &river.Config{
			Queues:  map[string]river.QueueConfig{river.QueueDefault: {MaxWorkers: maxWorkers}},
			Workers: ws,
			Logger:  nil,
		})
		if err != nil {
			log.Fatal(err)
		}
		if err := client.Start(ctx); err != nil {
			log.Fatal(err)
		}
		clients = append(clients, client)
	}

	started := time.Now()
	var wg sync.WaitGroup
	for p := range l.producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			pool := connect(ctx, url)
			defer pool.Close()
			inserter, err := river.NewClient(riverpgxv5.New(pool), &river.Config{})
			if err != nil {
				log.Fatal(err)
			}
			for n := range l.each {
				key := "k" + strconv.Itoa(p) + "-" + strconv.Itoa(n)
				tx, err := pool.Begin(ctx)
				if err != nil {
					log.Fatal(err)
				}
				if _, err := tx.Exec(ctx, "INSERT INTO wallet (id, balance) VALUES ($1, 1) ON CONFLICT (id) DO UPDATE SET balance = wallet.balance + 1", key); err != nil {
					log.Fatal(err)
				}
				if _, err := inserter.InsertTx(ctx, tx, BenchArgs{Key: key, T: time.Now().UnixMicro()}, nil); err != nil {
					log.Fatal(err)
				}
				if err := tx.Commit(ctx); err != nil {
					log.Fatal(err)
				}
				if l.pause > 0 {
					time.Sleep(l.pause)
				}
			}
		}()
	}
	wg.Wait()
	published := time.Since(started)

	select {
	case <-rec.done:
	case <-time.After(300 * time.Second):
		log.Fatal("not every job was worked")
	}
	for _, client := range clients {
		stopCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		if err := client.Stop(stopCtx); err != nil {
			log.Fatal(err)
		}
		cancel()
	}
	for _, pool := range pools {
		pool.Close()
	}
	time.Sleep(1500 * time.Millisecond)
	after := stats(ctx, setup)
	setup.Close()
	admin, err = pgx.Connect(ctx, server+"/postgres")
	if err != nil {
		log.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)"); err != nil {
		log.Fatal(err)
	}
	admin.Close(ctx)

	sorted := append([]int64(nil), rec.latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	o := outcome{
		rate:    float64(expected) / published.Seconds(),
		p50:     percentile(sorted, 0.50),
		p99:     percentile(sorted, 0.99),
		commits: float64(after[0]-before[0]) / float64(expected),
		wal:     float64(after[1]-before[1]) / float64(expected),
		fsyncs:  float64(after[2]-before[2]) / float64(expected),
	}
	fmt.Printf("%-8s %-15s msgs=%-6d publish=%7.0f/s  latency ms p50=%7.1f p99=%7.1f  commits/msg=%5.2f wal B/msg=%6.0f fsyncs/msg=%5.2f\n",
		l.name, system(maxWorkers), expected, o.rate, o.p50, o.p99, o.commits, o.wal, o.fsyncs)
	return o
}

func system(maxWorkers int) string { return "river-" + strconv.Itoa(maxWorkers) }

func median(values []float64) (float64, float64, float64) {
	sort.Float64s(values)
	return values[len(values)/2], values[0], values[len(values)-1]
}

func main() {
	ctx := context.Background()
	server := os.Getenv("DATABASE_SERVER")
	if server == "" {
		log.Fatal("DATABASE_SERVER is a URL without a database, such as postgres://postgres@localhost:5432")
	}
	rounds := 1
	if v, err := strconv.Atoi(os.Getenv("ROUNDS")); err == nil {
		rounds = v
	}
	only := os.Getenv("LOAD")
	loads := []load{
		{"trickle", 1, 300, 20 * time.Millisecond},
		{"burst", 8, 1500, 0},
	}
	for _, l := range loads {
		if only != "" && only != l.name {
			continue
		}
		sizes := []int{16, 100}
		results := make([][]outcome, len(sizes))
		for round := range rounds {
			for k := range sizes {
				i := (k + round) % len(sizes)
				results[i] = append(results[i], run(ctx, server, round, l, sizes[i]))
			}
		}
		fmt.Printf("== %s median of %d [min..max]\n", l.name, rounds)
		for i, size := range sizes {
			pick := func(f func(outcome) float64) []float64 {
				var v []float64
				for _, o := range results[i] {
					v = append(v, f(o))
				}
				return v
			}
			rate, rateMin, rateMax := median(pick(func(o outcome) float64 { return o.rate }))
			p50, _, _ := median(pick(func(o outcome) float64 { return o.p50 }))
			p99, p99Min, p99Max := median(pick(func(o outcome) float64 { return o.p99 }))
			c, _, _ := median(pick(func(o outcome) float64 { return o.commits }))
			w, _, _ := median(pick(func(o outcome) float64 { return o.wal }))
			f, _, _ := median(pick(func(o outcome) float64 { return o.fsyncs }))
			fmt.Printf("%-15s publish/s=%6.0f [%5.0f..%5.0f]  p50 ms=%6.1f  p99 ms=%6.1f [%5.1f..%5.1f]  commits/msg=%5.2f wal B/msg=%6.0f fsyncs/msg=%5.2f\n",
				system(size), rate, rateMin, rateMax, p50, p99, p99Min, p99Max, c, w, f)
		}
	}
}
