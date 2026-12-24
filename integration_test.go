//go:build integration

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func check(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func fixture(t testing.TB) worker {
	t.Helper()
	ctx := t.Context()
	dsn := os.Getenv("RUNNER_FIXTURE")
	if dsn == "" {
		t.Fatal("use make e2e or make bench")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	check(t, err)
	schema := "test_" + strings.ToLower(rand.Text())
	admin, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	check(t, err)
	defer admin.Close()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	check(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	check(t, err)
	t.Cleanup(db.Close)
	s := Store{db, newMetrics()}
	check(t, s.migrate(ctx))
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	return worker{s, registry{"test": func(context.Context, Job) error { return nil }}, schema, 30 * time.Second, 60 * time.Second, time.Second, 100 * time.Millisecond, time.Second}
}

func input() Submission { return Submission{Kind: "test", Payload: json.RawMessage("{}")} }
func submit(t testing.TB, w worker) Job {
	j, err := w.enqueue(t.Context(), input(), "")
	check(t, err)
	return j
}
func start(t testing.TB, w worker, n int) func() {
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	for i := range n {
		slot := w
		slot.owner += strconv.Itoa(i)
		wg.Go(func() { slot.run(ctx) })
	}
	end := func() { stop(); wg.Wait() }
	t.Cleanup(end)
	return end
}

func until(t testing.TB, condition func() bool) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	timeout := time.After(240 * time.Second)
	for !condition() {
		select {
		case <-tick.C:
		case <-timeout:
			t.Fatal("condition timed out")
		}
	}
}
func await(t testing.TB, w worker, j Job, status string) Job {
	t.Helper()
	var got Job
	until(t, func() bool {
		var err error
		got, err = w.get(t.Context(), j.ID)
		return err == nil && got.Status == status
	})
	return got
}
func seed(t testing.TB, w worker, n int) {
	_, err := w.db.Exec(t.Context(), "INSERT INTO jobs(kind,payload) SELECT 'test','{}' FROM generate_series(1,$1::int)", n)
	check(t, err)
}
func completed(t testing.TB, w worker, n int) {
	until(t, func() bool {
		counts, _, err := w.snapshot(t.Context())
		return err == nil && counts["succeeded"] == float64(n)
	})
}

func TestConcurrent(t *testing.T) {
	w := fixture(t)
	var mu sync.Mutex
	active := map[int64]bool{}
	calls, peak := 0, 0
	gate := make(chan struct{})
	w.Register("test", func(ctx context.Context, j Job) error {
		mu.Lock()
		if active[j.ID] {
			t.Error("concurrent duplicate", j.ID)
		}
		active[j.ID] = true
		calls++
		peak = max(peak, len(active))
		if calls == 5 {
			close(gate)
		}
		mu.Unlock()
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
		mu.Lock()
		delete(active, j.ID)
		mu.Unlock()
		return nil
	})
	seed(t, w, 1000)
	begin := time.Now()
	end := start(t, w, 5)
	until(t, func() bool {
		counts, lag, err := w.snapshot(t.Context())
		check(t, err)
		if counts["succeeded"] >= 500 {
			t.Logf("succeeded=%.0f queue_lag_seconds=%.6f", counts["succeeded"], lag)
			return true
		}
		return false
	})
	completed(t, w, 1000)
	end()
	mu.Lock()
	defer mu.Unlock()
	t.Logf("workers=5 successes=1000 calls=%d peak=%d elapsed=%v", calls, peak, time.Since(begin))
	if peak != 5 || calls != 1000 {
		t.Fail()
	}
}

func TestKill(t *testing.T) {
	if schema := os.Getenv("KILL_CHILD_SCHEMA"); schema != "" {
		cfg, err := pgxpool.ParseConfig(os.Getenv("RUNNER_FIXTURE"))
		check(t, err)
		cfg.ConnConfig.RuntimeParams["search_path"] = schema
		db, err := pgxpool.NewWithConfig(t.Context(), cfg)
		check(t, err)
		defer db.Close()
		w := worker{Store: Store{db, newMetrics()}, owner: "child", lease: time.Second, timeout: time.Minute, registry: registry{}}
		w.Register("test", func(ctx context.Context, _ Job) error {
			fmt.Println("entered")
			<-ctx.Done()
			return ctx.Err()
		})
		w.run(t.Context())
		return
	}
	w := fixture(t)
	j := submit(t, w)
	cmd := exec.CommandContext(t.Context(), "/proc/self/exe", "-test.run=^TestKill$")
	cmd.Env = append(os.Environ(), "KILL_CHILD_SCHEMA="+w.owner)
	pipe, err := cmd.StdoutPipe()
	check(t, err)
	check(t, cmd.Start())
	defer func() { _ = cmd.Process.Kill() }()
	marker := make([]byte, len("entered"))
	_, err = io.ReadFull(pipe, marker)
	check(t, err)
	if string(marker) != "entered" {
		t.Fatal("child did not enter handler")
	}
	check(t, cmd.Process.Kill())
	var exit *exec.ExitError
	if !errors.As(cmd.Wait(), &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
		t.Fatal("expected SIGKILL")
	}
	start(t, w, 1)
	got := await(t, w, j, "succeeded")
	t.Logf("child SIGKILL, replacement succeeded generation=%d attempts=%d", got.Generation, got.Attempts)
	if got.Generation != 2 || got.Attempts != 1 {
		t.Fail()
	}
}

func TestTicks(t *testing.T) {
	w := fixture(t)
	ctx := t.Context()
	now := time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC)
	a, err := w.schedule(ctx, Schedule{Kind: "test", Payload: input().Payload, Expr: "* * * * *", Next: now}, "k")
	check(t, err)
	for range 10 {
		var wg sync.WaitGroup
		for range 3 {
			wg.Go(func() {
				if _, err := w.tick(ctx, now); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		now = now.Add(time.Minute)
	}
	_, err = w.db.Exec(ctx, "UPDATE schedules SET next_run_at=$1 WHERE id=$2", now.Add(-time.Minute), a.ID)
	check(t, err)
	_, err = w.tick(ctx, now)
	check(t, err)
	var jobs, ticks int
	check(t, w.db.QueryRow(ctx, "SELECT (SELECT count(*) FROM jobs),count(*) FROM schedule_ticks").Scan(&jobs, &ticks))
	t.Logf("3 schedulers, 10 minutes plus duplicate tick, ticks=%d jobs=%d", ticks, jobs)
	if jobs != 10 || ticks != 10 {
		t.Fail()
	}
}

func TestRetries(t *testing.T) {
	w := fixture(t)
	w.Register("test", func(context.Context, Job) error { return errors.New("fixture failure") })
	ctx := t.Context()
	in := input()
	in.MaxAttempts = 3
	j, err := w.enqueue(ctx, in, "")
	check(t, err)
	for i, upper := range []time.Duration{100 * time.Millisecond, 200 * time.Millisecond, 400 * time.Millisecond} {
		until(t, func() bool {
			got, err := w.claim(ctx, "test", w.lease)
			if errors.Is(err, pgx.ErrNoRows) {
				return false
			}
			check(t, err)
			check(t, w.execute(ctx, got))
			return true
		})
		got, err := w.get(ctx, j.ID)
		check(t, err)
		if got.Attempts != int32(i+1) {
			t.Fatal("attempts")
		}
		if i < 2 {
			delay := got.RunAt.Sub(got.UpdatedAt)
			t.Log(i+1, delay)
			if got.Status != "failed" || delay < upper/2 || delay > upper {
				t.Fatal(got)
			}
		} else if got.Status != "dead" {
			t.Fatal(got)
		}
	}
	h := w.routes(w.registry, true)
	for _, path := range []string{"/dead", "/jobs/1", "/jobs/1/retry"} {
		method := "GET"
		want := "dead"
		if strings.HasSuffix(path, "retry") {
			method = "POST"
			want = "queued"
		}
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, httptest.NewRequest(method, path, nil))
		if rr.Code != 200 || !strings.Contains(rr.Body.String(), want) {
			t.Fatal(path, rr.Code)
		}
	}
}

func TestIdempotency(t *testing.T) {
	w := fixture(t)
	h := w.routes(w.registry, true)
	var wg sync.WaitGroup
	ids := make(chan int64, 50)
	for range 50 {
		wg.Go(func() {
			req := httptest.NewRequest("POST", "/jobs", bytes.NewBufferString(`{"kind":"test","payload":{}}`))
			req.Header.Set("Idempotency-Key", "same")
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			var j Job
			if rr.Code != 200 || json.Unmarshal(rr.Body.Bytes(), &j) != nil || j.ID <= 0 {
				t.Error(rr.Code, j.ID)
			}
			ids <- j.ID
		})
	}
	wg.Wait()
	close(ids)
	first := <-ids
	for id := range ids {
		if id != first {
			t.Fatal("different ids")
		}
	}
	counts, _, err := w.snapshot(t.Context())
	check(t, err)
	if counts["queued"] != 1 {
		t.Fatal(counts)
	}
}

func TestRestart(t *testing.T) {
	w := fixture(t)
	seed(t, w, 250)
	gate := make(chan struct{})
	entered := make(chan struct{}, 1)
	w.Register("test", func(ctx context.Context, _ Job) error {
		select {
		case entered <- struct{}{}:
		default:
		}
		select {
		case <-gate:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	start(t, w, 5)
	<-entered
	id := os.Getenv("FIXTURE_ID")
	if _, err := hex.DecodeString(id); err != nil || len(id) != 64 {
		t.Fatal("missing disposable container")
	}
	docker := func(action string) {
		if action != "start" && action != "stop" {
			t.Fatal("unexpected fixture operation")
		}
		cmd := exec.CommandContext(t.Context(), "docker")
		args := []string{action, id}
		if os.Getenv("FIXTURE_TMPFS") == "1" {
			args = []string{"exec", "-u", "postgres", id, "pg_ctl", "-D", "/var/lib/postgresql/data", "-w", "-l", "/tmp/server.log", action}
		}
		cmd.Args = append(cmd.Args, args...)
		check(t, cmd.Run())
	}
	docker("stop")
	close(gate)
	until(t, func() bool { return w.db.Ping(t.Context()) != nil })
	docker("start")
	completed(t, w, 250)
	t.Log("Postgres stopped mid-handler and restarted, 250/250 succeeded")
}

func BenchmarkExecution(b *testing.B) {
	w := fixture(b)
	samples := make([]time.Duration, 0, b.N)
	var mu sync.Mutex
	w.Register("test", func(_ context.Context, j Job) error {
		mu.Lock()
		samples = append(samples, time.Since(j.CreatedAt))
		mu.Unlock()
		return nil
	})
	b.ResetTimer()
	seed(b, w, b.N)
	stop := start(b, w, 5)
	completed(b, w, b.N)
	b.StopTimer()
	stop()
	slices.Sort(samples)
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "jobs/s")
	b.ReportMetric(float64(samples[len(samples)/2].Microseconds())/1000, "p50-ms")
	b.ReportMetric(float64(samples[len(samples)*95/100].Microseconds())/1000, "p95-ms")
}

func TestPaused(t *testing.T) {
	ctx := t.Context()
	w := fixture(t)
	j := submit(t, w)
	old, err := w.claim(ctx, "paused", w.lease)
	check(t, err)
	resume := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		<-resume
		ok, err := w.complete(ctx, old)
		if ok {
			err = errors.New("late completion accepted")
		}
		result <- err
	}()
	_, err = w.db.Exec(ctx, "UPDATE jobs SET locked_until=now()-interval '1 second' WHERE id=$1", j.ID)
	check(t, err)
	stale := func(ok bool, err error) {
		t.Helper()
		check(t, err)
		if ok {
			t.Fatal("stale mutation")
		}
	}
	stale(w.heartbeat(ctx, old, w.lease))
	stale(w.release(ctx, old))
	stale(w.fail(ctx, old, "late", time.Second))
	stale(w.complete(ctx, old))
	check(t, w.reclaim(ctx))
	fresh, err := w.claim(ctx, "new", w.lease)
	check(t, err)
	stale(w.heartbeat(ctx, old, w.lease))
	stale(w.release(ctx, old))
	stale(w.fail(ctx, old, "late", time.Second))
	stale(w.complete(ctx, old))
	ok, err := w.complete(ctx, fresh)
	check(t, err)
	if !ok {
		t.Fatal("replacement rejected")
	}
	close(resume)
	check(t, <-result)
	got, err := w.get(ctx, j.ID)
	check(t, err)
	if got.Generation != 2 || got.Status != "succeeded" || got.Attempts != 1 {
		t.Fatal(got)
	}
	t.Log("expired and stale writes affected zero rows, generation 2 succeeded")
}

func TestHeartbeatDrain(t *testing.T) {
	w := fixture(t)
	w.lease = time.Second
	w.drain = 100 * time.Millisecond
	canceled := make(chan struct{})
	w.Register("test", func(ctx context.Context, _ Job) error { <-ctx.Done(); close(canceled); return ctx.Err() })
	j := submit(t, w)
	stop := start(t, w, 1)
	first := await(t, w, j, "running")
	until(t, func() bool {
		got, err := w.get(t.Context(), j.ID)
		return err == nil && got.LockedUntil != nil && got.LockedUntil.After(*first.LockedUntil)
	})
	stop()
	<-canceled
	got := await(t, w, j, "queued")
	if got.LockedBy != nil || got.Generation != 1 {
		t.Fatal(got)
	}
}

func TestTimeoutPanic(t *testing.T) {
	w := fixture(t)
	w.timeout = 100 * time.Millisecond
	w.Register("test", func(ctx context.Context, j Job) error {
		if j.Attempts == 0 {
			panic("boom")
		}
		<-ctx.Done()
		return ctx.Err()
	})
	in := input()
	in.MaxAttempts = 2
	j, err := w.enqueue(t.Context(), in, "")
	check(t, err)
	start(t, w, 1)
	got := await(t, w, j, "dead")
	if got.Attempts != 2 || *got.LastError != "timeout" {
		t.Fatal(got)
	}
}

func TestPriorityAndAPI(t *testing.T) {
	ctx := t.Context()
	w := fixture(t)
	low := submit(t, w)
	in := input()
	in.Priority = 10
	high, err := w.enqueue(ctx, in, "")
	check(t, err)
	later := time.Now().Add(time.Hour)
	in.RunAt = &later
	in.Priority = 99
	_, err = w.enqueue(ctx, in, "")
	check(t, err)
	tx, err := w.db.Begin(ctx)
	check(t, err)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs WHERE id=$1 FOR UPDATE", high.ID)
	check(t, err)
	got, err := w.claim(ctx, "first", w.lease)
	check(t, err)
	if got.ID != low.ID {
		t.Fatal("skip locked")
	}
	check(t, tx.Rollback(ctx))
	submit(t, w)
	got, err = w.claim(ctx, "second", w.lease)
	check(t, err)
	if got.ID != high.ID {
		t.Fatal("priority")
	}
	h := w.routes(w.registry, true)
	for _, path := range []string{"/healthz", "/readyz", "/metrics", "/schedules", "/schedules"} {
		method := "GET"
		if path == "/schedules" {
			method = "POST"
		}
		r := httptest.NewRequest(method, path, strings.NewReader(`{"kind":"test","payload":{},"cron_expr":"* * * * *"}`))
		r.Header.Set("Idempotency-Key", "same")
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, r)
		if rr.Code != 200 {
			t.Fatal(path, rr.Code)
		}
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", "/schedules", nil))
	var schedules []Schedule
	check(t, json.Unmarshal(rr.Body.Bytes(), &schedules))
	if len(schedules) != 1 {
		t.Fatal("schedule duplicate")
	}
}
