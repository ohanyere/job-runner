package main

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
)

type worker struct {
	Store
	registry
	owner                            string
	lease, timeout, drain, base, cap time.Duration
}

// Equal jitter in [min(cap,base*2^attempt)/2, min(cap,base*2^attempt)].
func backoff(base, limit time.Duration, attempt int32) time.Duration {
	for ; attempt > 0 && base < limit; attempt-- {
		if base > limit/2 {
			base = limit
			break
		}
		base *= 2
	}
	return base/2 + rand.N(base-base/2+1) // #nosec G404 -- jitter only
}

func poll(ctx context.Context, component string, idle time.Duration, step func(context.Context) (bool, error)) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	var failures int32
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		if ctx.Err() != nil {
			return
		}
		call, cancel := context.WithTimeout(ctx, 5*time.Second)
		more, err := step(call)
		cancel()
		delay := idle
		switch {
		case err != nil && ctx.Err() == nil:
			delay = backoff(200*time.Millisecond, 10*time.Second, failures)
			failures++
			slog.Warn("operation failed", "component", component, "retry_in", delay)
		case more:
			delay = 0
			failures = 0
		default:
			failures = 0
		}
		timer.Reset(delay)
	}
}

func (w worker) run(ctx context.Context) {
	nextSweep := time.Time{}
	poll(ctx, "worker", 50*time.Millisecond, func(call context.Context) (bool, error) {
		if time.Now().After(nextSweep) {
			if err := w.reclaim(call); err != nil {
				return false, err
			}
			nextSweep = time.Now().Add(min(time.Second, w.lease/2))
		}
		j, err := w.claim(call, w.owner, w.lease)
		if errors.Is(err, pgx.ErrNoRows) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		return true, w.execute(ctx, j)
	})
}

func (w worker) execute(stop context.Context, j Job) error {
	start := time.Now()
	defer func() { w.m.duration.WithLabelValues(j.Kind).Observe(time.Since(start).Seconds()) }()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(stop), w.timeout)
	defer cancel()
	result := make(chan string, 1)
	go func() { result <- w.invoke(ctx, j) }()
	beat := time.NewTicker(w.lease / 3)
	defer beat.Stop()
	shutdown := stop.Done()
	var deadline <-chan time.Time
	reason := ""
loop:
	for {
		select {
		case reason = <-result:
			break loop
		case <-ctx.Done():
			reason = "timeout"
			break loop
		case <-shutdown:
			shutdown = nil
			deadline = time.After(w.drain)
		case <-deadline:
			cancel()
			call, done := context.WithTimeout(context.Background(), time.Second)
			defer done()
			_, err := w.release(call, j)
			return err
		case <-beat.C:
			call, done := context.WithTimeout(ctx, min(w.lease/3, time.Second))
			ok, err := w.heartbeat(call, j, w.lease)
			done()
			if ctx.Err() != nil {
				reason = "timeout"
				break loop
			}
			if !ok || err != nil {
				return err
			}
		}
	}
	if ctx.Err() != nil {
		reason = "timeout"
	}
	cancel()
	call, done := context.WithTimeout(context.Background(), min(w.lease, 10*time.Second))
	defer done()
	var ok bool
	var err error
	if reason == "" {
		ok, err = w.complete(call, j)
	} else {
		ok, err = w.fail(call, j, reason, backoff(w.base, w.cap, j.Attempts))
	}
	slog.Info("attempt finished", "component", "worker", "job_id", j.ID, "generation", j.Generation, "failure", reason, "accepted", ok)
	return err
}
