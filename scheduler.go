package main

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/robfig/cron/v3"
)

type Schedule struct {
	ID      int64           `json:"id"`
	Kind    string          `json:"kind"`
	Expr    string          `json:"cron_expr"`
	Payload json.RawMessage `json:"payload"`
	Next    time.Time       `json:"next_run_at"`
	Enabled bool            `json:"enabled"`
}

func next(expr string, after time.Time) (time.Time, error) {
	parser := cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)
	plan, err := parser.Parse(expr)
	if err != nil {
		return time.Time{}, err
	}
	t := plan.Next(after.UTC())
	if t.IsZero() {
		return t, errors.New("unreachable schedule")
	}
	return t, nil
}

func (s Store) scheduler(ctx context.Context) {
	poll(ctx, "scheduler", time.Second, func(call context.Context) (bool, error) {
		return s.tick(call, time.Now())
	})
}
