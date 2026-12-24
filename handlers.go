package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
)

type registry map[string]func(context.Context, Job) error

// Register handlers before starting worker or API goroutines.
func (r registry) Register(kind string, fn func(context.Context, Job) error) { r[kind] = fn }

func (r registry) invoke(ctx context.Context, j Job) (reason string) {
	defer func() {
		if recover() != nil {
			reason = "handler panic"
		}
	}()
	fn := r[j.Kind]
	if fn == nil {
		return "unknown handler"
	}
	if fn(ctx, j) != nil {
		return "handler error"
	}
	return ""
}

func callback(ctx context.Context, j Job) error {
	var p struct {
		URL string `json:"url"`
	}
	if err := json.Unmarshal(j.Payload, &p); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.URL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Idempotency-Key", strconv.FormatInt(j.ID, 10))
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	// #nosec G704 -- callback destinations are supplied by trusted operators
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	closeErr := resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return errors.New("callback rejected")
	}
	return closeErr
}
