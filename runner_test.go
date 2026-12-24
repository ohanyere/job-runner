package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestConfig(t *testing.T) {
	for _, tc := range []struct {
		args  string
		valid bool
	}{
		{"serve", true}, {"serve -api=false -worker=false -scheduler=false", false}, {"serve -retry-cap=1ms", false}, {"serve -lease=0", false}, {"serve -concurrency=0", false}, {"run", false},
	} {
		c, err := parse(strings.Fields(tc.args), func(k string) string { return map[string]string{"DATABASE_URL": "test", "CONCURRENCY": "3"}[k] })
		if (err == nil) != tc.valid || tc.valid && c.concurrency != 3 {
			t.Fatal(tc, err)
		}
	}
}

func TestBackoff(t *testing.T) {
	for i, maxDelay := range []time.Duration{2, 4, 8, 10, 10} {
		for range 100 {
			d := backoff(2, 10, int32(i))
			if d < maxDelay/2 || d > maxDelay {
				t.Fatal(i, d)
			}
		}
	}
}

func TestCron(t *testing.T) {
	start := time.Date(2024, 2, 28, 23, 59, 0, 0, time.UTC)
	got, err := next("0 0 29 2 *", start)
	if err != nil || !got.Equal(start.Add(time.Minute)) {
		t.Fatal(got, err)
	}
	for _, expr := range []string{"bad", "0 0 31 2 *", ""} {
		if _, err := next(expr, start); err == nil {
			t.Fatal(expr)
		}
	}
}

func TestSecretLogs(t *testing.T) {
	var logs bytes.Buffer
	old := slog.Default()
	defer slog.SetDefault(old)
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	secret := "fixture-sensitive-" + t.Name()
	r := registry{}
	r.Register("boom", func(context.Context, Job) error { panic(secret) })
	if r.invoke(t.Context(), Job{Kind: "boom"}) != "handler panic" {
		t.Fatal("panic escaped")
	}
	h := Store{}.routes(r, true)
	for path, status := range map[string]int{"/jobs": 400, "/schedules": 400, "/jobs/abc/retry": 400} {
		req := httptest.NewRequest("POST", path+"?key="+secret, strings.NewReader(secret))
		req.Header.Set("Idempotency-Key", secret)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != status || strings.Contains(w.Body.String(), secret) {
			t.Fatal(path)
		}
	}
	if logs.Len() == 0 || strings.Contains(logs.String(), secret) {
		t.Fatal("unsafe logs")
	}
}

func TestCallback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" || r.Header.Get("Idempotency-Key") != "7" {
			t.Error("callback headers")
		}
		w.WriteHeader(204)
	}))
	defer srv.Close()
	j := Job{ID: 7, Payload: []byte(fmt.Sprintf(`{"url":%q}`, srv.URL))}
	if err := callback(t.Context(), j); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if !errors.Is(callback(ctx, j), context.Canceled) {
		t.Fatal("ignored cancellation")
	}
}
