// Command job-runner serves the queue API and runs workers and schedulers.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type metrics struct {
	reg           *prometheus.Registry
	duration      *prometheus.HistogramVec
	retries, dead *prometheus.CounterVec
	reclaims      prometheus.Counter
}

func newMetrics() *metrics {
	counter := func(name string) *prometheus.CounterVec {
		return prometheus.NewCounterVec(prometheus.CounterOpts{Name: "jobrunner_" + name, Help: name}, []string{"kind"})
	}
	m := &metrics{reg: prometheus.NewRegistry(),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "jobrunner_job_duration_seconds", Help: "Attempt duration"}, []string{"kind"}),
		retries:  counter("retries_total"), dead: counter("dead_total"),
		reclaims: prometheus.NewCounter(prometheus.CounterOpts{Name: "jobrunner_lease_reclaims_total", Help: "Expired leases reclaimed"})}
	m.reg.MustRegister(m.duration, m.retries, m.dead, m.reclaims)
	return m
}
func (m *metrics) failure(kind string, dead bool) {
	if dead {
		m.dead.WithLabelValues(kind).Inc()
	} else {
		m.retries.WithLabelValues(kind).Inc()
	}
}
func (s Store) scrape(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	counts, lag, err := s.snapshot(ctx)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	reg := prometheus.NewRegistry()
	jobs := prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "jobrunner_jobs", Help: "Persisted jobs"}, []string{"status"})
	for k, v := range counts {
		jobs.WithLabelValues(k).Set(v)
	}
	reg.MustRegister(jobs, prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "jobrunner_queue_lag_seconds", Help: "Age of oldest due job"}, func() float64 { return lag }))
	promhttp.HandlerFor(prometheus.Gatherers{s.m.reg, reg}, promhttp.HandlerOpts{}).ServeHTTP(w, r)
}

func respond(w http.ResponseWriter, value any, err error) {
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		http.Error(w, "no matching job", http.StatusNotFound)
	case err != nil:
		http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
	default:
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
}
func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20))
	d.DisallowUnknownFields()
	return d.Decode(v) == nil && d.Decode(new(any)) == io.EOF
}
func (s Store) routes(kinds registry, api bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), time.Second)
		defer cancel()
		if s.db.Ping(ctx) != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /metrics", s.scrape)
	if api {
		mux.HandleFunc("POST /jobs", func(w http.ResponseWriter, r *http.Request) {
			var in Submission
			if !decode(w, r, &in) || kinds[in.Kind] == nil || in.MaxAttempts < 0 || in.Payload == nil {
				http.Error(w, "invalid job", http.StatusBadRequest)
				return
			}
			j, err := s.enqueue(r.Context(), in, r.Header.Get("Idempotency-Key"))
			respond(w, j, err)
		})
		for path, fn := range map[string]func(context.Context, int64) (Job, error){"GET /jobs/{id}": s.get, "POST /jobs/{id}/retry": s.retry} {
			mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
				id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
				if err != nil || id < 1 {
					http.Error(w, "invalid id", http.StatusBadRequest)
					return
				}
				j, err := fn(r.Context(), id)
				respond(w, j, err)
			})
		}
		mux.HandleFunc("GET /dead", func(w http.ResponseWriter, r *http.Request) { jobs, err := s.dead(r.Context()); respond(w, jobs, err) })
		mux.HandleFunc("GET /schedules", func(w http.ResponseWriter, r *http.Request) {
			items, err := s.schedules(r.Context())
			respond(w, items, err)
		})
		mux.HandleFunc("POST /schedules", func(w http.ResponseWriter, r *http.Request) {
			var in struct {
				Kind    string          `json:"kind"`
				Expr    string          `json:"cron_expr"`
				Payload json.RawMessage `json:"payload"`
			}
			if !decode(w, r, &in) || kinds[in.Kind] == nil || in.Payload == nil {
				http.Error(w, "invalid schedule", http.StatusBadRequest)
				return
			}
			t, err := next(in.Expr, time.Now())
			if err != nil {
				http.Error(w, "invalid cron", http.StatusBadRequest)
				return
			}
			a, err := s.schedule(r.Context(), Schedule{Kind: in.Kind, Expr: in.Expr, Payload: in.Payload, Next: t}, r.Header.Get("Idempotency-Key"))
			respond(w, a, err)
		})
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		r = r.WithContext(ctx)
		mux.ServeHTTP(w, r)
		slog.Info("request", "component", "api", "request_id", rand.Text(), "route", r.Pattern)
	})
}
