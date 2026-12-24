package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type config struct {
	url, addr                        string
	api, workers, scheduler          bool
	concurrency                      int
	lease, timeout, drain, base, cap time.Duration
}

func parse(args []string, env func(string) string) (config, error) {
	var c config
	if len(args) == 0 || args[0] != "serve" {
		return c, errors.New("usage: job-runner serve [flags]")
	}
	f := flag.NewFlagSet("serve", flag.ContinueOnError)
	f.SetOutput(io.Discard)
	f.StringVar(&c.url, "database-url", "", "PostgreSQL DSN")
	f.StringVar(&c.addr, "addr", ":8080", "HTTP listen address")
	f.BoolVar(&c.api, "api", true, "job and schedule endpoints")
	f.BoolVar(&c.workers, "worker", true, "run workers")
	f.BoolVar(&c.scheduler, "scheduler", true, "run scheduler")
	f.IntVar(&c.concurrency, "concurrency", 2, "parallel slots")
	f.DurationVar(&c.lease, "lease", 30*time.Second, "lease duration")
	f.DurationVar(&c.timeout, "timeout", time.Minute, "handler deadline")
	f.DurationVar(&c.drain, "drain", 10*time.Second, "shutdown grace")
	f.DurationVar(&c.base, "retry-base", time.Second, "initial retry ceiling")
	f.DurationVar(&c.cap, "retry-cap", time.Hour, "maximum retry delay")
	var invalid error
	f.VisitAll(func(v *flag.Flag) {
		name := strings.ToUpper(strings.ReplaceAll(v.Name, "-", "_"))
		if val := env(name); val != "" && f.Set(v.Name, val) != nil {
			invalid = fmt.Errorf("invalid %s", name)
		}
	})
	if invalid != nil {
		return c, invalid
	}
	if f.Parse(args[1:]) != nil || f.NArg() != 0 {
		return c, errors.New("invalid serve arguments")
	}
	if c.url == "" {
		return c, errors.New("DATABASE_URL required")
	}
	if c.addr == "" || c.concurrency < 1 || c.concurrency > 1000 || c.lease < 30*time.Millisecond || c.timeout <= 0 || c.drain <= 0 || c.base < time.Millisecond || c.cap < c.base || (!c.api && !c.workers && !c.scheduler) {
		return c, errors.New("invalid address, component selection, concurrency or timing")
	}
	return c, nil
}

func serve(ctx context.Context, c config) error {
	pool, err := pgxpool.New(ctx, c.url)
	if err != nil {
		return errors.New("invalid database configuration")
	}
	defer pool.Close()
	s := Store{pool, newMetrics()}
	setup, cancel := context.WithTimeout(ctx, 15*time.Second)
	err = s.migrate(setup)
	cancel()
	if err != nil {
		return errors.New("database migration failed")
	}
	kinds := registry{}
	kinds.Register("http_callback", callback)
	server := http.Server{Addr: c.addr, Handler: s.routes(kinds, c.api), ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 35 * time.Second, IdleTimeout: time.Minute}
	ln, err := (&net.ListenConfig{}).Listen(ctx, "tcp", c.addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	var wg sync.WaitGroup
	if c.scheduler {
		wg.Go(func() { s.scheduler(ctx) })
	}
	if c.workers {
		for range c.concurrency {
			w := worker{s, kinds, rand.Text(), c.lease, c.timeout, c.drain, c.base, c.cap}
			wg.Go(func() { w.run(ctx) })
		}
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln); stop() }()
	slog.Info("listening", "component", "server", "addr", ln.Addr().String())
	<-ctx.Done()
	drain, end := context.WithTimeout(context.Background(), c.drain)
	defer end()
	if err = server.Shutdown(drain); err != nil {
		_ = server.Close()
	}
	wg.Wait()
	if e := <-done; !errors.Is(e, http.ErrServerClosed) {
		return e
	}
	return err
}

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	c, err := parse(os.Args[1:], os.Getenv)
	if err == nil {
		err = serve(ctx, c)
	}
	stop()
	if err != nil {
		slog.Error(err.Error(), "component", "server")
		os.Exit(1)
	}
}
