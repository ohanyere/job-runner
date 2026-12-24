package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_init.sql
var migration string

type Store struct {
	db *pgxpool.Pool
	m  *metrics
}

func (s Store) migrate(ctx context.Context) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(90901)"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, migration)
		return err
	})
}

type Submission struct {
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Priority    int32           `json:"priority"`
	RunAt       *time.Time      `json:"run_at"`
	MaxAttempts int32           `json:"max_attempts"`
}

type Job struct {
	ID          int64           `json:"id"`
	Kind        string          `json:"kind"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Priority    int32           `json:"priority"`
	RunAt       time.Time       `json:"run_at"`
	Attempts    int32           `json:"attempts"`
	MaxAttempts int32           `json:"max_attempts"`
	LockedBy    *string         `json:"locked_by"`
	LockedUntil *time.Time      `json:"locked_until"`
	Generation  int64           `json:"generation"`
	LastError   *string         `json:"last_error"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

const columns = "id,kind,payload,status,priority,run_at,attempts,max_attempts,locked_by,locked_until,generation,last_error,created_at,updated_at"

func (s Store) one(ctx context.Context, q string, args ...any) (Job, error) {
	rows, err := s.db.Query(ctx, q, args...)
	if err != nil {
		return Job{}, err
	}
	return pgx.CollectOneRow(rows, pgx.RowToStructByPos[Job])
}

func (s Store) enqueue(ctx context.Context, in Submission, key string) (Job, error) {
	j, err := s.one(ctx, `INSERT INTO jobs(kind,payload,priority,run_at,max_attempts,idempotency_key)
 VALUES($1,$2,$3,coalesce($4,now()),coalesce(nullif($5::integer,0),5),nullif($6,''))
 ON CONFLICT(idempotency_key) DO NOTHING RETURNING `+columns, in.Kind, in.Payload, in.Priority, in.RunAt, in.MaxAttempts, key)
	// Use a fresh statement snapshot after waiting for a concurrent insert.
	if errors.Is(err, pgx.ErrNoRows) {
		return s.one(ctx, "SELECT "+columns+" FROM jobs WHERE idempotency_key=$1", key)
	}
	return j, err
}

func (s Store) get(ctx context.Context, id int64) (Job, error) {
	return s.one(ctx, "SELECT "+columns+" FROM jobs WHERE id=$1", id)
}

func (s Store) retry(ctx context.Context, id int64) (Job, error) {
	return s.one(ctx, `UPDATE jobs SET status='queued',attempts=0,run_at=now(),updated_at=now(),last_error=NULL
 WHERE id=$1 AND status='dead' RETURNING `+columns, id)
}

func (s Store) dead(ctx context.Context) ([]Job, error) {
	rows, err := s.db.Query(ctx, "SELECT "+columns+" FROM jobs WHERE status='dead' ORDER BY id")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Job])
}

// Each free execution slot claims one job so no lease waits in a local buffer.
func (s Store) claim(ctx context.Context, owner string, lease time.Duration) (Job, error) {
	return s.one(ctx, `UPDATE jobs SET status='running',locked_by=$1,generation=generation+1,
 locked_until=clock_timestamp()+$2::interval,updated_at=now()
 WHERE id=(SELECT id FROM jobs WHERE status IN ('queued','failed') AND run_at<=now()
 ORDER BY priority DESC,run_at,id FOR UPDATE SKIP LOCKED LIMIT 1) RETURNING `+columns, owner, lease)
}

const live = " WHERE id=$1 AND status='running' AND generation=$2 AND locked_until>clock_timestamp()"
const unlock = "UPDATE jobs SET locked_by=NULL,locked_until=NULL,updated_at=now(),"

func (s Store) heartbeat(ctx context.Context, j Job, d time.Duration) (bool, error) {
	tag, err := s.db.Exec(ctx, "UPDATE jobs SET locked_until=clock_timestamp()+$3::interval,updated_at=now()"+live, j.ID, j.Generation, d)
	return tag.RowsAffected() == 1, err
}
func (s Store) complete(ctx context.Context, j Job) (bool, error) {
	tag, err := s.db.Exec(ctx, unlock+"status='succeeded',last_error=NULL"+live, j.ID, j.Generation)
	return tag.RowsAffected() == 1, err
}
func (s Store) release(ctx context.Context, j Job) (bool, error) {
	tag, err := s.db.Exec(ctx, unlock+"status='queued',run_at=now()"+live, j.ID, j.Generation)
	return tag.RowsAffected() == 1, err
}

const failed = `attempts=attempts+1,status=CASE WHEN attempts+1>=max_attempts THEN 'dead' ELSE 'failed' END`

func (s Store) fail(ctx context.Context, j Job, reason string, delay time.Duration) (bool, error) {
	tag, err := s.db.Exec(ctx, unlock+failed+",last_error=$3,run_at=now()+$4::interval"+live, j.ID, j.Generation, reason, delay)
	if tag.RowsAffected() == 1 {
		s.m.failure(j.Kind, j.Attempts+1 >= j.MaxAttempts)
	}
	return tag.RowsAffected() == 1, err
}

func (s Store) reclaim(ctx context.Context) error {
	rows, err := s.db.Query(ctx, unlock+failed+`,last_error='lease expired',run_at=now()
 WHERE id IN (SELECT id FROM jobs WHERE status='running' AND locked_until<=now()
 ORDER BY locked_until FOR UPDATE SKIP LOCKED LIMIT 100) RETURNING kind,status='dead'`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var kind string
		var dead bool
		if err := rows.Scan(&kind, &dead); err != nil {
			return err
		}
		s.m.reclaims.Inc()
		s.m.failure(kind, dead)
	}
	return rows.Err()
}

const scheduleCols = "id,kind,cron_expr,payload,next_run_at,enabled"

func (s Store) schedule(ctx context.Context, a Schedule, key string) (Schedule, error) {
	rows, err := s.db.Query(ctx, `INSERT INTO schedules(kind,cron_expr,payload,next_run_at,idempotency_key)
 VALUES($1,$2,$3,$4,nullif($5,'')) ON CONFLICT(idempotency_key) DO NOTHING RETURNING `+scheduleCols, a.Kind, a.Expr, a.Payload, a.Next, key)
	if err != nil {
		return Schedule{}, err
	}
	got, err := pgx.CollectOneRow(rows, pgx.RowToStructByPos[Schedule])
	if !errors.Is(err, pgx.ErrNoRows) {
		return got, err
	}
	rows, err = s.db.Query(ctx, "SELECT "+scheduleCols+" FROM schedules WHERE idempotency_key=$1", key)
	if err != nil {
		return Schedule{}, err
	}
	return pgx.CollectOneRow(rows, pgx.RowToStructByPos[Schedule])
}
func (s Store) schedules(ctx context.Context) ([]Schedule, error) {
	rows, err := s.db.Query(ctx, "SELECT "+scheduleCols+" FROM schedules ORDER BY id")
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[Schedule])
}

func (s Store) tick(ctx context.Context, now time.Time) (bool, error) {
	more := false
	err := pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var a Schedule
		err := tx.QueryRow(ctx, "SELECT "+scheduleCols+` FROM schedules WHERE enabled AND next_run_at<=$1
 ORDER BY next_run_at,id FOR UPDATE SKIP LOCKED LIMIT 1`, now).Scan(&a.ID, &a.Kind, &a.Expr, &a.Payload, &a.Next, &a.Enabled)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		following, err := next(a.Expr, a.Next)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `WITH fired AS (
 INSERT INTO schedule_ticks(schedule_id,tick_time) VALUES($1,$2) ON CONFLICT DO NOTHING RETURNING tick_time)
 INSERT INTO jobs(kind,payload,run_at) SELECT $3,$4,tick_time FROM fired`, a.ID, a.Next, a.Kind, a.Payload)
		if err != nil {
			return err
		}
		more = true
		_, err = tx.Exec(ctx, "UPDATE schedules SET next_run_at=$2 WHERE id=$1", a.ID, following)
		return err
	})
	return more, err
}

func (s Store) snapshot(ctx context.Context) (map[string]float64, float64, error) {
	counts := map[string]float64{"queued": 0, "failed": 0, "dead": 0, "running": 0, "succeeded": 0}
	rows, err := s.db.Query(ctx, `SELECT status,count(*),coalesce(extract(epoch FROM now()-min(run_at)
 FILTER (WHERE status IN ('queued','failed') AND run_at<=now())),0)::float8 FROM jobs GROUP BY status`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var lag float64
	for rows.Next() {
		var status string
		var n, l float64
		if err := rows.Scan(&status, &n, &l); err != nil {
			return nil, 0, err
		}
		counts[status] = n
		lag = max(lag, l)
	}
	return counts, lag, rows.Err()
}
