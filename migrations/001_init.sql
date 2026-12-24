CREATE TABLE IF NOT EXISTS jobs (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 kind text NOT NULL, payload jsonb NOT NULL,
 status text NOT NULL DEFAULT 'queued' CHECK(status IN ('queued','running','succeeded','failed','dead')),
 priority integer NOT NULL DEFAULT 0, run_at timestamptz NOT NULL DEFAULT now(),
 attempts integer NOT NULL DEFAULT 0, max_attempts integer NOT NULL DEFAULT 5 CHECK(max_attempts>0),
 locked_by text, locked_until timestamptz, generation bigint NOT NULL DEFAULT 0,
 idempotency_key text UNIQUE, last_error text,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 CHECK ((status='running')=(locked_by IS NOT NULL) AND (status='running')=(locked_until IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS runnable ON jobs(priority DESC,run_at,id) WHERE status IN ('queued','failed');
CREATE INDEX IF NOT EXISTS expired ON jobs(locked_until) WHERE status='running';
CREATE TABLE IF NOT EXISTS schedules (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 kind text NOT NULL, cron_expr text NOT NULL, payload jsonb NOT NULL,
 next_run_at timestamptz NOT NULL, enabled boolean NOT NULL DEFAULT true, idempotency_key text UNIQUE
);
CREATE TABLE IF NOT EXISTS schedule_ticks (
 schedule_id bigint REFERENCES schedules(id), tick_time timestamptz,
 PRIMARY KEY(schedule_id,tick_time)
);
