package audit

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Event struct {
	ObservedAt   time.Time
	RequestID    string
	TenantID     string
	Route        string
	Method       string
	Algorithm    string
	Allowed      bool
	Cost         int64
	Limit        int64
	Remaining    int64
	RetryAfterMS int64
	Reason       string
	Source       string
}

type Recorder interface {
	Record(context.Context, Event)
	Close()
}

type NoopRecorder struct{}

func (NoopRecorder) Record(context.Context, Event) {}
func (NoopRecorder) Close()                        {}

type PostgresRecorder struct {
	pool    *pgxpool.Pool
	events  chan Event
	done    chan struct{}
	once    sync.Once
	dropped atomic.Uint64
}

func NewPostgresRecorder(ctx context.Context, dsn string, queueSize int) (Recorder, error) {
	if dsn == "" {
		return NoopRecorder{}, nil
	}
	if queueSize <= 0 {
		queueSize = 8192
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if err := ensureSchema(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}

	recorder := &PostgresRecorder{
		pool:   pool,
		events: make(chan Event, queueSize),
		done:   make(chan struct{}),
	}
	go recorder.run()
	return recorder, nil
}

func (r *PostgresRecorder) Record(_ context.Context, event Event) {
	if event.ObservedAt.IsZero() {
		event.ObservedAt = time.Now().UTC()
	}
	select {
	case r.events <- event:
	default:
		r.dropped.Add(1)
	}
}

func (r *PostgresRecorder) Close() {
	r.once.Do(func() {
		close(r.events)
		<-r.done
		r.pool.Close()
	})
}

func (r *PostgresRecorder) Dropped() uint64 {
	return r.dropped.Load()
}

func (r *PostgresRecorder) run() {
	defer close(r.done)
	for event := range r.events {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		_, _ = r.pool.Exec(ctx, `
			INSERT INTO rate_limit_audit (
				observed_at, request_id, tenant_id, route, method, algorithm,
				allowed, cost, quota_limit, remaining, retry_after_ms, reason, source
			)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		`, event.ObservedAt, event.RequestID, event.TenantID, event.Route, event.Method,
			event.Algorithm, event.Allowed, event.Cost, event.Limit, event.Remaining,
			event.RetryAfterMS, event.Reason, event.Source)
		cancel()
	}
}

func ensureSchema(ctx context.Context, pool *pgxpool.Pool) error {
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS rate_limit_audit (
			id BIGSERIAL PRIMARY KEY,
			observed_at TIMESTAMPTZ NOT NULL DEFAULT now(),
			request_id TEXT NOT NULL,
			tenant_id TEXT NOT NULL,
			route TEXT NOT NULL,
			method TEXT NOT NULL,
			algorithm TEXT NOT NULL,
			allowed BOOLEAN NOT NULL,
			cost BIGINT NOT NULL,
			quota_limit BIGINT NOT NULL,
			remaining BIGINT NOT NULL,
			retry_after_ms BIGINT NOT NULL,
			reason TEXT NOT NULL,
			source TEXT NOT NULL
		);
		CREATE INDEX IF NOT EXISTS idx_rate_limit_audit_tenant_time
			ON rate_limit_audit (tenant_id, observed_at DESC);
		CREATE INDEX IF NOT EXISTS idx_rate_limit_audit_request_id
			ON rate_limit_audit (request_id);
	`)
	return err
}
