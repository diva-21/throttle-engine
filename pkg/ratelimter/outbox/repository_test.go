package outbox

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/joho/godotenv"

	"github.com/diva-21/throttle-engine/pkg/redisbucket"
)

// OutboxRepository tests:
//
//  1. TestOutboxRepository_InsertAndCommit
//     Verifies that a valid outbox event is persisted when its PostgreSQL
//     transaction is successfully committed.
//
//  2. TestOutboxRepository_InsertAndRollback
//     Verifies that an outbox event is not persisted when its PostgreSQL
//     transaction is rolled back.
//
//  3. TestOutboxRepository_RejectsPayloadVersionMismatch
//     Ensures an event cannot be inserted when its payload version differs
//     from the event's policy version.
//
//  4. TestOutboxRepository_ListPending
//     Verifies that pending events are retrieved in the expected order,
//     while processed events are excluded.
//
//  5. TestOutboxRepository_MarkProcessed
//     Verifies that a pending event can be marked as processed and receives
//     a processed_at timestamp.
//
//  6. TestOutboxRepository_MarkFailed
//     Verifies that a failed event increments its attempt count, records
//     the error, and schedules its next retry time.

func setupOutboxRepository(t *testing.T) (*Repository, *pgxpool.Pool) {
	t.Helper()

	// Load .env from the project root.
	// The test package is pkg/ratelimter/outbox.
	_ = godotenv.Load("../../../.env")

	user := os.Getenv("POSTGRES_USER")
	password := os.Getenv("POSTGRES_PASSWORD")
	dbName := os.Getenv("POSTGRES_DB")
	port := os.Getenv("POSTGRES_PORT")

	if user == "" || dbName == "" || port == "" {
		t.Fatal("POSTGRES_USER, POSTGRES_DB and POSTGRES_PORT must be configured")
	}

	portNumber, err := strconv.Atoi(port)
	if err != nil {
		t.Fatalf("invalid POSTGRES_PORT: %v", err)
	}

	// URL-encode credentials to support special characters.
	dsn := (&url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(user, password),
		Host:   fmt.Sprintf("localhost:%d", portNumber),
		Path:   dbName,
	}).String() + "?sslmode=disable"

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("failed to create PostgreSQL pool: %v", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("PostgreSQL connection failed: %v", err)
	}

	repo, err := NewRepository(pool)
	if err != nil {
		pool.Close()
		t.Fatalf("NewRepository() error = %v", err)
	}

	t.Cleanup(func() {
		pool.Close()
	})

	return repo, pool
}

// Creates a policy row because outbox_events.policy_id has a foreign key
// referencing rate_limit_policies(id).
//
// Each test gets a unique identity to avoid conflicts with other tests.
func setupOutboxTestPolicy(t *testing.T, pool *pgxpool.Pool) int64 {
	t.Helper()

	ctx := context.Background()

	identity := fmt.Sprintf("outbox-test:%s:%d", t.Name(), time.Now().UnixNano())

	var policyID int64

	err := pool.QueryRow(
		ctx,
		`
		INSERT INTO rate_limit_policies (
			identity_key,
			method,
			route,
			capacity,
			refill_tokens,
			refill_interval_us,
			cost
		)
		VALUES ($1, 'GET', '/outbox-test', 10000000, 1000000, 60000000, 1000000)
		RETURNING id
		`,
		identity,
	).Scan(&policyID)

	if err != nil {
		t.Fatalf("failed to create test policy: %v", err)
	}

	t.Cleanup(func() {
		// Delete dependent events before deleting their policy.
		_, err := pool.Exec(
			context.Background(),
			`DELETE FROM outbox_events WHERE policy_id = $1`,
			policyID,
		)
		if err != nil {
			t.Errorf("failed to clean up outbox events: %v", err)
		}

		_, err = pool.Exec(
			context.Background(),
			`DELETE FROM rate_limit_policies WHERE id = $1`,
			policyID,
		)
		if err != nil {
			t.Errorf("failed to clean up test policy: %v", err)
		}
	})

	return policyID
}

func validOutboxEvent(policyID int64, version int64) *OutboxEvent {
	return &OutboxEvent{
		PolicyID:      policyID,
		EventType:     EventPolicyCreated,
		PolicyVersion: version,
		Payload: PolicySnapshot{
			IdentityKey: "test-user",
			Method:      "GET",
			Route:       "/outbox-test",
			RuntimePolicy: redisbucket.RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          version,
				Active:           true,
			},
		},
	}
}

func TestOutboxRepository_InsertAndCommit(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	event := validOutboxEvent(policyID, 1)

	if err := repo.InsertTx(ctx, tx, event); err != nil {
		t.Fatalf("InsertTx() error = %v", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	var count int

	err = pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE policy_id = $1`,
		policyID,
	).Scan(&count)

	if err != nil {
		t.Fatalf("failed to query outbox event: %v", err)
	}

	if count != 1 {
		t.Fatalf("event count = %d, want 1", count)
	}
}

func TestOutboxRepository_InsertAndRollback(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}

	event := validOutboxEvent(policyID, 1)

	if err := repo.InsertTx(ctx, tx, event); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("InsertTx() error = %v", err)
	}

	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("Rollback() error = %v", err)
	}

	var count int

	err = pool.QueryRow(
		ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE policy_id = $1`,
		policyID,
	).Scan(&count)

	if err != nil {
		t.Fatalf("failed to query outbox event: %v", err)
	}

	if count != 0 {
		t.Fatalf("event count = %d after rollback, want 0", count)
	}
}

func TestOutboxRepository_RejectsPayloadVersionMismatch(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	event := validOutboxEvent(policyID, 1)

	// Event says version 1, but payload says version 2.
	event.Payload.RuntimePolicy.Version = 2

	err = repo.InsertTx(ctx, tx, event)

	if !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("InsertTx() error = %v, want ErrInvalidEvent", err)
	}
}

func TestOutboxRepository_ListPending(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	// Insert three events with distinct policy versions.
	// The test policy itself is not updated because this test focuses
	// on outbox retrieval and ordering.
	for version := int64(1); version <= 3; version++ {
		tx, err := pool.Begin(ctx)
		if err != nil {
			t.Fatalf("Begin() error = %v", err)
		}

		event := validOutboxEvent(policyID, version)

		if err := repo.InsertTx(ctx, tx, event); err != nil {
			_ = tx.Rollback(ctx)
			t.Fatalf("InsertTx(version %d) error = %v", version, err)
		}

		if err := tx.Commit(ctx); err != nil {
			t.Fatalf("Commit() error = %v", err)
		}
	}

	// Mark version 2 as processed.
	_, err := pool.Exec(
		ctx,
		`
		UPDATE outbox_events
		SET status = 'processed', processed_at = NOW()
		WHERE policy_id = $1 AND policy_version = 2
		`,
		policyID,
	)
	if err != nil {
		t.Fatalf("failed to mark event processed: %v", err)
	}

	events, err := repo.ListPending(ctx, 100)
	if err != nil {
		t.Fatalf("ListPending() error = %v", err)
	}

	if len(events) != 2 {
		t.Fatalf("pending event count = %d, want 2", len(events))
	}

	if events[0].PolicyVersion != 1 {
		t.Errorf("first event version = %d, want 1", events[0].PolicyVersion)
	}

	if events[1].PolicyVersion != 3 {
		t.Errorf("second event version = %d, want 3", events[1].PolicyVersion)
	}

	for _, event := range events {
		if event.Status != StatusPending {
			t.Errorf("event %d status = %s, want pending", event.ID, event.Status)
		}
	}
}

func TestOutboxRepository_MarkProcessed(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}

	event := validOutboxEvent(policyID, 1)

	if err := repo.InsertTx(ctx, tx, event); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("InsertTx() error = %v", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	var eventID int64

	err = pool.QueryRow(
		ctx,
		`SELECT id FROM outbox_events WHERE policy_id = $1`,
		policyID,
	).Scan(&eventID)

	if err != nil {
		t.Fatalf("failed to retrieve event ID: %v", err)
	}

	if err := repo.MarkProcessed(ctx, eventID); err != nil {
		t.Fatalf("MarkProcessed() error = %v", err)
	}

	var status string
	var processedAt *time.Time

	err = pool.QueryRow(
		ctx,
		`
		SELECT status, processed_at
		FROM outbox_events
		WHERE id = $1
		`,
		eventID,
	).Scan(&status, &processedAt)

	if err != nil {
		t.Fatalf("failed to retrieve processed event: %v", err)
	}

	if status != string(StatusProcessed) {
		t.Errorf("status = %s, want processed", status)
	}

	if processedAt == nil {
		t.Fatal("processed_at is nil, want timestamp")
	}
}

func TestOutboxRepository_MarkFailed(t *testing.T) {
	repo, pool := setupOutboxRepository(t)
	policyID := setupOutboxTestPolicy(t, pool)

	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatalf("Begin() error = %v", err)
	}

	event := validOutboxEvent(policyID, 1)

	if err := repo.InsertTx(ctx, tx, event); err != nil {
		_ = tx.Rollback(ctx)
		t.Fatalf("InsertTx() error = %v", err)
	}

	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("Commit() error = %v", err)
	}

	var eventID int64

	err = pool.QueryRow(
		ctx,
		`SELECT id FROM outbox_events WHERE policy_id = $1`,
		policyID,
	).Scan(&eventID)

	if err != nil {
		t.Fatalf("failed to retrieve event ID: %v", err)
	}

	publishErr := errors.New("redis connection timeout")
	retryAfter := time.Hour
	before := time.Now()

	if err := repo.MarkFailed(ctx, eventID, publishErr, retryAfter); err != nil {
		t.Fatalf("MarkFailed() error = %v", err)
	}

	var (
		status      string
		attempts    int
		availableAt time.Time
		lastError   *string
	)

	err = pool.QueryRow(
		ctx,
		`
		SELECT status, attempts, available_at, last_error
		FROM outbox_events
		WHERE id = $1
		`,
		eventID,
	).Scan(&status, &attempts, &availableAt, &lastError)

	if err != nil {
		t.Fatalf("failed to retrieve failed event: %v", err)
	}

	if status != string(StatusPending) {
		t.Errorf("status = %s, want pending", status)
	}

	if attempts != 1 {
		t.Errorf("attempts = %d, want 1", attempts)
	}

	if lastError == nil || *lastError != publishErr.Error() {
		t.Errorf("last_error = %v, want %q", lastError, publishErr.Error())
	}

	if !availableAt.After(before) {
		t.Errorf("available_at = %v, want future retry time", availableAt)
	}
}
