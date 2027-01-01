package policy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/outbox"
	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
	"github.com/diva-21/throttle-engine/pkg/redisbucket"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/joho/godotenv"
)

func setupTestRepository(t *testing.T) (*PGStore, *Repository) {
	t.Helper()

	// load .env from project root when available.
	if _, err := os.Stat("../../../.env"); err == nil {
		if err := godotenv.Load("../../../.env"); err != nil {
			t.Fatalf("load .env: %v", err)
		}
	}

	required := []string{
		"POSTGRES_USER",
		"POSTGRES_PASSWORD",
		"POSTGRES_PORT",
		"POSTGRES_DB",
	}

	for _, key := range required {
		if os.Getenv(key) == "" {
			t.Fatalf("required environment variable %s is missing", key)
		}
	}

	// construct PostgreSQL URL safely.
	u := url.URL{
		Scheme: "postgres",
		User: url.UserPassword(
			os.Getenv("POSTGRES_USER"),
			os.Getenv("POSTGRES_PASSWORD"),
		),
		Host: net.JoinHostPort(
			"localhost",
			os.Getenv("POSTGRES_PORT"),
		),
		Path: "/" + os.Getenv("POSTGRES_DB"),
	}

	query := u.Query()
	query.Set("sslmode", "disable")
	u.RawQuery = query.Encode()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	store, err := InitConnectionDB(ctx, u.String())
	if err != nil {
		t.Fatalf("initialize PostgreSQL: %v", err)
	}

	t.Cleanup(store.CloseDB)

	repo, err := NewRepository(store)
	if err != nil {
		t.Fatalf("initialize repository: %v", err)
	}

	return store, repo
}

func newTestPolicy() Policy {
	return Policy{
		IdentityKey:      fmt.Sprintf("test-user-%d", time.Now().UnixNano()),
		Method:           "GET",
		Route:            "/api/orders",
		Capacity:         10 * tokenbucket.TokenScale,
		RefillTokens:     2 * tokenbucket.TokenScale,
		RefillIntervalUs: 60_000_000,
		Cost:             tokenbucket.TokenScale,
	}
}

func createTestPolicy(
	t *testing.T,
	store *PGStore,
	repo *Repository,
) *Policy {
	t.Helper()

	p, err := repo.Create(context.Background(), newTestPolicy())
	if err != nil {
		t.Fatalf("create test policy: %v", err)
	}

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		pool := store.Pool()

		_, err := pool.Exec(
			ctx,
			`DELETE FROM outbox_events WHERE policy_id = $1`,
			p.ID,
		)
		if err != nil {
			t.Errorf("cleanup outbox events: %v", err)
			return
		}

		_, err = pool.Exec(
			ctx,
			`DELETE FROM rate_limit_policies WHERE id = $1`,
			p.ID,
		)
		if err != nil {
			t.Errorf("cleanup policy: %v", err)
		}
	})

	return p
}

// this checks that the expected event exists and verifies its payload
func assertOutboxEvent(
	t *testing.T,
	store *PGStore,
	policyID int64,
	expectedType string,
	expectedVersion int64,
	expectedActive bool,
) {
	t.Helper()

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	var (
		eventType string
		version   int64
		payload   []byte
	)

	err := store.Pool().QueryRow(
		ctx,
		`
        SELECT event_type, policy_version, payload
        FROM outbox_events
        WHERE policy_id = $1
          AND event_type = $2
          AND policy_version = $3
        `,
		policyID,
		expectedType,
		expectedVersion,
	).Scan(&eventType, &version, &payload)

	if err != nil {
		t.Fatalf("query outbox event: %v", err)
	}

	if eventType != expectedType {
		t.Errorf("expected event type %q, got %q", expectedType, eventType)
	}

	if version != expectedVersion {
		t.Errorf("expected event version %d, got %d", expectedVersion, version)
	}

	var snapshot outbox.PolicySnapshot
	if err := json.Unmarshal(payload, &snapshot); err != nil {
		t.Fatalf("unmarshal outbox payload: %v", err)
	}

	runtimePolicy := snapshot.RuntimePolicy
	if snapshot.IdentityKey == "" {
		t.Error("expected identity key in outbox payload")
	}

	if snapshot.Method == "" {
		t.Error("expected HTTP method in outbox payload")
	}

	if snapshot.Route == "" {
		t.Error("expected route in outbox payload")
	}

	if runtimePolicy.Version != expectedVersion {
		t.Errorf(
			"expected payload version %d, got %d",
			expectedVersion,
			runtimePolicy.Version,
		)
	}

	if runtimePolicy.Active != expectedActive {
		t.Errorf(
			"expected payload Active=%t, got %t",
			expectedActive,
			runtimePolicy.Active,
		)
	}
}

func TestRepository_CreateWritesOutboxEvent(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	var count int
	err := store.Pool().QueryRow(
		ctx,
		`SELECT COUNT(*) FROM outbox_events WHERE policy_id = $1`,
		created.ID,
	).Scan(&count)
	if err != nil {
		t.Fatalf("count outbox events: %v", err)
	}

	if count != 1 {
		t.Fatalf("expected 1 outbox event, got %d", count)
	}

	assertOutboxEvent(
		t,
		store,
		created.ID,
		"policy.created",
		1,
		true,
	)
}

func TestRepository_UpdateWritesOutboxEvent(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	updatedInput := *created
	updatedInput.Capacity = 20 * tokenbucket.TokenScale
	updatedInput.RefillTokens = 5 * tokenbucket.TokenScale

	updated, err := repo.Update(context.Background(), updatedInput)
	if err != nil {
		t.Fatalf("update policy: %v", err)
	}

	assertOutboxEvent(
		t,
		store,
		created.ID,
		"policy.updated",
		updated.Version,
		true,
	)
}

func TestRepository_DeactivateWritesOutboxEvent(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	deactivated, err := repo.Deactivate(
		context.Background(),
		created.ID,
		created.Version,
	)
	if err != nil {
		t.Fatalf("deactivate policy: %v", err)
	}

	assertOutboxEvent(
		t,
		store,
		created.ID,
		"policy.deactivated",
		deactivated.Version,
		false,
	)
}

func TestRepository_UpdateRollsBackWhenOutboxInsertFails(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	// Pre-insert an event for version 2.
	// The repository's Update() will attempt to insert another
	// event with the same policy_id and policy_version.
	conflictingPayload, err := json.Marshal(outbox.PolicySnapshot{
		IdentityKey: created.IdentityKey,
		Method:      created.Method,
		Route:       created.Route,
		RuntimePolicy: redisbucket.RuntimePolicy{
			Capacity:         int64(20 * tokenbucket.TokenScale),
			RefillTokens:     int64(5 * tokenbucket.TokenScale),
			RefillIntervalUs: 30_000_000,
			Cost:             int64(tokenbucket.TokenScale),
			Version:          2,
			Active:           true,
		},
	})
	if err != nil {
		t.Fatalf("marshal conflicting payload: %v", err)
	}

	ctx, cancel := context.WithTimeout(
		context.Background(),
		5*time.Second,
	)
	defer cancel()

	_, err = store.Pool().Exec(
		ctx,
		`
        INSERT INTO outbox_events (
            policy_id,
            event_type,
            policy_version,
            payload
        )
        VALUES ($1, 'policy.updated', 2, $2::jsonb)
        `,
		created.ID,
		string(conflictingPayload),
	)
	if err != nil {
		t.Fatalf("insert conflicting outbox event: %v", err)
	}

	// Attempt an update. Its policy UPDATE should happen inside
	// the transaction, but its outbox INSERT should fail.
	updateInput := *created
	updateInput.Capacity = 20 * tokenbucket.TokenScale
	updateInput.RefillTokens = 5 * tokenbucket.TokenScale

	_, err = repo.Update(context.Background(), updateInput)
	if err == nil {
		t.Fatal("expected update to fail because outbox insertion violates unique constraint")
	}

	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		t.Fatalf("expected PostgreSQL error, got %T: %v", err, err)
	}

	if pgErr.Code != "23505" {
		t.Fatalf("expected unique violation 23505, got %s", pgErr.Code)
	}

	if pgErr.ConstraintName != "uq_outbox_policy_version" {
		t.Fatalf(
			"expected constraint uq_outbox_policy_version, got %s",
			pgErr.ConstraintName,
		)
	}

	// Verify that the policy update was rolled back.
	persisted, err := repo.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("get policy after failed update: %v", err)
	}

	if persisted.Version != created.Version {
		t.Errorf(
			"expected policy version to remain %d, got %d",
			created.Version,
			persisted.Version,
		)
	}

	if persisted.Capacity != created.Capacity {
		t.Errorf(
			"expected capacity to remain %d, got %d",
			created.Capacity,
			persisted.Capacity,
		)
	}

	if persisted.RefillTokens != created.RefillTokens {
		t.Errorf(
			"expected refill tokens to remain %d, got %d",
			created.RefillTokens,
			persisted.RefillTokens,
		)
	}
}
func TestRepository_Create(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	if created.ID <= 0 {
		t.Fatal("expected generated policy ID")
	}

	if created.Status != StatusActive {
		t.Errorf("expected active status, got %s", created.Status)
	}

	if created.Version != 1 {
		t.Errorf("expected version 1, got %d", created.Version)
	}

	if created.Capacity != 10*tokenbucket.TokenScale {
		t.Errorf("unexpected capacity: %d", created.Capacity)
	}

	if created.CreatedAt.IsZero() || created.UpdatedAt.IsZero() {
		t.Error("expected timestamps to be populated")
	}
}

func TestRepository_CreateDuplicate(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	duplicate := *created

	_, err := repo.Create(context.Background(), duplicate)

	if !errors.Is(err, ErrPolicyAlreadyExists) {
		t.Fatalf("expected ErrPolicyAlreadyExists, got %v", err)
	}
}

func TestRepository_GetByID(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	got, err := repo.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatalf("GetByID failed: %v", err)
	}

	if got.ID != created.ID {
		t.Errorf("ID mismatch: got %d, want %d", got.ID, created.ID)
	}

	if got.IdentityKey != created.IdentityKey {
		t.Error("identity key mismatch")
	}

	if got.Version != created.Version {
		t.Error("version mismatch")
	}
}

func TestRepository_Update(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	updatedInput := *created
	updatedInput.Capacity = 20 * tokenbucket.TokenScale
	updatedInput.RefillTokens = 5 * tokenbucket.TokenScale
	updatedInput.RefillIntervalUs = 30_000_000

	updated, err := repo.Update(context.Background(), updatedInput)
	if err != nil {
		t.Fatalf("Update failed: %v", err)
	}

	if updated.Capacity != updatedInput.Capacity {
		t.Error("capacity mismatch")
	}

	if updated.RefillTokens != updatedInput.RefillTokens {
		t.Error("refill tokens mismatch")
	}

	if updated.Version != created.Version+1 {
		t.Errorf(
			"expected version %d, got %d",
			created.Version+1,
			updated.Version,
		)
	}

	// verify committed values are persisted.
	fetched, err := repo.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatal(err)
	}

	if fetched.Capacity != updated.Capacity ||
		fetched.Version != updated.Version {
		t.Error("updated values were not persisted")
	}
}

func TestRepository_UpdateStaleVersion(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	stale := *created

	current := *created
	current.Capacity = 20 * tokenbucket.TokenScale

	if _, err := repo.Update(context.Background(), current); err != nil {
		t.Fatal(err)
	}

	stale.Capacity = 50 * tokenbucket.TokenScale

	_, err := repo.Update(context.Background(), stale)

	if !errors.Is(err, ErrPolicyVersionConflict) {
		t.Fatalf("expected ErrPolicyVersionConflict, got %v", err)
	}
}

// concurrent cases
func TestRepository_ConcurrentUpdateSameVersion(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	start := make(chan struct{})
	results := make(chan error, 2)

	var wg sync.WaitGroup

	for i := 0; i < 2; i++ {
		wg.Add(1)

		go func(capacity tokenbucket.TokenUnits) {
			defer wg.Done()

			<-start

			update := *created
			update.Capacity = capacity

			_, err := repo.Update(context.Background(), update)
			results <- err
		}(tokenbucket.TokenUnits(20+i) * tokenbucket.TokenScale)
	}

	close(start)

	wg.Wait()
	close(results)

	successCount := 0
	conflictCount := 0

	for err := range results {
		switch {
		case err == nil:
			successCount++

		case errors.Is(err, ErrPolicyVersionConflict):
			conflictCount++

		default:
			t.Errorf("unexpected update error: %v", err)
		}
	}

	if successCount != 1 {
		t.Errorf("expected 1 successful update, got %d", successCount)
	}

	if conflictCount != 1 {
		t.Errorf("expected 1 version conflict, got %d", conflictCount)
	}

	final, err := repo.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatal(err)
	}

	if final.Version != 2 {
		t.Errorf("expected final version 2, got %d", final.Version)
	}
}

func TestRepository_Deactivate(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	deactivated, err := repo.Deactivate(
		context.Background(),
		created.ID,
		created.Version,
	)
	if err != nil {
		t.Fatalf("Deactivate failed: %v", err)
	}

	if deactivated.Status != StatusInactive {
		t.Errorf("expected inactive status, got %s", deactivated.Status)
	}

	if deactivated.Version != created.Version+1 {
		t.Errorf(
			"expected version %d, got %d",
			created.Version+1,
			deactivated.Version,
		)
	}
}

func TestRepository_DeactivateAlreadyInactive(t *testing.T) {
	store, repo := setupTestRepository(t)

	created := createTestPolicy(t, store, repo)

	deactivated, err := repo.Deactivate(
		context.Background(),
		created.ID,
		created.Version,
	)
	if err != nil {
		t.Fatal(err)
	}

	_, err = repo.Deactivate(
		context.Background(),
		deactivated.ID,
		deactivated.Version,
	)

	if !errors.Is(err, ErrPolicyInactive) {
		t.Fatalf("expected ErrPolicyInactive, got %v", err)
	}
}
