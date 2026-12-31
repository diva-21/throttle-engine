package policy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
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

		_, err := store.Pool().Exec(
			ctx,
			"DELETE FROM rate_limit_policies WHERE id = $1",
			p.ID,
		)
		if err != nil {
			t.Errorf("cleanup policy %d: %v", p.ID, err)
		}
	})

	return p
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
