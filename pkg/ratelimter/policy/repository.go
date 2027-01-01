package policy

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/outbox"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool   *pgxpool.Pool
	outbox *outbox.Repository
}

const (
	DefaultListLimit = 100
	MaxListLimit     = 500
)

var (
	ErrPolicyAlreadyExists   = errors.New("rate limit policy already exists")
	ErrPolicyNotFound        = errors.New("rate limit policy not found")
	ErrPolicyVersionConflict = errors.New("rate limit policy version conflict")
	ErrPolicyInactive        = errors.New("rate limit policy is inactive")
)

func NewRepository(store *PGStore) (*Repository, error) {
	if store == nil || store.Pool() == nil {
		return nil, fmt.Errorf("database store or connection pool cannot be nil")
	}

	outboxRepo, err := outbox.NewRepository(store.Pool())
	if err != nil {
		return nil, fmt.Errorf("initialize outbox repository: %w", err)
	}

	return &Repository{
		pool:   store.Pool(),
		outbox: outboxRepo,
	}, nil
}

// OUTBOX PATTERN CHANGES FOR THE BELOW METHODS
// BEGIN
//     Modify rate_limit_policies
//     Convert Policy -> RuntimePolicy
//     INSERT outbox_events
// COMMIT

func validatePolicyConfig(p Policy) error {
	if p.Capacity <= 0 {
		return errors.New("capacity must be greater than zero")
	}

	if p.RefillTokens <= 0 {
		return errors.New("refill tokens must be greater than zero")
	}

	if p.RefillIntervalUs <= 0 {
		return errors.New("refill interval must be greater than zero")
	}

	if p.Cost <= 0 || p.Cost > p.Capacity {
		return errors.New("cost must be greater than zero and cannot exceed capacity")
	}

	return nil
}

// create: creates a new rate limit policy
func (r *Repository) Create(
	ctx context.Context,
	p Policy,
) (*Policy, error) {

	if err := validatePolicyConfig(p); err != nil {
		return nil, err
	}

	// create a txn for both : policy write in rate limit policy table & write outbox event

	txn, err := r.pool.Begin(ctx)

	if err != nil {
		return nil, fmt.Errorf("begin policy creation transaction: %w", err)
	}

	defer func() {
		rollbackCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		_ = txn.Rollback(rollbackCtx)
	}()

	query := `
		INSERT INTO rate_limit_policies (
			identity_key,
			method,
			route,
			capacity,
			refill_tokens,
			refill_interval_us,
			cost
		)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		RETURNING
			id,
			identity_key,
			method,
			route,
			capacity,
			refill_tokens,
			refill_interval_us,
			cost,
			status,
			version,
			created_at,
			updated_at
	`

	created := &Policy{}

	err = txn.QueryRow(
		ctx,
		query,
		p.IdentityKey,
		p.Method,
		p.Route,
		p.Capacity,
		p.RefillTokens,
		p.RefillIntervalUs,
		p.Cost,
	).Scan(
		&created.ID,
		&created.IdentityKey,
		&created.Method,
		&created.Route,
		&created.Capacity,
		&created.RefillTokens,
		&created.RefillIntervalUs,
		&created.Cost,
		&created.Status,
		&created.Version,
		&created.CreatedAt,
		&created.UpdatedAt,
	)

	if err != nil {
		var pgErr *pgconn.PgError

		if errors.As(err, &pgErr) &&
			pgErr.Code == "23505" &&
			pgErr.ConstraintName == "uq_rate_limit_policy" {
			return nil, ErrPolicyAlreadyExists
		}

		return nil, fmt.Errorf("create rate limit policy: %w", err)
	}

	// convert policy into its runtime type
	runtimePolicy, err := ToRuntimePolicy(created)
	if err != nil {
		return nil, fmt.Errorf("convert created policy: %w", err)
	}

	// create outbox event with the above values
	event := &outbox.OutboxEvent{
		PolicyID:      created.ID,
		PolicyVersion: created.Version,
		EventType:     outbox.EventPolicyCreated,
		Payload: outbox.PolicySnapshot{
			IdentityKey:   created.IdentityKey,
			Method:        created.Method,
			Route:         created.Route,
			RuntimePolicy: runtimePolicy,
		},
	}

	// outbox event before commit
	if err := r.outbox.InsertTx(ctx, txn, event); err != nil {
		return nil, fmt.Errorf("insert policy creation outbox event: %w", err)
	}

	if err := txn.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit policy creation transaction: %w", err)
	}

	return created, nil
}

// getByID retrieves a policy by id
func (r *Repository) GetByID(
	ctx context.Context,
	id int64,
) (*Policy, error) {

	if id <= 0 {
		return nil, fmt.Errorf("invalid policy ID: %d", id)
	}
	query := `
		SELECT
			id,
			identity_key,
			method,
			route,
			capacity,
			refill_tokens,
			refill_interval_us,
			cost,
			status,
			version,
			created_at,
			updated_at
		FROM rate_limit_policies
		WHERE id = $1
	`

	p := &Policy{}

	err := r.pool.QueryRow(ctx, query, id).Scan(
		&p.ID,
		&p.IdentityKey,
		&p.Method,
		&p.Route,
		&p.Capacity,
		&p.RefillTokens,
		&p.RefillIntervalUs,
		&p.Cost,
		&p.Status,
		&p.Version,
		&p.CreatedAt,
		&p.UpdatedAt,
	)

	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrPolicyNotFound
		}

		return nil, fmt.Errorf("get rate limit policy: %w", err)
	}

	return p, nil
}

// update:  modifies an existing policy .
func (r *Repository) Update(
	ctx context.Context,
	p Policy,
) (*Policy, error) {

	if err := validatePolicyConfig(p); err != nil {
		return nil, err
	}

	if p.ID <= 0 {
		return nil, fmt.Errorf("invalid policy ID: %d", p.ID)
	}

	if p.Version <= 0 {
		return nil, fmt.Errorf("invalid policy version: %d", p.Version)
	}

	// BEGIN -> SELECT ... FOR UPDATE -> Check version -> Check status -> UPDATE policy -> COMMIT
	tx, err := r.pool.Begin(ctx)

	if err != nil {
		return nil, fmt.Errorf("begin policy update transaction: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		_ = tx.Rollback(rollbackCtx)
	}()

	// lock the row and get existing values.
	var currentVersion int64
	var status Status

	err = tx.QueryRow(
		ctx,
		`
			SELECT version, status
			FROM rate_limit_policies
			WHERE id=$1
			FOR UPDATE
		`,
		p.ID,
	).Scan(&currentVersion, &status)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPolicyNotFound
	}

	// query failed
	if err != nil {
		return nil, fmt.Errorf("retrieve policy for update: %w", err)
	}

	// validating expected version
	if currentVersion != p.Version {
		return nil, ErrPolicyVersionConflict
	}

	// checking if policy is mismatched
	if status == StatusInactive {
		return nil, ErrPolicyInactive
	}

	// then update it & commit it
	query := `
			UPDATE rate_limit_policies
			SET
				capacity = $1,
				refill_tokens = $2,
				refill_interval_us = $3,
				cost = $4,
				version = version + 1,
				updated_at = NOW()
			WHERE id = $5
			RETURNING
				id,
				identity_key,
				method,
				route,
				capacity,
				refill_tokens,
				refill_interval_us,
				cost,
				status,
				version,
				created_at,
				updated_at
		`

	updated := &Policy{}

	err = tx.QueryRow(
		ctx,
		query,
		p.Capacity,
		p.RefillTokens,
		p.RefillIntervalUs,
		p.Cost,
		p.ID,
	).Scan(
		&updated.ID,
		&updated.IdentityKey,
		&updated.Method,
		&updated.Route,
		&updated.Capacity,
		&updated.RefillTokens,
		&updated.RefillIntervalUs,
		&updated.Cost,
		&updated.Status,
		&updated.Version,
		&updated.CreatedAt,
		&updated.UpdatedAt,
	)

	if err != nil {
		return nil, fmt.Errorf("update rate limit policy: %w", err)
	}

	// convert policy into its runtime type
	runtimePolicy, err := ToRuntimePolicy(updated)
	if err != nil {
		return nil, fmt.Errorf("convert created policy: %w", err)
	}

	// create outbox event with the above values
	event := &outbox.OutboxEvent{
		PolicyID:      updated.ID,
		PolicyVersion: updated.Version,
		EventType:     outbox.EventPolicyUpdated,
		Payload: outbox.PolicySnapshot{
			IdentityKey:   updated.IdentityKey,
			Method:        updated.Method,
			Route:         updated.Route,
			RuntimePolicy: runtimePolicy,
		},
	}

	// outbox event before commit
	if err := r.outbox.InsertTx(ctx, tx, event); err != nil {
		return nil, fmt.Errorf("insert policy update outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit policy update transaction: %w", err)
	}

	return updated, nil
}

// deactivate : makes a policy as inactive.
func (r *Repository) Deactivate(
	ctx context.Context,
	id int64,
	expectedVersion int64,
) (*Policy, error) {

	if id <= 0 {
		return nil, fmt.Errorf("invalid policy ID: %d", id)
	}

	if expectedVersion <= 0 {
		return nil, fmt.Errorf("invalid expected version: %d", expectedVersion)
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin policy deactivation transaction: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)
		defer cancel()

		_ = tx.Rollback(rollbackCtx)
	}()

	// lock the row and get existing values.
	var currentVersion int64
	var status Status

	err = tx.QueryRow(
		ctx,
		`
			SELECT version, status
			FROM rate_limit_policies
			WHERE id = $1
			FOR UPDATE
		`,
		id,
	).Scan(&currentVersion, &status)

	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPolicyNotFound
	}
	// query failed
	if err != nil {
		return nil, fmt.Errorf("retrieve policy for deactivation: %w", err)
	}

	// validating expected version
	if currentVersion != expectedVersion {
		return nil, ErrPolicyVersionConflict
	}

	// checking if policy is mismatched
	if status == StatusInactive {
		return nil, ErrPolicyInactive
	}

	// then deactivate it & commit it
	query := `
		UPDATE rate_limit_policies
		SET
			status = 'inactive',
			version = version + 1,
			updated_at = NOW()
		WHERE id = $1
		RETURNING
			id,
			identity_key,
			method,
			route,
			capacity,
			refill_tokens,
			refill_interval_us,
			cost,
			status,
			version,
			created_at,
			updated_at
	`

	deactivated := &Policy{}

	err = tx.QueryRow(
		ctx,
		query,
		id,
	).Scan(
		&deactivated.ID,
		&deactivated.IdentityKey,
		&deactivated.Method,
		&deactivated.Route,
		&deactivated.Capacity,
		&deactivated.RefillTokens,
		&deactivated.RefillIntervalUs,
		&deactivated.Cost,
		&deactivated.Status,
		&deactivated.Version,
		&deactivated.CreatedAt,
		&deactivated.UpdatedAt,
	)

	if err != nil {
		return nil, fmt.Errorf("deactivate rate limit policy: %w", err)
	}

	// convert policy into its runtime type
	runtimePolicy, err := ToRuntimePolicy(deactivated)
	if err != nil {
		return nil, fmt.Errorf("convert created policy: %w", err)
	}

	// create outbox event with the above values
	event := &outbox.OutboxEvent{
		PolicyID:      deactivated.ID,
		PolicyVersion: deactivated.Version,
		EventType:     outbox.EventPolicyDeactivated,
		Payload: outbox.PolicySnapshot{
			IdentityKey:   deactivated.IdentityKey,
			Method:        deactivated.Method,
			Route:         deactivated.Route,
			RuntimePolicy: runtimePolicy,
		},
	}

	// outbox event before commit
	if err := r.outbox.InsertTx(ctx, tx, event); err != nil {
		return nil, fmt.Errorf("insert policy deactivation outbox event: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit policy deactivation transaction: %w", err)
	}

	return deactivated, nil
}

// list : all policies ordered by ID with limit & offset
// bounded in-memory
func (r *Repository) List(
	ctx context.Context,
	limit int,
	offset int,
) ([]Policy, error) {

	// validate pagination parameters.
	if limit <= 0 {
		limit = DefaultListLimit
	}

	if limit > MaxListLimit {
		limit = MaxListLimit
	}

	if offset < 0 {
		return nil, fmt.Errorf("offset cannot be negative")
	}

	query := `
        SELECT
            id,
            identity_key,
            method,
            route,
            capacity,
            refill_tokens,
            refill_interval_us,
            cost,
            status,
            version,
            created_at,
            updated_at
        FROM rate_limit_policies
        ORDER BY id
        LIMIT $1
        OFFSET $2
    `

	rows, err := r.pool.Query(ctx, query, limit, offset)
	if err != nil {
		return nil, fmt.Errorf("list rate limit policies: %w", err)
	}
	defer rows.Close()

	policies := make([]Policy, 0, limit)

	for rows.Next() {
		var p Policy

		err := rows.Scan(
			&p.ID,
			&p.IdentityKey,
			&p.Method,
			&p.Route,
			&p.Capacity,
			&p.RefillTokens,
			&p.RefillIntervalUs,
			&p.Cost,
			&p.Status,
			&p.Version,
			&p.CreatedAt,
			&p.UpdatedAt,
		)

		if err != nil {
			return nil, fmt.Errorf("scan rate limit policy: %w", err)
		}

		policies = append(policies, p)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate rate limit policies: %w", err)
	}

	return policies, nil
}
