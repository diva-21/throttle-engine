package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	DefaultListLimit = 100
	MaxListLimit     = 500
)

var (
	ErrInvalidEvent  = errors.New("invalid outbox event")
	ErrEventNotFound = errors.New("outbox event not found")
)

type Repository struct {
	pool *pgxpool.Pool
}

func NewRepository(pool *pgxpool.Pool) (*Repository, error) {
	if pool == nil {
		return nil, errors.New("database pool cannot be nil")
	}

	return &Repository{pool: pool}, nil
}

func (r *Repository) InsertTx(
	ctx context.Context,
	tx pgx.Tx,
	event *OutboxEvent) error {

	if tx == nil {
		return errors.New("transaction cannot be empty")
	}

	if event == nil {
		return fmt.Errorf("%w: event cannot be nil", ErrInvalidEvent)
	}

	if event.PolicyID <= 0 {
		return fmt.Errorf("%w: invalid policy ID", ErrInvalidEvent)
	}

	if event.PolicyVersion <= 0 {
		return fmt.Errorf("%w: invalid policy version", ErrInvalidEvent)
	}

	if !(event.EventType == EventPolicyCreated ||
		event.EventType == EventPolicyUpdated ||
		event.EventType == EventPolicyDeactivated) {
		return fmt.Errorf("%w: unsupported event type", ErrInvalidEvent)
	}

	if event.Payload.IdentityKey == "" {
		return fmt.Errorf("%w: identity key cannot be empty", ErrInvalidEvent)
	}

	if event.Payload.Method == "" {
		return fmt.Errorf("%w: method cannot be empty", ErrInvalidEvent)
	}

	if event.Payload.Route == "" {
		return fmt.Errorf("%w: route cannot be empty", ErrInvalidEvent)
	}

	if err := event.Payload.RuntimePolicy.Validate(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEvent, err)
	}

	if event.PolicyVersion != event.Payload.RuntimePolicy.Version {
		return fmt.Errorf(
			"%w: payload version does not match event version",
			ErrInvalidEvent,
		)
	}

	payload, err := json.Marshal(event.Payload)
	if err != nil {
		return fmt.Errorf("marshal outbox payload: %w", err)
	}

	_, err = tx.Exec(
		ctx,
		`
		INSERT INTO outbox_events (
			policy_id,
			event_type,
			policy_version,
			payload
		)
		VALUES ($1, $2, $3, $4)

		`,
		event.PolicyID,
		event.EventType,
		event.PolicyVersion,
		payload,
	)

	if err != nil {
		return fmt.Errorf("insert outbox event: %w", err)
	}

	return nil
}

// worker will use this method to retrive events which are ready for processing
func (r *Repository) ListPending(
	ctx context.Context,
	limit int,
) ([]OutboxEvent, error) {
	if limit < 0 {
		return nil, errors.New("limit cannot be negative")
	}

	if limit == 0 {
		limit = DefaultListLimit
	}

	if limit > MaxListLimit {
		limit = MaxListLimit
	}

	rows, err := r.pool.Query(
		ctx,
		`
		SELECT
			id,
			policy_id,
			event_type,
			policy_version,
			payload,
			status,
			attempts,
			available_at,
			processed_at,
			last_error,
			created_at
		FROM outbox_events
		WHERE status = 'pending'
		  AND available_at <= NOW()
		ORDER BY available_at ASC, id ASC
		LIMIT $1
		`,
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("list pending outbox events: %w", err)
	}
	defer rows.Close()

	var events []OutboxEvent

	for rows.Next() {
		var event OutboxEvent
		var payload []byte

		err := rows.Scan(
			&event.ID,
			&event.PolicyID,
			&event.EventType,
			&event.PolicyVersion,
			&payload,
			&event.Status,
			&event.Attempts,
			&event.AvailableAt,
			&event.ProcessedAt,
			&event.LastError,
			&event.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("scan outbox event: %w", err)
		}

		if err := json.Unmarshal(payload, &event.Payload); err != nil {
			return nil, fmt.Errorf(
				"decode outbox event %d payload: %w",
				event.ID,
				err,
			)
		}

		events = append(events, event)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate outbox events: %w", err)
	}

	return events, nil
}

// worker uses this method after successful redis publication
func (r *Repository) MarkProcessed(
	ctx context.Context,
	eventID int64,
) error {
	if eventID <= 0 {
		return errors.New("invalid event ID")
	}

	tag, err := r.pool.Exec(
		ctx,
		`
		UPDATE outbox_events
		SET
			status = 'processed',
			processed_at = NOW(),
			last_error = NULL
		WHERE id = $1
		  AND status = 'pending'
		`,
		eventID,
	)

	if err != nil {
		return fmt.Errorf("mark outbox event processed: %w", err)
	}

	if tag.RowsAffected() == 0 {
		return ErrEventNotFound
	}

	return nil
}

// worker uses this method when redis publication fails

func (r *Repository) MarkFailed(
	ctx context.Context,
	eventID int64,
	publishErr error,
	retryAfter time.Duration,
) error {
	if eventID <= 0 {
		return errors.New("invalid event ID")
	}

	if publishErr == nil {
		return errors.New("publish error cannot be nil")
	}

	if retryAfter < 0 {
		return errors.New("retry duration cannot be negative")
	}

	tag, err := r.pool.Exec(
		ctx,
		`
		UPDATE outbox_events
		SET
			attempts = attempts + 1,
			available_at = NOW() + $2::INTERVAL,
			last_error = $3
		WHERE id = $1
		  AND status = 'pending'
		`,
		eventID,
		retryAfter.String(),
		publishErr.Error(),
	)

	if err != nil {
		return fmt.Errorf("record outbox failure: %w", err)
	}

	if tag.RowsAffected() == 0 {
		return ErrEventNotFound
	}

	return nil
}
