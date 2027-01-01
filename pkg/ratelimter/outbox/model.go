package outbox

import (
	"time"

	"github.com/diva-21/throttle-engine/pkg/redisbucket"
)

type EventType string

type EventStatus string

const (
	EventPolicyCreated     EventType = "policy.created"
	EventPolicyUpdated     EventType = "policy.updated"
	EventPolicyDeactivated EventType = "policy.deactivated"
)

const (
	StatusPending   EventStatus = "pending"
	StatusProcessed EventStatus = "processed"
)

type PolicySnapshot struct {
	IdentityKey string
	Method      string
	Route       string

	RuntimePolicy redisbucket.RuntimePolicy
}

type OutboxEvent struct {
	ID            int64
	PolicyID      int64
	EventType     EventType
	PolicyVersion int64

	Payload PolicySnapshot

	Status      EventStatus
	Attempts    int
	AvailableAt time.Time
	ProcessedAt *time.Time
	LastError   *string

	CreatedAt time.Time
}
