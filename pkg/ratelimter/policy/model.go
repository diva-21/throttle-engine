package policy

import (
	"time"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
)

type Status string

const (
	StatusActive   Status = "active"
	StatusInactive Status = "inactive"
)

type Policy struct {
	ID               int64
	IdentityKey      string
	Method           string
	Route            string
	Capacity         tokenbucket.TokenUnits
	RefillTokens     tokenbucket.TokenUnits
	RefillIntervalUs int64
	Cost             tokenbucket.TokenUnits
	Status           Status
	Version          int64
	CreatedAt        time.Time
	UpdatedAt        time.Time
}
