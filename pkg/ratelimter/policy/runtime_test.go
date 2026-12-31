package policy

import (
	"testing"

	"github.com/diva-21/throttle-engine/pkg/ratelimter/tokenbucket"
)

func TestToRuntimePolicy(t *testing.T) {
	tests := []struct {
		name       string
		policy     *Policy
		wantActive bool
		wantErr    bool
	}{
		{
			name: "active policy",
			policy: &Policy{
				ID:               1,
				Capacity:         tokenbucket.TokenUnits(10_000_000),
				RefillTokens:     tokenbucket.TokenUnits(1_000_000),
				RefillIntervalUs: 60_000_000,
				Cost:             tokenbucket.TokenUnits(1_000_000),
				Status:           StatusActive,
				Version:          1,
			},
			wantActive: true,
		},
		{
			name: "inactive policy",
			policy: &Policy{
				ID:               2,
				Capacity:         tokenbucket.TokenUnits(10_000_000),
				RefillTokens:     tokenbucket.TokenUnits(1_000_000),
				RefillIntervalUs: 60_000_000,
				Cost:             tokenbucket.TokenUnits(1_000_000),
				Status:           StatusInactive,
				Version:          2,
			},
			wantActive: false,
		},
		{
			name: "invalid policy",
			policy: &Policy{
				ID:               3,
				Capacity:         0,
				RefillTokens:     tokenbucket.TokenUnits(1_000_000),
				RefillIntervalUs: 60_000_000,
				Cost:             tokenbucket.TokenUnits(1_000_000),
				Status:           StatusActive,
				Version:          1,
			},
			wantErr: true,
		},
		{
			name:    "nil policy",
			policy:  nil,
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ToRuntimePolicy(tt.policy)

			if (err != nil) != tt.wantErr {
				t.Fatalf("ToRuntimePolicy() error = %v, wantErr = %v", err, tt.wantErr)
			}

			if tt.wantErr {
				return
			}

			if got.Active != tt.wantActive {
				t.Errorf("Active = %v, want %v", got.Active, tt.wantActive)
			}

			if got.Version != tt.policy.Version {
				t.Errorf("Version = %d, want %d", got.Version, tt.policy.Version)
			}

			if got.Capacity != int64(tt.policy.Capacity) {
				t.Errorf("Capacity = %d, want %d", got.Capacity, tt.policy.Capacity)
			}

			if got.RefillTokens != int64(tt.policy.RefillTokens) {
				t.Errorf("RefillTokens = %d, want %d", got.RefillTokens, tt.policy.RefillTokens)
			}

			if got.RefillIntervalUs != tt.policy.RefillIntervalUs {
				t.Errorf("RefillIntervalUs = %d, want %d", got.RefillIntervalUs, tt.policy.RefillIntervalUs)
			}

			if got.Cost != int64(tt.policy.Cost) {
				t.Errorf("Cost = %d, want %d", got.Cost, tt.policy.Cost)
			}
		})
	}
}
