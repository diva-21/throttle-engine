package redisbucket

import "testing"

func TestRuntimePolicyValidate(t *testing.T) {
	tests := []struct {
		name    string
		policy  RuntimePolicy
		wantErr bool
	}{
		{
			name: "valid active policy",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          1,
				Active:           true,
			},
		},
		{
			name: "valid inactive policy",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          2,
				Active:           false,
			},
		},
		{
			name: "zero capacity",
			policy: RuntimePolicy{
				Capacity:         0,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          1,
			},
			wantErr: true,
		},
		{
			name: "zero refill tokens",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     0,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          1,
			},
			wantErr: true,
		},
		{
			name: "invalid refill interval",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 0,
				Cost:             1_000_000,
				Version:          1,
			},
			wantErr: true,
		},
		{
			name: "cost exceeds capacity",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             11_000_000,
				Version:          1,
			},
			wantErr: true,
		},
		{
			name: "zero version",
			policy: RuntimePolicy{
				Capacity:         10_000_000,
				RefillTokens:     1_000_000,
				RefillIntervalUs: 60_000_000,
				Cost:             1_000_000,
				Version:          0,
			},
			wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.policy.Validate()

			if (err != nil) != tt.wantErr {
				t.Fatalf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
