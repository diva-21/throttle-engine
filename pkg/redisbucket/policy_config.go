package redisbucket

import "fmt"

type RuntimePolicy struct {
	Capacity         int64
	RefillTokens     int64
	RefillIntervalUs int64
	Cost             int64
	Version          int64
	Active           bool
}

func (p RuntimePolicy) Validate() error {
	if p.Capacity <= 0 {
		return fmt.Errorf("capacity must be greater than zero")
	}

	if p.RefillTokens <= 0 {
		return fmt.Errorf("refill tokens must be greater than zero")
	}

	if p.RefillIntervalUs <= 0 {
		return fmt.Errorf("refill interval must be greater than zero")
	}

	if p.Cost <= 0 || p.Cost > p.Capacity {
		return fmt.Errorf("cost must be greater than zero and less than or equal to capacity")
	}

	if p.Version <= 0 {
		return fmt.Errorf("version must be greater than zero")
	}

	return nil
}
