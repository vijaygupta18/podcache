// Package config holds the settings every process in the pod must agree on.
package config

import (
	"fmt"
	"math"
	"strconv"
	"strings"
)

// ProtocolVersion is checked by OPEN.
const ProtocolVersion = 1

// Shared is the configuration compared on every OPEN.
type Shared struct {
	MaxMemory   int64
	MaxItemSize int64
	Eviction    string // "lfu" or "lru"
	BusURL      string // empty means no cross-pod invalidation
}

// Validate rejects settings the daemon cannot run with.
func (s Shared) Validate() error {
	if s.MaxMemory < 1<<20 {
		return fmt.Errorf("max memory must be at least 1mb")
	}
	if s.MaxItemSize < 1 {
		return fmt.Errorf("max item size must be positive")
	}
	if s.MaxItemSize > s.MaxMemory {
		return fmt.Errorf("max item size cannot be larger than max memory")
	}
	if s.Eviction != "lfu" && s.Eviction != "lru" {
		return fmt.Errorf("eviction must be lfu or lru, got %q", s.Eviction)
	}
	return nil
}

// ParseSize reads sizes such as "256mb", "1gb", "512kb" or "1048576" (bytes).
// Units are powers of 1024.
func ParseSize(text string) (int64, error) {
	t := strings.ToLower(strings.TrimSpace(text))
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		mult   int64
	}{{"gb", 1 << 30}, {"mb", 1 << 20}, {"kb", 1 << 10}, {"b", 1}} {
		if strings.HasSuffix(t, u.suffix) {
			mult = u.mult
			t = strings.TrimSpace(strings.TrimSuffix(t, u.suffix))
			break
		}
	}
	n, err := strconv.ParseInt(t, 10, 64)
	if err != nil || n <= 0 || n > math.MaxInt64/mult {
		return 0, fmt.Errorf("invalid size %q, use a value like 256mb", text)
	}
	return n * mult, nil
}
