// Package bus carries deletes between pods.
package bus

import (
	"fmt"
	"net/url"
)

// Bus tells other pods which keys were deleted. Publish must not block.
type Bus interface {
	Publish(keys []string)
	Connected() bool
	Pending() int
	Close()
}

// Handler applies what other pods publish.
type Handler struct {
	Invalidate func(keys []string)
	// Flush runs whenever messages may have been missed.
	Flush func()
}

// Open picks a bus from the URL scheme. An empty URL means this pod is alone.
func Open(rawURL string, h Handler) (Bus, error) {
	if rawURL == "" {
		return none{}, nil
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		// The parse error repeats the URL, which may hold a password.
		return nil, fmt.Errorf("the bus URL is not valid")
	}
	switch u.Scheme {
	case "redis", "rediss":
		return openRedis(u, h)
	}
	return nil, fmt.Errorf("unsupported bus %q, use redis:// or rediss://", u.Scheme)
}

type none struct{}

func (none) Publish([]string) {}
func (none) Connected() bool  { return false }
func (none) Pending() int     { return 0 }
func (none) Close()           {}
