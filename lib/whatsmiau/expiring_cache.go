package whatsmiau

import (
	"sync"
	"time"
)

const expiringCacheMax = 10000

// expiringCache keeps at most expiringCacheMax values until they expire. When it is full, the
// closest to expiring makes room. The zero value works.
type expiringCache[V any] struct {
	mu      sync.Mutex
	entries map[string]expiringEntry[V]
}

type expiringEntry[V any] struct {
	value  V
	expiry time.Time
}

func (c *expiringCache[V]) get(key string, now time.Time) (value V, known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || !now.Before(entry.expiry) {
		return value, false
	}
	return entry.value, true
}

// update stores what change returns for the current value, the zero one when the key is new or
// expired, and reports whether the key was known. A known key keeps its expiry.
func (c *expiringCache[V]) update(key string, now time.Time, ttl time.Duration, change func(current V) V) (known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	known = ok && now.Before(entry.expiry)
	if !known {
		if c.entries == nil {
			c.entries = make(map[string]expiringEntry[V])
		}
		if len(c.entries) >= expiringCacheMax {
			c.evict(now)
		}
		entry = expiringEntry[V]{expiry: now.Add(ttl)}
	}
	entry.value = change(entry.value)
	c.entries[key] = entry
	return known
}

func (c *expiringCache[V]) evict(now time.Time) {
	oldest := ""
	for key, entry := range c.entries {
		if !now.Before(entry.expiry) {
			delete(c.entries, key)
		} else if oldest == "" || entry.expiry.Before(c.entries[oldest].expiry) {
			oldest = key
		}
	}
	if len(c.entries) >= expiringCacheMax {
		delete(c.entries, oldest)
	}
}
