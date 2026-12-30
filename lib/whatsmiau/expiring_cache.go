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

func (c *expiringCache[V]) get(key string, now time.Time) (entry expiringEntry[V], known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, known = c.entries[key]
	if !known || !now.Before(entry.expiry) {
		return expiringEntry[V]{}, false
	}
	return entry, true
}

// update lets change edit the entry and reports whether the key was known. An unknown or expired key
// starts with the zero value and ttl; a known one keeps its expiry unless change sets another.
func (c *expiringCache[V]) update(key string, now time.Time, ttl time.Duration, change func(entry *expiringEntry[V])) (known bool) {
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
	change(&entry)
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
