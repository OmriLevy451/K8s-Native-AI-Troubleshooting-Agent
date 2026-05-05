package main

import (
	"sync"
	"time"
)

// ttlCache is a small in-memory dedup cache. Each key has a recorded
// "last seen" timestamp, and a key is considered "still cached" until
// ttl has elapsed since that timestamp.
//
// Why this exists:
// When a Pod is in CrashLoopBackOff, the kubelet emits a "BackOff"
// Warning event repeatedly (often every few seconds). Without dedup,
// every one of those would wake up the LLM agent and burn tokens
// re-diagnosing the same incident. With ttl=5m we publish the first
// occurrence, stay quiet for 5 minutes, then publish again only if the
// condition is still happening — a much more useful signal-to-noise
// ratio for the agent.
//
// Concurrency:
// A sync.Mutex guards the entries map. Two goroutines touch it: the
// main watch goroutine (calls firstSighting on each event) and the
// background gcLoop goroutine (sweeps expired entries).
type ttlCache struct {
	mu      sync.Mutex
	ttl     time.Duration
	entries map[string]time.Time
}

// newTTLCache constructs a cache with the given window and starts a
// background GC goroutine that periodically prunes expired entries.
// The GC goroutine runs for the lifetime of the process; we don't
// expose a stop method because the cache is process-global.
func newTTLCache(ttl time.Duration) *ttlCache {
	cache := &ttlCache{
		ttl:     ttl,
		entries: make(map[string]time.Time),
	}
	go cache.gcLoop()
	return cache
}

// firstSighting reports whether the key is fresh — i.e. either absent
// from the cache or last recorded more than ttl ago. When fresh, it
// records the current time as a side effect, so subsequent calls within
// the window will return false.
//
// Returns true:  caller is the first to see this key in this TTL
//                window — go ahead and publish.
// Returns false: someone (possibly the caller) already recorded this
//                key recently — skip the publish.
//
// The "test and set" is atomic relative to the mutex: two goroutines
// racing on the same key cannot both get true.
func (cache *ttlCache) firstSighting(key string) bool {
	now := time.Now()
	cache.mu.Lock()
	defer cache.mu.Unlock()

	if seenAt, exists := cache.entries[key]; exists && now.Sub(seenAt) < cache.ttl {
		return false
	}
	cache.entries[key] = now
	return true
}

// gcLoop is the background sweeper: every ttl interval it walks the
// entries map and deletes anything older than ttl.
//
// Without this, the map would grow without bound as new pods and new
// reasons appear over the cluster's lifetime. The cost of one sweep is
// O(n) over live keys, run once per ttl, which is fine for the volume
// of distinct (uid,reason) pairs a single cluster produces.
func (cache *ttlCache) gcLoop() {
	ticker := time.NewTicker(cache.ttl)
	defer ticker.Stop()

	for range ticker.C {
		now := time.Now()
		cache.mu.Lock()
		for key, seenAt := range cache.entries {
			if now.Sub(seenAt) >= cache.ttl {
				delete(cache.entries, key)
			}
		}
		cache.mu.Unlock()
	}
}
