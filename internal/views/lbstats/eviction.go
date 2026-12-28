package lbstats

import "time"

// EvictSampled makes room for a new key under the caller's shard lock.
// Go map iteration randomizes the sample start. Prefer any idle entry.
func EvictSampled[K comparable, V any](entries map[K]V, maxPerShard int, nowNs int64, idleTTL time.Duration, lastUsed func(V) int64) {
	if len(entries) < maxPerShard {
		return
	}
	var victim K
	var oldest int64
	sampled := 0
	for key, entry := range entries {
		used := lastUsed(entry)
		if sampled == 0 || used < oldest {
			victim, oldest = key, used
		}
		sampled++
		if nowNs-used > int64(idleTTL) || sampled == 8 {
			break
		}
	}
	delete(entries, victim)
}
