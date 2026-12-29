package lbstats

import "time"

// PickCost samples a non-empty set of positive costs with a minimum share per route.
// The caller supplies a uniform draw in [0,1).
func PickCost[T any](pool []T, cost func(T) float64, minShare, draw float64) int {
	var sum float64
	for _, c := range pool {
		sum += 1 / cost(c)
	}
	n := float64(len(pool))
	floor := min(minShare, 1/n)
	for i, c := range pool[:len(pool)-1] {
		draw -= floor + (1-floor*n)*(1/cost(c))/sum
		if draw < 0 {
			return i
		}
	}
	return len(pool) - 1
}

func NodeCost(est NodeEstimate, fallback, minCost time.Duration) float64 {
	mean := est.Mean
	if !est.Known {
		mean = fallback
	}
	return float64(max(mean, est.Penalty, minCost)) * float64(est.Inflight+1)
}
