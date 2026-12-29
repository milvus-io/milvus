package ha

import (
	"math"
	"time"
)

// SelectionConfig is a snapshot shared by all attempts of a shard execution.
type SelectionConfig struct {
	LatencyWeighted bool
	Decay           time.Duration
	MinShare        float64
	HedgeEnabled    bool
	HedgeMinDelay   time.Duration
}

// Snapshot samples a dynamic provider once, using uniform selection when unset.
func Snapshot(config func() SelectionConfig) SelectionConfig {
	var cfg SelectionConfig
	if config != nil {
		cfg = config()
	}
	return cfg.Normalize()
}

// Normalize applies defaults without changing the configured selection policy.
func (cfg SelectionConfig) Normalize() SelectionConfig {
	if cfg.Decay <= 0 {
		cfg.Decay = 10 * time.Second
	}
	if math.IsNaN(cfg.MinShare) || cfg.MinShare <= 0 || cfg.MinShare >= 1 {
		cfg.MinShare = 0.001
	}
	if cfg.HedgeMinDelay <= 0 {
		cfg.HedgeMinDelay = 200 * time.Millisecond
	}
	return cfg
}
