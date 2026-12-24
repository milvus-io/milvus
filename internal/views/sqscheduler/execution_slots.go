package sqscheduler

import (
	"math"

	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// executionSlots counts physical tasks running on this worker. The scheduler
// reserves a slot under the same lock that removes the corresponding queue entries.
type executionSlots struct {
	active, gpuActive int
}

func (p *executionSlots) available(gpu bool) bool {
	cfg := &paramtable.Get().QueryNodeCfg
	// Match the native search executor's capacity, including fractional ratios.
	size := int(math.Ceil(cfg.MaxReadConcurrency.GetAsFloat() * cfg.CGOPoolSizeRatio.GetAsFloat()))
	return p.active < max(1, size) && (!gpu || p.gpuAvailable())
}

func (p *executionSlots) gpuAvailable() bool {
	return p.gpuActive < max(1, paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency.GetAsInt())
}

func (p *executionSlots) acquire(gpu bool) {
	p.active++
	if gpu {
		p.gpuActive++
	}
}

func (p *executionSlots) release(gpu bool) {
	p.active--
	if gpu {
		p.gpuActive--
	}
}
