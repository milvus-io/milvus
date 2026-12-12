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

func executionLimit() int {
	pt := paramtable.Get()
	cfg := &pt.QueryNodeCfg
	// Match the native search executor's capacity, including fractional ratios.
	size := int(math.Ceil(cfg.MaxReadConcurrency.GetAsFloat() * cfg.CGOPoolSizeRatio.GetAsFloat()))
	if limit := pt.QueryViewCfg.SchedulerMaxExecutionSlots.GetAsInt(); limit > 0 {
		size = min(size, limit)
	}
	return max(1, size)
}

func gpuLimit() int {
	return max(1, paramtable.Get().QueryNodeCfg.MaxGpuReadConcurrency.GetAsInt())
}

func (p *executionSlots) available(gpu bool) bool {
	return p.active < executionLimit() && (!gpu || p.gpuAvailable())
}

func (p *executionSlots) gpuAvailable() bool {
	return p.gpuActive < gpuLimit()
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
