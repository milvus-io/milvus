package sqscheduler

import "github.com/milvus-io/milvus/pkg/v3/util/paramtable"

// executionSlots counts physical tasks running on this worker. The scheduler
// reserves a slot under the same lock that removes the corresponding queue entries.
type executionSlots struct {
	limit, active, gpuActive int
}

func (p *executionSlots) capacity() int {
	return max(1, p.limit)
}

func (p *executionSlots) available(gpu bool) bool {
	return p.active < p.limit && (!gpu || p.gpuAvailable())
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
