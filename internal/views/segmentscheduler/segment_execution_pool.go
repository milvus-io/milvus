package segmentscheduler

import "github.com/milvus-io/milvus/pkg/v3/util/paramtable"

// segmentExecutionPool accounts for all executing physical segments on this
// node. The scheduler lock makes slot reservation and dequeue atomic.
type segmentExecutionPool struct {
	active, gpuActive int
}

func (p *segmentExecutionPool) available(gpu bool) bool {
	cfg := &paramtable.Get().QueryNodeCfg
	return p.active < cfg.MaxReadConcurrency.GetAsInt() && (!gpu || p.gpuActive < max(1, cfg.MaxGpuReadConcurrency.GetAsInt()))
}

func (p *segmentExecutionPool) acquire(gpu bool) {
	p.active++
	if gpu {
		p.gpuActive++
	}
}

func (p *segmentExecutionPool) release(gpu bool) {
	p.active--
	if gpu {
		p.gpuActive--
	}
}
