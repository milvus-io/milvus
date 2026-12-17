// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package queryclient

import (
	"cmp"

	"github.com/milvus-io/milvus/internal/views/queryclient/dag"
	"github.com/milvus-io/milvus/internal/views/queryclient/frame"
	"github.com/milvus-io/milvus/internal/views/queryclient/plan"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Tracing is request scoped, including nested DAGs. The shared scanner and
// the executor serving ordinary requests are never reconfigured.
func (c *viewQueryClient) withTrace(enabled bool) *viewQueryClient {
	if !enabled {
		return c
	}
	traced := *c
	traced.executor = dag.NewExecutor(dag.ExecConfig{CostMerger: frame.StorageCostMerger, TraceEnabled: true})
	return &traced
}

func (c *viewQueryClient) lowerEnv(b *boundRead, wire WireOptions) plan.LowerEnv {
	cfg := paramtable.Get()
	return plan.LowerEnv{
		Scanner: c.scanner, Executor: c.executor, Binding: b.ReadBinding,
		EnableReduceStream:     cfg.ProxyCfg.EnableReduceStream.GetAsBool(),
		ReduceStreamChunkBytes: cfg.ProxyCfg.ReduceStreamChunkBytes.GetAsInt(),
		MaxOutputSize:          cmp.Or(wire.MaxOutputSize, cfg.QuotaConfig.MaxOutputSize.GetAsInt64()),
		OnReduced:              wire.OnReduced,
	}
}

func (req *ReadRequest) wireSpec(b *boundRead, timezone string) frame.WireSpec {
	return frame.WireSpec{
		IsIterator: b.IsIterator, GuaranteeTimestamp: req.Time.GuaranteeTimestamp, SessionTs: b.SessionTs,
		Timezone: timezone, TimeFields: req.Wire.TimeFields, MeasureReturnedBytes: req.Wire.MeasureReturnedBytes,
	}
}

func lowerPlan(logical *plan.LogicalGraph, env plan.LowerEnv, report *frame.ExecutionReport) (*plan.LoweredGraph, error) {
	optimized, err := plan.Optimize(logical, env.OptimizeContext)
	if err != nil {
		return nil, err
	}
	physical, err := plan.Lower(optimized, env)
	if err != nil {
		return nil, err
	}
	if env.TraceEnabled {
		report.LogicalExplain = optimized.Explain()
		report.PhysicalExplain = physical.Graph.Explain()
	}
	return physical, nil
}
