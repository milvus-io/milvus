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

package compaction

import (
	"bytes"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func overlapEnabled() bool {
	return coverageEnabled() && paramtable.Get().DataCoordCfg.NonExclusiveMode.GetValue() == "enabled"
}

type overlapPlans map[int64]*datapb.CompactionTask

func (c *Inspector) overlapPlans() overlapPlans {
	if !overlapEnabled() {
		return nil
	}
	return c.compactionTaskMeta.OverlapPlans()
}

func (plans overlapPlans) allows(job *datapb.CompactionTask) bool {
	saved := plans[job.GetPlanID()]
	return saved != nil && saved.GetType() == job.GetType() && saved.GetChannel() == job.GetChannel() &&
		saved.GetCollectionID() == job.GetCollectionID() && job.GetCoverage().GetAllowOverlap() &&
		bytes.Equal(job.GetCoverage().GetToken(), saved.GetCoverage().GetToken())
}

// Admission precedes persistence of the L0 plan. At dispatch both sides
// must be present in the reservation snapshot.
func (c *Inspector) stagedL0Blocked(job *datapb.CompactionTask, plans overlapPlans) bool {
	if !job.GetCoverage().GetAllowOverlap() {
		return c.segmentChangeL0Exclusions().Contain(job.GetChannel())
	}
	return c.reservedL0Exclusions(plans).Contain(job.GetChannel())
}

func (c *Inspector) reservedL0Exclusions(plans overlapPlans) typeutil.Set[string] {
	if len(plans) > 0 {
		if m, ok := c.meta.(*meta.Meta); ok {
			var copies []int64
			if c.copySegmentMeta != nil {
				copies = c.copySegmentMeta.ActiveCopyCollectionIDs()
			}
			return m.SegmentChangeL0ChannelsExcept(copies, plans)
		}
	}
	return c.segmentChangeL0Exclusions()
}

// An exclusive task anywhere on the channel vetoes overlap. Include tasks
// selected earlier in this scheduling pass as well as running tasks.
type channelClaims struct {
	all, exclusive typeutil.Set[string]
}

func newChannelClaims() channelClaims {
	return channelClaims{all: typeutil.NewSet[string](), exclusive: typeutil.NewSet[string]()}
}

func (claims channelClaims) add(job *datapb.CompactionTask, plans overlapPlans) {
	claims.all.Insert(job.GetChannel())
	if !plans.allows(job) {
		claims.exclusive.Insert(job.GetChannel())
	}
}

func (claims channelClaims) blocks(job *datapb.CompactionTask, plans overlapPlans) bool {
	return claims.all.Contain(job.GetChannel()) && (!plans.allows(job) || claims.exclusive.Contain(job.GetChannel()))
}
