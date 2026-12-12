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

package meta

import (
	"sync"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// NoRawDataFreezeGate coordinates local task creation with the freeze WAL acknowledgement.
// A pending writer excludes new producers while previously admitted producers drain.
type NoRawDataFreezeGate struct {
	once  sync.Once
	locks *lock.KeyLock[int64]
}

func (g *NoRawDataFreezeGate) init() { g.locks = lock.NewKeyLock[int64]() }

func (g *NoRawDataFreezeGate) EnterProducer(collectionID int64) (leave func(), ok bool) {
	g.once.Do(g.init)
	if !g.locks.TryRLock(collectionID) {
		return nil, false
	}
	return func() { g.locks.RUnlock(collectionID) }, true
}

func (g *NoRawDataFreezeGate) AcquireFreezeFence(collectionID int64) (release func()) {
	g.once.Do(g.init)
	g.locks.Lock(collectionID)
	return func() { g.locks.Unlock(collectionID) }
}

// IsFrozenCollectionBuildAllowed reports whether index and stats workers may
// build artifacts for collectionID. Non-frozen collections are always allowed;
// frozen collections build only during an active refresh readiness wait.
func (m *Meta) IsFrozenCollectionBuildAllowed(collectionID int64, schema *schemapb.CollectionSchema) bool {
	if !typeutil.IsExternalCollectionNoRawDataFrozen(schema) {
		return true
	}
	return m != nil && m.FrozenRefreshBuildReady != nil && m.FrozenRefreshBuildReady(collectionID, schema)
}

// ResolveExternalSourceForBuild returns the external source and spec to build
// artifacts for seg. Staged frozen refresh candidates (and kept segments of an
// active Waiting frozen refresh generation needing backfill) resolve the job's
// target source/spec directly so collection schema stays on the serving
// generation until the refresh commits.
func (m *Meta) ResolveExternalSourceForBuild(seg *SegmentInfo, schema *schemapb.CollectionSchema) (string, string, bool) {
	if IsFrozenRefreshCandidate(seg) {
		if m == nil || m.FrozenRefreshExternalSource == nil {
			return "", "", false
		}
		return m.FrozenRefreshExternalSource(seg)
	}
	if typeutil.IsExternalCollectionNoRawDataFrozen(schema) && m != nil && m.FrozenRefreshExternalSource != nil {
		if src, spec, ok := m.FrozenRefreshExternalSource(seg); ok {
			return src, spec, true
		}
	}
	if schema == nil {
		return "", "", false
	}
	return schema.GetExternalSource(), schema.GetExternalSpec(), true
}

// IsFrozenRefreshCandidate identifies staged segments independently of job metadata.
func IsFrozenRefreshCandidate(seg *SegmentInfo) bool {
	return seg != nil && seg.GetPendingFrozenRefreshJobId() != 0 && seg.GetIsInvisible()
}

func IsFrozenRefreshSuperseded(seg *SegmentInfo) bool {
	return seg != nil && seg.GetPendingFrozenRefreshJobId() != 0 && !seg.GetIsInvisible()
}

func IsFrozenRefreshCandidateForJob(seg *SegmentInfo, jobID int64) bool {
	return IsFrozenRefreshCandidate(seg) && seg.GetPendingFrozenRefreshJobId() == jobID
}

func IsFrozenRefreshSupersededForJob(seg *SegmentInfo, jobID int64) bool {
	return IsFrozenRefreshSuperseded(seg) && seg.GetPendingFrozenRefreshJobId() == jobID
}

// InFrozenRefreshGeneration selects K + N for a staged refresh, or visible
// unowned segments for an initial freeze or legacy direct-apply wait.
func InFrozenRefreshGeneration(seg *SegmentInfo, jobID int64) bool {
	return seg != nil && ((!seg.GetIsInvisible() && seg.GetPendingFrozenRefreshJobId() == 0) || IsFrozenRefreshCandidateForJob(seg, jobID))
}
