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
	"math"
	"sort"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/pkindex/manifest"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

// plan is one compaction of one vchannel, as the inspector planned it.
type plan struct {
	target                 manifest.Target
	sstBasePath            string
	baseVersion            int64
	rule                   rule
	score                  float64
	inputs                 []*pkindexpb.SSTRef // manifest order, newest first
	inputBytes             int64
	dropTombstones         bool
	droppedPartitionIDs    []int64 // sorted, deduplicated; always passed to DataNode
	retiredPartitions      []int64 // non-nil only when plan covers all SSTs of m
	planCheckpointTimeTick uint64  // Manifest.checkpoint_time_tick when retiredPartitions was snapshotted
	expireBeforeUs         int64   // safe UTC microsecond watermark; 0 disables TTL purge
}

// makePlan applies the rules to m and copies the inputs out of it.
func makePlan(m *pkindexpb.Manifest, cfg Config) (plan, bool) {
	gs := groupSSTs(m.GetSsts())
	c, ok := evaluate(gs, cfg)
	if !ok {
		return plan{}, false
	}
	start, end := gs[c.first].start, gs[c.last].start+gs[c.last].tables
	inputs := make([]*pkindexpb.SSTRef, 0, end-start)
	var bytes int64
	for _, s := range m.GetSsts()[start:end] {
		inputs = append(inputs, proto.Clone(s).(*pkindexpb.SSTRef))
		bytes += s.GetSize()
	}
	droppedIDs := collectDroppedPartitionIDs(m.GetDroppedPartitions())
	var retiredIDs []int64
	var planCheckpointTT uint64
	if len(droppedIDs) > 0 && c.first == 0 && c.last == len(gs)-1 {
		retiredIDs = droppedIDs
		planCheckpointTT = m.GetCheckpointTimeTick()
	}
	return plan{
		target:                 manifest.Target{CollectionID: m.GetCollectionId(), IndexID: m.GetIndexId(), VChannel: m.GetVchannel()},
		sstBasePath:            m.GetSstBasePath(),
		baseVersion:            m.GetVersion(),
		rule:                   c.rule,
		score:                  c.score,
		inputs:                 inputs,
		inputBytes:             bytes,
		dropTombstones:         c.dropTombstones,
		droppedPartitionIDs:    droppedIDs,
		retiredPartitions:      retiredIDs,
		planCheckpointTimeTick: planCheckpointTT,
	}, true
}

func collectDroppedPartitionIDs(dps []*pkindexpb.DroppedPartition) []int64 {
	if len(dps) == 0 {
		return nil
	}
	seen := make(map[int64]struct{}, len(dps))
	out := make([]int64, 0, len(dps))
	for _, dp := range dps {
		pid := dp.GetPartitionId()
		if _, ok := seen[pid]; ok {
			continue
		}
		seen[pid] = struct{}{}
		out = append(out, pid)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// defaultTTLPurgeGrace is the conservative grace period subtracted from
// min(checkpointTT, currentTSO) before DataNode compaction physically purges
// expired 17-byte 0x03 TTL entries. A 7-day retention window keeps expired keys
// in the index across non-iterator BeginTs/ReadTimestamp read windows, Bounded
// staleness, cross-cluster clock skew, and CDC replication lag (including
// SwitchOver, assuming CDC lag remains below 7 days), so Insert/Upsert/Delete
// still emit AllPartitions companion deletes when reusing expired keys.
const defaultTTLPurgeGrace = 7 * 24 * time.Hour

// safeExpireBeforeUs returns min(checkpointTT physical us, currentTSO physical us)
// minus grace, or 0 when either timestamp is zero/non-positive, grace is negative,
// or subtracting grace would underflow to <= 0 (disabling TTL purge safely).
func safeExpireBeforeUs(checkpointTT, currentTSO uint64, grace time.Duration) int64 {
	if checkpointTT == 0 || currentTSO == 0 || grace < 0 {
		return 0
	}
	cpMs, _ := tsoutil.ParseHybridTs(checkpointTT)
	tsoMs, _ := tsoutil.ParseHybridTs(currentTSO)
	minMs := min(cpMs, tsoMs)
	if minMs <= 0 {
		return 0
	}
	minUs := minMs * 1000
	graceUs := grace.Microseconds()
	if minUs <= graceUs {
		return 0
	}
	return minUs - graceUs
}

// outputIDCount is the number of output IDs reserved for a compaction: twice
// the expected number of output tables plus four, so that uneven splits never
// run out.
func outputIDCount(inputBytes, targetFileSize int64) int64 {
	tables := inputBytes / targetFileSize
	if inputBytes%targetFileSize != 0 {
		tables++
	}
	// Saturate above the allocator limit so oversized plans fail before
	// dispatch, without overflowing the size or count arithmetic.
	if tables > (math.MaxUint32-4)/2 {
		return math.MaxUint32 + 1
	}
	return tables*2 + 4
}
