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

package compactor

import (
	"context"
	"slices"

	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/contextutil"
)

type globalStatsCompactor struct {
	ctx, stop context.Context
	cancel    context.CancelFunc
	done      chan struct{}
	plan      *datapb.CompactionPlan
	cm        storage.ChunkManager
	config    *indexpb.StorageConfig
}

func NewGlobalStatsCompactor(ctx context.Context, cm storage.ChunkManager, plan *datapb.CompactionPlan, params compaction.Params) Compactor {
	stop, cancel := context.WithCancel(context.Background())
	return &globalStatsCompactor{ctx: ctx, stop: stop, cancel: cancel, done: make(chan struct{}, 1), plan: plan, cm: cm, config: params.StorageConfig}
}
func (t *globalStatsCompactor) Complete()        { t.done <- struct{}{} }
func (t *globalStatsCompactor) Stop()            { t.cancel(); <-t.done }
func (t *globalStatsCompactor) GetPlanID() int64 { return t.plan.GetPlanID() }
func (t *globalStatsCompactor) GetCollection() int64 {
	return t.plan.GetGlobalStatsCompaction().GetCollectionId()
}
func (t *globalStatsCompactor) GetChannelName() string { return t.plan.GetChannel() }
func (t *globalStatsCompactor) GetCompactionType() datapb.CompactionType {
	return datapb.CompactionType_GlobalStatsCompaction
}
func (t *globalStatsCompactor) GetSlotUsage() int64                      { return t.plan.GetSlotUsage() }
func (t *globalStatsCompactor) GetStorageConfig() *indexpb.StorageConfig { return t.config }
func (t *globalStatsCompactor) Compact() (*datapb.CompactionPlanResult, error) {
	// A rejected task never runs. Link to the node only while executing.
	ctx, cancel := contextutil.MergeContext(t.ctx, t.stop)
	defer cancel()
	input, err := model.GlobalStatsCompactionFromProto(t.GetPlanID(), t.GetChannelName(), t.plan.GetGlobalStatsCompaction())
	if err != nil {
		return nil, err
	}
	key := input.Key
	mainPath := func(fileID int64) string {
		return storage.GlobalBM25MainPath(t.cm.RootPath(), key.CollectionID, key.VChannel, key.FieldID, key.GlobalID, fileID)
	}
	diffPath := func(fileID int64) string {
		return storage.GlobalBM25DiffPath(t.cm.RootPath(), key.CollectionID, key.VChannel, key.FieldID, fileID)
	}
	readMain := func(fileID int64) (*storage.BM25StatsSum, error) {
		if fileID == 0 {
			return &storage.BM25StatsSum{}, nil
		}
		data, err := t.cm.Read(ctx, mainPath(fileID))
		if err != nil {
			return nil, err
		}
		return storage.DecodeBM25Main(data)
	}
	writeMain := func(fileID int64, sum *storage.BM25StatsSum) error {
		data, err := sum.SerializeMain()
		if err != nil {
			return err
		}
		return t.cm.Write(ctx, mainPath(fileID), data)
	}
	ids := t.plan.GetGlobalStatsCompaction().GetPreAllocatedFileIds()
	alloc := allocator.NewLocalAllocator(ids.GetBegin(), ids.GetEnd())
	main, err := alloc.AllocOne()
	if err != nil {
		return nil, err
	}
	output := &datapb.GlobalStatsCompactionResult{Main: main, PartitionMains: make(map[int64]int64), TruncateTt: input.TruncateTT}
	mainValid := model.GlobalStatsAfterTruncate(input.MainDmlTs, input.TruncateTT)
	inputMain := input.InputMain
	if !mainValid {
		inputMain = 0
	}
	total, err := readMain(inputMain)
	if err != nil {
		return nil, err
	}
	for _, p := range input.Partitions {
		baseMain := p.InputMain
		if !mainValid {
			baseMain = 0
		}
		dropped := slices.Contains(input.InputDroppedPartitions, p.PartitionID)
		if !dropped && !slices.ContainsFunc(p.InputDiffs, func(diff model.GlobalStatsDiff) bool {
			return model.GlobalStatsAfterTruncate(diff.DmlTs, input.TruncateTT)
		}) {
			if baseMain != 0 {
				output.PartitionMains[p.PartitionID] = baseMain
			}
			continue
		}
		partition, err := readMain(baseMain)
		if err != nil {
			return nil, err
		}
		if dropped {
			total.Accumulate(partition, true)
			continue
		}
		for _, diff := range p.InputDiffs {
			if !model.GlobalStatsAfterTruncate(diff.DmlTs, input.TruncateTT) {
				continue
			}
			for _, fileID := range diff.FileIDs {
				data, err := t.cm.Read(ctx, diffPath(fileID))
				if err != nil {
					return nil, err
				}
				delta, err := storage.DecodeBM25StatsMap(data)
				if err != nil {
					return nil, err
				}
				total.Accumulate(delta, false)
				partition.Accumulate(delta, false)
			}
		}
		partitionMain, err := alloc.AllocOne()
		if err != nil {
			return nil, err
		}
		if err := writeMain(partitionMain, partition); err != nil {
			return nil, err
		}
		output.PartitionMains[p.PartitionID] = partitionMain
	}
	if err := writeMain(output.Main, total); err != nil {
		return nil, err
	}
	return &datapb.CompactionPlanResult{PlanID: t.GetPlanID(), State: datapb.CompactionTaskState_completed, GlobalStatsCompaction: output}, nil
}
