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

package gc

import (
	"context"

	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/splitseed"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
)

func (gc *GarbageCollector) recycleShardSplitSeeds(ctx context.Context, signal <-chan gcCmd) {
	sc, ok := gc.Meta.SplitCatalog()
	if !ok {
		return
	}
	records, err := sc.ListShardSplitSeedGC(ctx, 0)
	if err != nil {
		mlog.Warn(ctx, "could not list split seeds for garbage collection", mlog.Err(err))
		return
	}
	for _, r := range records {
		gc.ackSignal(signal)
		if ctx.Err() != nil {
			return
		}
		if gc.collectionGCPaused(r.CollectionID) {
			continue
		}
		if err := gc.recycleShardSplitSeed(ctx, r); err != nil {
			mlog.Warn(ctx, "could not reclaim shard split seed", mlog.FieldCollectionID(r.CollectionID), mlog.Int64("taskID", r.TaskID), mlog.Err(err))
		}
	}
}

func (gc *GarbageCollector) recycleShardSplitSeed(ctx context.Context, r *metastore.ShardSplitSeedGC) error {
	sc, ok := gc.Meta.SplitCatalog()
	if !ok {
		return nil
	}
	// A later split on a child may still be exporting its inherited window.
	// Admission and terminal transitions use this same collection lock.
	defer gc.Meta.LockShardSplit(r.CollectionID)()
	active, err := sc.ActiveShardSplit(ctx, r.CollectionID)
	if err != nil || active != nil {
		return err
	}

	// The source recovery worker retains the original SwitchShardSplit owner until
	// its seed object PUT has completed. A durable consume checkpoint on that
	// PChannel proves that an interrupted or slow PUT cannot recreate this key later.
	sourceTick := r.Switch
	if r.Dropped && r.DropTicks[r.Source] != 0 {
		sourceTick = r.DropTicks[r.Source]
	}
	if sourceTick == 0 {
		return nil
	}
	sourceCP, err := gc.Option.StreamingNodeCatalog.GetConsumeCheckpoint(ctx, funcutil.ToPhysicalChannel(r.Source))
	if err != nil || sourceCP.GetTimeTick() < sourceTick {
		return err
	}
	cm := gc.Option.Cli
	key := splitseed.Key(cm.RootPath(), r.CollectionID, r.TaskID)
	exists, err := cm.Exist(ctx, key)
	if err != nil {
		return err
	}
	for _, target := range r.Targets {
		ready, err := gc.splitSeedTargetReleased(ctx, r, target, exists)
		if err != nil || !ready {
			return err
		}
	}
	if exists {
		seed, err := splitseed.Read(ctx, cm, r.CollectionID, r.TaskID)
		if err != nil {
			return err
		}
		if seed.SourceVchannel != r.Source || (r.Switch != 0 && seed.SwitchTimeTick != r.Switch) || seed.SwitchTimeTick > sourceTick {
			return merr.WrapErrDataIntegrityMsg("seed %d does not match the local source switch", r.TaskID)
		}
		if err := cm.Remove(ctx, key); err != nil {
			return err
		}
	}
	return sc.FinishShardSplitSeedGC(ctx, r)
}

func (gc *GarbageCollector) splitSeedTargetReleased(ctx context.Context, r *metastore.ShardSplitSeedGC, target string, exists bool) (bool, error) {
	channel := funcutil.ToPhysicalChannel(target)
	base, err := gc.Option.StreamingNodeCatalog.GetVChannelBase(ctx, channel, target)
	if err != nil {
		return false, err
	}
	if base != nil && (base.GetCollectionInfo().GetCollectionId() != r.CollectionID || base.GetIdempotencySeedRef().GetTaskId() == r.TaskID) {
		return false, nil
	}
	if r.Dropped && r.DropTicks[target] != 0 {
		// The local target's own Drop ACK, not a clock from another shard.
		cp, err := gc.Option.StreamingNodeCatalog.GetConsumeCheckpoint(ctx, channel)
		if err != nil || cp.GetTimeTick() < r.DropTicks[target] {
			return false, err
		}
		return base == nil || base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_DROPPED || base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_TOMBSTONED || base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_SPLITTED, nil
	}
	if base == nil {
		// Drop before Prepare can omit targets that never reached the WAL.
		// The source passed Drop without exporting a seed and neither target
		// has a durable reference that might need replay.
		return r.Dropped && !exists && r.DropTicks[r.Source] != 0, nil
	}
	s := base.GetSplit()
	var applied uint64
	switch {
	case s.GetSplitTaskId() == r.TaskID && s.GetSourceVchannel() == r.Source && base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_NORMAL:
		// The global Done root can precede the first target WAL snapshot.
		applied = base.GetSplitGenesisTimeTick()
	case s.GetSplitTaskId() != r.TaskID && s.GetSplitTaskId() > 0 && s.GetSourceVchannel() == target && (base.GetState() == streamingpb.VChannelState_VCHANNEL_STATE_NORMAL || metautil.IsRetiredSplitSource(base)):
		// A child can start its own split only after its activation. Retirement
		// of that later split still proves the parent was applied.
		applied = s.GetPrepareTimeTick()
	}
	if applied <= r.Switch || base.GetCheckpointTimeTick() < applied {
		return false, nil
	}
	cp, err := gc.Option.StreamingNodeCatalog.GetConsumeCheckpoint(ctx, channel)
	return cp.GetTimeTick() >= applied, err
}
