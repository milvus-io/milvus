package splitseed

import (
	"context"
	"path"
	"slices"
	"strconv"
	"time"

	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/walsummary"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func Key(root string, collectionID, taskID int64) string {
	return path.Join(root, "idempotency_seed", strconv.FormatInt(collectionID, 10), strconv.FormatInt(taskID, 10)+".pb")
}

// Export requires durable Summary coverage of the source fence. The
// parent seed covers keys inherited by a source that was itself a split target.
func Export(ctx context.Context, cm storage.ChunkManager, summary *walsummary.Manager, collectionID, taskID int64, source string, fence uint64, ttl time.Duration, parent *streamingpb.IdempotencySeedRef) error {
	if summary.LastAcked() < fence {
		summary.RequestFlushThrough(fence)
		return status.NewInner("local WALSummary has not covered split fence %d", fence)
	}
	var from uint64
	if tsoutil.PhysicalTime(fence).UnixMilli() > ttl.Milliseconds() {
		// Summary's lower bound is exclusive.
		from = tsoutil.AddPhysicalDurationOnTs(fence, -ttl) - 1
	}
	sections, err := summary.ReadIdempotencyEntries(ctx, source, from, fence)
	if err != nil {
		return err
	}
	seed := &streamingpb.IdempotencySeed{TaskId: taskID, CollectionId: collectionID, SourceVchannel: source, FenceTimeTick: fence}
	if parent != nil && tsoutil.CalculateDuration(fence, parent.ExpireTs) < 0 {
		previous, err := Read(ctx, cm, collectionID, parent.TaskId)
		if err != nil {
			return err
		}
		for _, entry := range previous.Entries {
			if entry.GetInsert().GetSourceTimetick() > from {
				seed.Entries = append(seed.Entries, entry)
			}
		}
	}
	for i, key := range sections.Idempotency {
		if key.GetKey() != "" {
			seed.Entries = append(seed.Entries, &streamingpb.IdempotencySeedEntry{Idempotency: key, Insert: sections.Inserts[i]})
		}
	}
	data, err := proto.Marshal(seed)
	if err != nil {
		return err
	}
	return cm.Write(ctx, Key(cm.RootPath(), collectionID, taskID), data)
}

func Read(ctx context.Context, cm storage.ChunkManager, collectionID, taskID int64) (*streamingpb.IdempotencySeed, error) {
	data, err := cm.Read(ctx, Key(cm.RootPath(), collectionID, taskID))
	if err != nil {
		return nil, err
	}
	var seed streamingpb.IdempotencySeed
	if err := proto.Unmarshal(data, &seed); err != nil {
		return nil, err
	}
	if seed.TaskId != taskID || seed.CollectionId != collectionID || seed.SourceVchannel == "" || seed.FenceTimeTick == 0 {
		return nil, status.NewInner("invalid local idempotency seed for split %d", taskID)
	}
	for _, e := range seed.Entries {
		i := e.GetInsert()
		if e.GetIdempotency().GetKey() == "" || i.GetSourceMessageId() == nil || i.GetLastConfirmedMessageId() == nil || i.GetSourceTimetick() == 0 || i.GetSourceTimetick() > seed.FenceTimeTick {
			return nil, status.NewInner("invalid source record in split seed %d", taskID)
		}
	}
	return &seed, nil
}

// AdoptionFence validates the complete local task before a live ActivateSplit
// append can create a broadcast acknowledgment on any physical channel by
// reading DataCoord's etcd task key (datacoord-meta/shard-split-task/). Like
// checkOriginalSplitFence, this cross-component etcd dependency runs only on
// live append admission (never during WAL replay); transient etcd errors return
// a retriable error and release the VChannel lock immediately.
func AdoptionFence(ctx context.Context, store kv.MetaKv, h *messagespb.ActivateSplitMessageHeader, vc string) (uint64, error) {
	raw, err := store.Load(ctx, metautil.ShardSplitTaskKey(h.CollectionId, h.SplitTaskId))
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return 0, status.NewSplitAdoptionPending("local split task %d is not available for %s", h.SplitTaskId, vc)
	}
	if err != nil {
		return 0, err
	}
	var task datapb.ShardSplitTaskInfo
	if err := proto.Unmarshal([]byte(raw), &task); err != nil {
		return 0, err
	}
	matches := task.CollectionId == h.CollectionId && task.TaskId == h.SplitTaskId && task.SourceVchannel == h.SourceVchannel &&
		len(task.TargetVchannels) == 2 && slices.Equal(task.TargetVchannels, h.TargetVchannels) &&
		(vc == task.SourceVchannel || funcutil.IsControlChannel(vc) || slices.Contains(task.TargetVchannels, vc))
	if matches && (task.CollectionDropping || task.State == datapb.ShardSplitTaskState_ShardSplitAborting || task.State == datapb.ShardSplitTaskState_ShardSplitAborted) {
		return 0, status.NewUnrecoverableError("local split %d no longer permits activation for %s", h.SplitTaskId, vc)
	}
	if matches && task.State >= datapb.ShardSplitTaskState_ShardSplitPlanning && task.State <= datapb.ShardSplitTaskState_ShardSplitFencing {
		return 0, status.NewSplitAdoptionPending("local split %d is %s, awaiting adoption for %s", h.SplitTaskId, task.State, vc)
	}
	if !matches || !metautil.HasCommittedSplitAdoption(&task, h.CollectionId, h.SplitTaskId) {
		return 0, status.NewInner("split %d adoption is not committed on this cluster for %s", h.SplitTaskId, vc)
	}
	return task.FenceTimeTick, nil
}

func ForActivation(ctx context.Context, store kv.MetaKv, cm storage.ChunkManager, h *messagespb.ActivateSplitMessageHeader, vc string) (*streamingpb.IdempotencySeed, error) {
	fence, err := AdoptionFence(ctx, store, h, vc)
	if err != nil {
		return nil, err
	}
	seed, err := Read(ctx, cm, h.CollectionId, h.SplitTaskId)
	if err != nil {
		return nil, err
	}
	if seed.FenceTimeTick != fence || seed.SourceVchannel != h.SourceVchannel {
		return nil, status.NewInner("split %d local source fence does not match adoption", h.SplitTaskId)
	}
	return seed, nil
}

func Records(seed *streamingpb.IdempotencySeed) []*idempotencyview.Record {
	records := make([]*idempotencyview.Record, 0, len(seed.Entries))
	for _, e := range seed.Entries {
		i := e.Insert
		record := &idempotencyview.Record{SourceMessageID: i.SourceMessageId, LastConfirmedMessageID: i.LastConfirmedMessageId, SourceTimeTick: i.SourceTimetick, IdempotencyKey: e.Idempotency.Key}
		if i.Ids != nil {
			record.InsertResult = &messagespb.IdempotentInsertResult{Ids: i.Ids, RowOffsets: e.Idempotency.RowOffsets}
		}
		records = append(records, record)
	}
	return records
}
