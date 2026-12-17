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
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func Key(root string, collectionID, taskID int64) string {
	return path.Join(root, "idempotency_seed", strconv.FormatInt(collectionID, 10), strconv.FormatInt(taskID, 10)+".pb")
}

// Export requires durable Summary coverage of the source switch tick. The
// parent seed covers keys inherited by a source that was itself a split target.
func Export(ctx context.Context, cm storage.ChunkManager, summary *walsummary.Manager, collectionID, taskID int64, source string, switchTick uint64, ttl time.Duration, parent *streamingpb.IdempotencySeedRef) error {
	if summary.LastAcked() < switchTick {
		summary.RequestFlushThrough(switchTick)
		return status.NewInner("local WALSummary has not covered split switch %d", switchTick)
	}
	var from uint64
	if tsoutil.PhysicalTime(switchTick).UnixMilli() > ttl.Milliseconds() {
		// Summary's lower bound is exclusive.
		from = tsoutil.AddPhysicalDurationOnTs(switchTick, -ttl) - 1
	}
	sections, err := summary.ReadIdempotencyEntries(ctx, source, from, switchTick)
	if err != nil {
		return err
	}
	seed := &streamingpb.IdempotencySeed{TaskId: taskID, CollectionId: collectionID, SourceVchannel: source, SwitchTimeTick: switchTick}
	if parent != nil && tsoutil.CalculateDuration(switchTick, parent.ExpireTs) < 0 {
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
	if seed.TaskId != taskID || seed.CollectionId != collectionID || seed.SourceVchannel == "" || seed.SwitchTimeTick == 0 {
		return nil, status.NewInner("invalid local idempotency seed for split %d", taskID)
	}
	for _, e := range seed.Entries {
		i := e.GetInsert()
		if e.GetIdempotency().GetKey() == "" || i.GetSourceMessageId() == nil || i.GetLastConfirmedMessageId() == nil || i.GetSourceTimetick() == 0 || i.GetSourceTimetick() > seed.SwitchTimeTick {
			return nil, status.NewInner("invalid source record in split seed %d", taskID)
		}
	}
	return &seed, nil
}

// ForActivation reads and validates the cluster-local IdempotencySeed exported
// by Stage 1 on the source shard. On a CDC secondary where target delivery
// overtakes source replay, ErrIoKeyNotFound returns a retriable error so the
// producer retries until the local source finishes exporting its seed.
func ForActivation(ctx context.Context, cm storage.ChunkManager, h *messagespb.SwitchShardSplitMessageHeader, vc string, replicated bool) (*streamingpb.IdempotencySeed, error) {
	if !slices.Contains(h.GetTargetVchannels(), vc) {
		return nil, status.NewUnrecoverableError("split %d does not target %s", h.SplitTaskId, vc)
	}
	seed, err := Read(ctx, cm, h.CollectionId, h.SplitTaskId)
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return nil, status.NewInner("waiting for local source idempotency seed for split %d on %s", h.SplitTaskId, vc)
	}
	if err != nil {
		return nil, err
	}
	if seed.SourceVchannel != h.SourceVchannel {
		return nil, status.NewUnrecoverableError("local idempotency seed source mismatch for split %d", h.SplitTaskId)
	}
	if !replicated && h.SwitchTimeTick != 0 && h.SwitchTimeTick < seed.SwitchTimeTick {
		return nil, status.NewInner("header switch tick %d precedes local idempotency seed switch tick %d for split %d", h.SwitchTimeTick, seed.SwitchTimeTick, h.SplitTaskId)
	}
	return seed, nil
}

func Records(seed *streamingpb.IdempotencySeed) []*idempotencyview.Record {
	records := make([]*idempotencyview.Record, 0, len(seed.Entries))
	for _, e := range seed.Entries {
		i := e.Insert
		record := &idempotencyview.Record{
			SourceMessageID:        i.SourceMessageId,
			LastConfirmedMessageID: i.LastConfirmedMessageId,
			SourceTimeTick:         i.SourceTimetick,
			IdempotencyKey:         e.Idempotency.Key,
		}
		if i.Ids != nil {
			record.InsertResult = &messagespb.IdempotentInsertResult{
				Ids:        i.Ids,
				RowOffsets: e.Idempotency.RowOffsets,
			}
		}
		records = append(records, record)
	}
	return records
}
