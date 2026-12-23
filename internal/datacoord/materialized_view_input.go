package datacoord

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"strconv"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/dataview"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type materializedViewBase struct {
	id, partition, version int64
	channel                string
	cursor                 uint64
	digest                 [sha256.Size]byte
}

// The Broadcaster already owns the pin when this callback starts. The compact
// digest also covers immutable SegmentInfo fields absent from DataView.
func (s *Server) captureMaterializedViewShard(ctx context.Context, ack message.AckResult[*message.CreateMaterializedViewMessageHeader, *message.CreateMaterializedViewMessageBody]) (proto.Message, error) {
	msg := ack.Message
	if msg.BroadcastHeader().AckMode != message.BroadcastAckModeBarrier || funcutil.IsControlChannel(msg.VChannel()) {
		return nil, nil
	}
	info := msg.MustBody().GetMaterializedViewInfo().GetMeta()
	source := info.GetSourceBinding().GetSourceCollectionId()
	target := info.GetMaterializedViewId()
	_, channelCollectionID, _, err := funcutil.ParseVChannel(msg.VChannel())
	if err != nil || source != channelCollectionID || target <= 0 || target == source || ack.AckDataVersion == nil {
		return nil, merr.WrapErrDataIntegrityMsg("invalid materialized view anchor on %s", msg.VChannel())
	}
	ref, err := s.dataViewManager.Get(ctx, source, ack.AckDataVersion)
	if err != nil {
		return nil, err
	}
	if ref == nil {
		return nil, merr.WrapErrDataIntegrityMsg("missing anchored DataView for %d", source)
	}
	defer ref.Deref()
	selected, err := dataview.CloneShard(ref, msg.VChannel())
	if err != nil {
		return nil, err
	}
	digest, err := s.walkMaterializedViewShard(ctx, source, target, selected, true, nil)
	if err != nil {
		return nil, err
	}
	return &datapb.MaterializedViewBackfillShard{SourceChannel: msg.VChannel(), DataVersion: ack.AckDataVersion, InputDigest: digest}, nil
}

// Walk exactly the requested channel, even when another shard of this
// collection was cut at a different version.
func (s *Server) walkMaterializedViewShard(ctx context.Context, source, target int64, selected *viewpb.DataViewOfShard, capture bool, visit func(materializedViewBase)) ([]byte, error) {
	channel := selected.Vchannel
	h := sha256.New()
	for _, p := range selected.Partitions {
		if len(p.SegmentIds) != len(p.SegmentManifestVersions) || len(p.SegmentIds) != len(p.SegmentTransformStartAfterTimeticks) {
			return nil, merr.WrapErrDataIntegrityMsg("incomplete pinned input on %s", channel)
		}
		for i, id := range p.SegmentIds {
			b := materializedViewBase{
				id: id, partition: p.PartitionId, channel: channel,
				version: p.SegmentManifestVersions[i],
				cursor:  p.SegmentTransformStartAfterTimeticks[i],
			}
			input, err := s.materializedViewInput(ctx, source, target, b, capture)
			if err != nil {
				return nil, err
			}
			data, err := proto.MarshalOptions{Deterministic: true}.Marshal(input)
			if err != nil {
				return nil, err
			}
			h.Write(binary.LittleEndian.AppendUint64(nil, b.cursor))
			h.Write(binary.LittleEndian.AppendUint64(nil, uint64(len(data))))
			h.Write(data)
			if visit != nil {
				b.digest = sha256.Sum256(data)
				visit(b)
			}
		}
	}
	return h.Sum(nil), nil
}

func (s *Server) materializedViewInput(ctx context.Context, source, target int64, base materializedViewBase, capture bool) (*datapb.MaterializedViewBackfillInput, error) {
	if base.cursor == 0 || base.version < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing Transform coverage for segment %d", base.id)
	}
	if base.version == 0 && !capture {
		record, _, err := s.catalog.Get(ctx, metastore.MaterializedViewBackfillInputType, []string{strconv.FormatInt(target, 10), strconv.FormatInt(base.id, 10)})
		if err != nil {
			return nil, err
		}
		return record.(*datapb.MaterializedViewBackfillInput), nil
	}
	// A legacy file can leave the live descriptor as soon as its writer lock
	// is released. Install its GC hold before taking the immutable copy.
	var seg *meta.SegmentInfo
	if base.version == 0 {
		unlock := s.meta.LockSegments(base.id)
		s.meta.MaterializedViews.Hold(target, base.id)
		seg = s.meta.GetSegment(ctx, base.id)
		unlock()
	} else {
		seg = s.meta.GetSegment(ctx, base.id)
	}
	if seg == nil || seg.GetCollectionID() != source || seg.GetPartitionID() != base.partition ||
		seg.GetInsertChannel() != base.channel || seg.GetNumOfRows() <= 0 || seg.GetLevel() == datapb.SegmentLevel_L0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing or mismatched materialized view base %d", base.id)
	}
	// A live base includes the deltas applied before the retention rule was
	// installed. For a fallback parent we also need proof of retention since
	// retirement. Without it, retry under the barrier until the child is ready.
	if capture {
		covered := meta.IsFlush(seg) || (seg.GetCompacted() && seg.GetRetainedL0OnCompaction())
		if !covered || meta.SegmentTransformStart(seg) != base.cursor {
			return nil, merr.WrapErrServiceNotReadyMsg("waiting for a covered replacement of segment %d", base.id)
		}
	}
	desc := materializedViewDescriptor(seg)
	input := &datapb.MaterializedViewBackfillInput{TargetId: target, Base: desc, Rows: seg.GetNumOfRows()}
	if base.version > 0 {
		path, current, err := packed.UnmarshalManifestPath(seg.GetManifestPath())
		if err != nil {
			return nil, merr.Wrapf(err, "resolve source manifest %d", base.id)
		}
		if seg.GetStorageVersion() != storage.StorageV3 || current < base.version || (capture && current != base.version) {
			return nil, merr.WrapErrServiceNotReadyMsg("manifest changed for materialized view input %d", base.id)
		}
		// Clustering can demote an L2 in place without changing this
		// revision. Both levels have the same base reader contract.
		if desc.Level == datapb.SegmentLevel_L2 {
			desc.Level = datapb.SegmentLevel_L1
		}
		desc.Manifest = packed.MarshalManifestPath(path, base.version)
		return input, nil
	}
	if seg.GetStorageVersion() == storage.StorageV3 || desc.Manifest != "" || len(desc.FieldBinlogs) == 0 {
		return nil, merr.WrapErrDataIntegrityMsg("missing legacy files for segment %d", base.id)
	}
	if err := s.catalog.Update(ctx, metastore.UpdateAction{Type: metastore.ActionUpdate, Entry: input}); err != nil {
		return nil, err
	}
	return input, nil
}

func materializedViewDescriptor(seg *meta.SegmentInfo) *datapb.CompactionSegmentBinlogs {
	desc := &datapb.CompactionSegmentBinlogs{
		SegmentID:       seg.GetID(),
		CollectionID:    seg.GetCollectionID(),
		PartitionID:     seg.GetPartitionID(),
		InsertChannel:   seg.GetInsertChannel(),
		Level:           seg.GetLevel(),
		StorageVersion:  seg.GetStorageVersion(),
		CommitTimestamp: seg.GetCommitTimestamp(),
		Manifest:        seg.GetManifestPath(),
	}
	if desc.Manifest == "" {
		desc.FieldBinlogs = seg.GetBinlogs()
		desc.Deltalogs = seg.GetDeltalogs()
	}
	return desc
}

func (s *Server) pinnedMaterializedViewBases(ctx context.Context, source, target int64, ref dataview.DataViewRef, shard *datapb.MaterializedViewBackfillShard) ([]materializedViewBase, error) {
	selected, err := dataview.CloneShard(ref, shard.SourceChannel)
	if err != nil {
		return nil, err
	}
	var bases []materializedViewBase
	digest, err := s.walkMaterializedViewShard(ctx, source, target, selected, false, func(b materializedViewBase) { bases = append(bases, b) })
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(digest, shard.GetInputDigest()) {
		return nil, merr.WrapErrDataIntegrityMsg("changed input for materialized view %d shard %s", target, shard.GetSourceChannel())
	}
	return bases, nil
}
