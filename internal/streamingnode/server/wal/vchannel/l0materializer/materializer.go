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

package l0materializer

import (
	"context"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	defaultMaterializeMaxRows  = 500000
	defaultMaterializeMaxBytes = 32 * 1024 * 1024
)

type Materializer interface {
	Materialize(context.Context, MaterializeRequest) error
}

type MaterializeRequest struct {
	VChannel       string
	TargetTimeTick uint64
	Entries        []*streamingpb.TransformLogEntry
	// WAL consumers supply each Delete's complete position, used for both
	// endpoints of an output L0. Summary consumers only supply timestamps.
	DeletePositions map[uint64]*msgpb.MsgPosition
	MaxRows         uint64
	MaxBytes        uint64
}

type SyncMaterializer struct {
	chunkManager storage.ChunkManager
	allocator    allocator.Interface
	metaWriter   syncmgr.MetaWriter
}

func NewSyncMaterializer(
	chunkManager storage.ChunkManager,
	allocator allocator.Interface,
	metaWriter syncmgr.MetaWriter,
) *SyncMaterializer {
	return &SyncMaterializer{
		chunkManager: chunkManager,
		allocator:    allocator,
		metaWriter:   metaWriter,
	}
}

func (m *SyncMaterializer) Materialize(ctx context.Context, req MaterializeRequest) error {
	if len(req.Entries) == 0 {
		return nil
	}
	if m.chunkManager == nil {
		return merr.WrapErrServiceInternalMsg("chunk manager is nil")
	}
	if m.allocator == nil {
		return merr.WrapErrServiceInternalMsg("id allocator is nil")
	}
	if m.metaWriter == nil {
		return merr.WrapErrServiceInternalMsg("meta writer is nil")
	}
	collectionID := funcutil.GetCollectionIDFromVChannel(req.VChannel)
	if collectionID <= 0 {
		return merr.WrapErrServiceInternalMsg("invalid vchannel %q for L0 materialization", req.VChannel)
	}
	for _, group := range splitMaterializeGroups(req) {
		if err := m.materializeGroup(ctx, req, collectionID, group); err != nil {
			return err
		}
	}
	return nil
}

func (m *SyncMaterializer) materializeGroup(
	ctx context.Context,
	req MaterializeRequest,
	collectionID int64,
	group materializeGroup,
) error {
	segmentID, err := m.allocator.AllocOne()
	if err != nil {
		return err
	}
	vchannel := req.VChannel
	startPosition := &msgpb.MsgPosition{ChannelName: vchannel, Timestamp: group.fromTimeTick}
	if pos := req.DeletePositions[group.fromTimeTick]; pos != nil {
		startPosition = proto.Clone(pos).(*msgpb.MsgPosition)
	}
	checkpoint := &msgpb.MsgPosition{ChannelName: vchannel, Timestamp: group.toTimeTick}
	if pos := req.DeletePositions[group.toTimeTick]; pos != nil {
		checkpoint = proto.Clone(pos).(*msgpb.MsgPosition)
	}
	schema := materializeSchema(group.pkType)
	metaCache := newMaterializeMetaCache(collectionID, vchannel, schema)
	metaCache.AddSegment(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    group.partitionID,
		InsertChannel:  vchannel,
		StartPosition:  startPosition,
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L0,
		StorageVersion: storage.StorageV2,
	}, func(_ *datapb.SegmentInfo) pkoracle.PkStat {
		return pkoracle.NewBloomFilterSet()
	}, metacache.NoneBm25StatsFactory, metacache.SetStartPosRecorded(false))

	pack := (&syncmgr.SyncPack{}).
		WithDeleteData(storage.NewDeleteData(group.pks, group.timestamps)).
		WithCollectionID(collectionID).
		WithPartitionID(group.partitionID).
		WithChannelName(vchannel).
		WithSegmentID(segmentID).
		WithStartPosition(startPosition).
		WithCheckpoint(checkpoint).
		WithTimeRange(group.fromTimeTick, group.toTimeTick).
		WithLevel(datapb.SegmentLevel_L0).
		WithDataSource(metrics.StreamingDataSourceLabel).
		WithBatchRows(0).
		WithFlush()

	task := syncmgr.NewSyncTask().
		WithAllocator(m.allocator).
		WithChunkManager(m.chunkManager).
		WithMetaWriter(m.metaWriter).
		WithMetaCache(metaCache).
		WithSchema(schema).
		WithSyncPack(pack).
		WithStorageConfig(packed.CreateStorageConfig())

	mlog.Info(ctx, "materialize deletes into l0 segment",
		mlog.FieldCollectionID(collectionID),
		mlog.FieldPartitionID(group.partitionID),
		mlog.FieldSegmentID(segmentID),
		mlog.String("vchannel", vchannel),
		mlog.Uint64("targetTimeTick", req.TargetTimeTick),
		mlog.Int64("rows", int64(len(group.pks))),
		mlog.Uint64("bytes", group.bytes),
	)
	// Bound coordinator client retries; the WAL task scheduler owns later attempts.
	return task.Run(retry.WithMaxAttemptsContext(ctx, 3))
}

type materializeGroup struct {
	partitionID  int64
	pkType       schemapb.DataType
	pks          []storage.PrimaryKey
	timestamps   []uint64
	fromTimeTick uint64
	toTimeTick   uint64
	bytes        uint64
}

func splitMaterializeGroups(req MaterializeRequest) []materializeGroup {
	maxRows := req.MaxRows
	if maxRows == 0 {
		maxRows = defaultMaterializeMaxRows
	}
	maxBytes := req.MaxBytes
	if maxBytes == 0 {
		maxBytes = defaultMaterializeMaxBytes
	}
	groups := make([]materializeGroup, 0)
	currentByPartition := make(map[int64]*materializeGroup)
	// Reuse this map across TimeTicks. A transaction can have many blocks for
	// the same partition; account for all of them before choosing an L0.
	tickSizes := make(map[int64]struct{ rows, bytes uint64 })
	flushCurrent := func(partitionID int64) {
		group := currentByPartition[partitionID]
		if group == nil || len(group.pks) == 0 {
			return
		}
		groups = append(groups, *group)
		delete(currentByPartition, partitionID)
	}
	for begin := 0; begin < len(req.Entries); {
		timeTick := req.Entries[begin].GetTimeTick()
		end := begin + 1
		for end < len(req.Entries) && req.Entries[end].GetTimeTick() == timeTick {
			end++
		}
		clear(tickSizes)
		for _, entry := range req.Entries[begin:end] {
			for _, block := range entry.GetDelete().GetBlocks() {
				rows := uint64(typeutil.GetSizeOfIDs(block.GetPrimaryKeys()))
				if rows == 0 {
					continue
				}
				size := tickSizes[block.GetPartitionId()]
				size.rows += rows
				size.bytes += uint64(proto.Size(block))
				tickSizes[block.GetPartitionId()] = size
			}
		}
		for _, entry := range req.Entries[begin:end] {
			for _, block := range entry.GetDelete().GetBlocks() {
				if typeutil.GetSizeOfIDs(block.GetPrimaryKeys()) == 0 {
					continue
				}
				pks := storage.ParseIDs2PrimaryKeys(block.GetPrimaryKeys())
				partitionID := block.GetPartitionId()
				group := currentByPartition[partitionID]
				size := tickSizes[partitionID]
				startsTimeTick := group == nil || group.toTimeTick != timeTick
				// Size limits are soft for one (partition, TimeTick). Never
				// publish only part of a transaction at its commit TimeTick.
				if group != nil && startsTimeTick &&
					(group.pkType != pks[0].Type() || exceedsMaterializeLimit(group, size.rows, size.bytes, maxRows, maxBytes)) {
					flushCurrent(partitionID)
					group = nil
				}
				if group == nil {
					group = &materializeGroup{
						partitionID:  partitionID,
						pkType:       pks[0].Type(),
						fromTimeTick: timeTick,
					}
					currentByPartition[partitionID] = group
				}
				if startsTimeTick {
					group.bytes += size.bytes
				}
				group.pks = append(group.pks, pks...)
				for range pks {
					group.timestamps = append(group.timestamps, timeTick)
				}
				group.toTimeTick = timeTick
			}
		}
		begin = end
	}
	for partitionID := range currentByPartition {
		flushCurrent(partitionID)
	}
	return groups
}

func exceedsMaterializeLimit(group *materializeGroup, rows uint64, bytes uint64, maxRows uint64, maxBytes uint64) bool {
	if len(group.pks) == 0 {
		return false
	}
	if maxRows > 0 && uint64(len(group.pks))+rows > maxRows {
		return true
	}
	return maxBytes > 0 && group.bytes+bytes > maxBytes
}

func materializeSchema(pkType schemapb.DataType) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{
				FieldID:      100,
				Name:         "transformlog_pk",
				DataType:     pkType,
				IsPrimaryKey: true,
			},
		},
	}
}

func newMaterializeMetaCache(collectionID int64, vchannel string, schema *schemapb.CollectionSchema) metacache.MetaCache {
	return metacache.NewMetaCache(&datapb.ChannelWatchInfo{
		Vchan: &datapb.VchannelInfo{
			CollectionID: collectionID,
			ChannelName:  vchannel,
		},
		Schema: schema,
	}, func(_ *datapb.SegmentInfo) pkoracle.PkStat {
		return pkoracle.NewBloomFilterSet()
	}, metacache.NoneBm25StatsFactory)
}
