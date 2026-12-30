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
	"cmp"
	"context"
	"maps"
	"slices"
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache"
	"github.com/milvus-io/milvus/internal/flushcommon/metacache/pkoracle"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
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
	// SchemaAt resolves the historical collection schema for UPDATEs during Materialize.
	SchemaAt       func(uint64) *schemapb.CollectionSchema
	VChannel       string
	TargetTimeTick uint64
	Entries        []*streamingpb.TransformLogEntry
	// WAL consumers supply each Delete's complete position, used for both
	// endpoints of an output L0. Summary consumers only supply timestamps.
	DeletePositions map[uint64]*msgpb.MsgPosition
	MaxRows         uint64
	MaxBytes        uint64
	outputs         batchOutputs
}

// DELETEs for one partition and TimeTick stay together. A nil value in
// batchOutputs marks a delete interval whose registration was acknowledged.
type groupInterval struct {
	partition int64
	from, to  uint64
}

type batchOutputs map[groupInterval]*groupOutput

type groupOutput struct {
	id   int64
	pack *syncmgr.SyncPack
}

func (req MaterializeRequest) updateSchemaAt(tt uint64) (*schemapb.CollectionSchema, error) {
	if req.SchemaAt != nil {
		if schema := req.SchemaAt(tt); schema != nil {
			return schema, nil
		}
	}
	return nil, merr.WrapErrDataIntegrityMsg("missing delta schema at %d", tt)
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
	groups, err := splitMaterializeGroups(req, collectionID)
	if err != nil {
		return err
	}
	for _, group := range groups {
		// An UPDATE can cover the exact same partition and ticks as a DELETE.
		// Only deletes participate in file reuse across scheduler retries.
		var outputs batchOutputs
		if group.operation == deltacodec.Delete {
			outputs = req.outputs
		}
		key := groupInterval{group.delta.Layout.PartitionID, group.fromTimeTick, group.toTimeTick}
		out, exists := outputs[key]
		if exists && out == nil {
			continue
		}
		if !exists {
			id, err := m.allocator.AllocOne()
			if err != nil {
				return err
			}
			out = &groupOutput{id: id, pack: new(syncmgr.SyncPack)}
			if group.operation == deltacodec.Delete {
				out.pack.WithStreamingL0()
			} else {
				out.pack.WithLevel(datapb.SegmentLevel_L0).WithDataSource(metrics.StreamingDataSourceLabel)
			}
			if outputs != nil {
				outputs[key] = out
			}
		}
		if err := m.materializeGroup(ctx, req, collectionID, group, out); err != nil {
			return err
		}
		if outputs != nil {
			outputs[key] = nil
		}
	}
	return nil
}

func (m *SyncMaterializer) materializeGroup(
	ctx context.Context,
	req MaterializeRequest,
	collectionID int64,
	group materializeGroup,
	out *groupOutput,
) error {
	segmentID := out.id
	vchannel := req.VChannel
	startPosition := &msgpb.MsgPosition{ChannelName: vchannel, Timestamp: group.fromTimeTick}
	if pos := req.DeletePositions[group.fromTimeTick]; pos != nil {
		startPosition = proto.Clone(pos).(*msgpb.MsgPosition)
	}
	checkpoint := &msgpb.MsgPosition{ChannelName: vchannel, Timestamp: group.toTimeTick}
	if pos := req.DeletePositions[group.toTimeTick]; pos != nil {
		checkpoint = proto.Clone(pos).(*msgpb.MsgPosition)
	}
	schema := materializeSchema(group.delta.Layout.PKType)
	if group.operation == deltacodec.Update {
		historical, err := req.updateSchemaAt(group.fromTimeTick)
		if err != nil {
			return err
		}
		schema.Properties = historical.GetProperties()
	}
	metaCache := newMaterializeMetaCache(collectionID, vchannel, schema)
	metaCache.AddSegment(&datapb.SegmentInfo{
		ID:             segmentID,
		CollectionID:   collectionID,
		PartitionID:    group.delta.Layout.PartitionID,
		InsertChannel:  vchannel,
		StartPosition:  startPosition,
		State:          commonpb.SegmentState_Growing,
		Level:          datapb.SegmentLevel_L0,
		StorageVersion: storage.StorageV2,
	}, func(_ *datapb.SegmentInfo) pkoracle.PkStat {
		return pkoracle.NewBloomFilterSet()
	}, metacache.NoneBm25StatsFactory, metacache.SetStartPosRecorded(false))

	pack := out.pack.
		WithCollectionID(collectionID).
		WithPartitionID(group.delta.Layout.PartitionID).
		WithChannelName(vchannel).
		WithSegmentID(segmentID).
		WithStartPosition(startPosition).
		WithCheckpoint(checkpoint).
		WithTimeRange(group.fromTimeTick, group.toTimeTick).
		WithBatchRows(0).
		WithFlush()
	if group.operation == deltacodec.Delete {
		deletes := &storage.DeleteData{
			Pks: make([]storage.PrimaryKey, 0, group.logicalRows),
			Tss: make([]storage.Timestamp, 0, group.logicalRows),
		}
		for _, row := range group.delta.Rows {
			for _, pk := range row.PrimaryKeys.GetIntId().GetData() {
				deletes.Append(storage.NewInt64PrimaryKey(pk), row.TimeTick)
			}
			for _, pk := range row.PrimaryKeys.GetStrId().GetData() {
				deletes.Append(storage.NewVarCharPrimaryKey(pk), row.TimeTick)
			}
		}
		pack.WithDeleteData(deletes)
	} else {
		pack.WithMutationDelta(&group.delta)
	}
	// A delayed task keeps only file metadata. Summary still owns and
	// supplies the rows if the next execution needs to rebuild a writer.
	defer pack.ReleaseData()

	task := syncmgr.NewSyncTask().
		WithAllocator(m.allocator).
		WithChunkManager(m.chunkManager).
		WithMetaWriter(m.metaWriter).
		WithMetaCache(metaCache).
		WithSchema(schema).
		WithSyncPack(pack).
		WithStorageConfig(packed.CreateStorageConfig())

	mlog.Info(ctx, "materialize mutations into l0 segment",
		mlog.FieldCollectionID(collectionID),
		mlog.FieldPartitionID(group.delta.Layout.PartitionID),
		mlog.FieldSegmentID(segmentID),
		mlog.String("vchannel", vchannel),
		mlog.Uint64("targetTimeTick", req.TargetTimeTick),
		mlog.Uint64("rows", group.logicalRows),
		mlog.Uint64("bytes", group.bytes),
	)
	// Bound coordinator client retries; the WAL task scheduler owns later attempts.
	return task.Run(retry.WithMaxAttemptsContext(ctx, 3))
}

type materializeGroup struct {
	operation    deltacodec.Operation
	delta        storage.MutationDelta
	fields       map[int64]deltacodec.Field
	logicalRows  uint64
	fromTimeTick uint64
	toTimeTick   uint64
	bytes        uint64
}

func (g *materializeGroup) collectUpdateFields(rows []deltacodec.Row, fields map[int64]*schemapb.FieldSchema) error {
	if g.fields == nil {
		g.fields = make(map[int64]deltacodec.Field, len(rows[0].Assignments))
	}
	for _, r := range rows {
		for _, a := range r.Assignments {
			f := fields[a.GetFieldId()]
			if f == nil {
				return merr.WrapErrDataIntegrityMsg("missing delta field %d at %d", a.GetFieldId(), r.TimeTick)
			}
			if a.GetLiteral().GetSetNull() && !f.GetNullable() {
				return merr.WrapErrDataIntegrityMsg("NULL assignment to required UPDATE field %d at %d", f.GetFieldID(), r.TimeTick)
			}
			if _, exists := g.fields[f.GetFieldID()]; exists {
				continue
			}
			field := deltacodec.Field{ID: f.GetFieldID(), Type: f.GetDataType(), Nullable: f.GetNullable(), Element: f.GetElementType()}
			if field.Type == schemapb.DataType_Array {
				field.ElementNullable = &f.ElementNullable
			}
			g.fields[field.ID] = field
		}
	}
	return nil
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

// splitMaterializeGroups validates every mutation before writing any output.
// Each (scope, operation, TimeTick) stays in one file, even above the soft limits.
func splitMaterializeGroups(req MaterializeRequest, collectionID int64) ([]materializeGroup, error) {
	maxRows, maxBytes := req.MaxRows, req.MaxBytes
	if maxRows == 0 {
		maxRows = defaultMaterializeMaxRows
	}
	if maxBytes == 0 {
		maxBytes = defaultMaterializeMaxBytes
	}
	var groups []materializeGroup
	type groupKey struct {
		scope     int64
		operation deltacodec.Operation
	}
	current := map[groupKey]*materializeGroup{}
	finish := func(key groupKey) {
		g := current[key]
		g.delta.Layout.Fields = slices.Collect(maps.Values(g.fields))
		g.fields = nil
		sort.Slice(g.delta.Layout.Fields, func(i, j int) bool { return g.delta.Layout.Fields[i].ID < g.delta.Layout.Fields[j].ID })
		groups = append(groups, *g)
		delete(current, key)
	}
	type tickGroup struct {
		rows        []deltacodec.Row
		bytes, keys uint64
	}
	batches := map[groupKey]*tickGroup{}
	var ordered []groupKey
	var cachedSchema *schemapb.CollectionSchema
	var cachedPKType schemapb.DataType
	var fields map[int64]*schemapb.FieldSchema
	for begin := 0; begin < len(req.Entries); {
		tt := req.Entries[begin].GetTimeTick()
		var schema *schemapb.CollectionSchema
		var pkType schemapb.DataType
		ordered = ordered[:0]
		add := func(scope int64, r deltacodec.Row, bytes int) error {
			count := messageutil.PrimaryKeyCount(r.PrimaryKeys)
			if count == 0 && r.Operation == deltacodec.Delete {
				return nil
			}
			rowPKType := schemapb.DataType_Int64
			if r.PrimaryKeys.GetStrId() != nil {
				rowPKType = schemapb.DataType_VarChar
			}
			// A historical delete may carry only its typed PKs and TimeTick.
			if pkType == schemapb.DataType_None {
				pkType = rowPKType
			}
			if count == 0 || rowPKType != pkType {
				return merr.WrapErrDataIntegrityMsg("delta primary keys mismatch schema at %d", tt)
			}
			key := groupKey{scope: scope, operation: r.Operation}
			g := batches[key]
			if g == nil {
				g = &tickGroup{}
				batches[key] = g
			}
			if len(g.rows) == 0 {
				ordered = append(ordered, key)
			}
			g.rows = append(g.rows, r)
			g.bytes += uint64(bytes)
			g.keys += uint64(count)
			return nil
		}
		for begin < len(req.Entries) && req.Entries[begin].GetTimeTick() == tt {
			e := req.Entries[begin]
			begin++
			for _, d := range e.GetDelete().GetBlocks() {
				row := deltacodec.Row{TimeTick: tt, Operation: deltacodec.Delete, PrimaryKeys: d.GetPrimaryKeys()}
				if err := add(d.GetPartitionId(), row, proto.Size(d)); err != nil {
					return nil, err
				}
			}
			if e.GetUpdate() != nil && schema == nil {
				var err error
				schema, err = req.updateSchemaAt(tt)
				if err != nil {
					return nil, err
				}
				if schema != cachedSchema {
					pk, err := typeutil.GetPrimaryFieldSchema(schema)
					if err != nil {
						return nil, merr.WrapErrDataIntegrity(err, "missing primary key in delta schema at %d", tt)
					}
					cachedSchema = schema
					cachedPKType = pk.GetDataType()
					fields = make(map[int64]*schemapb.FieldSchema, len(schema.GetFields()))
					for _, f := range schema.GetFields() {
						fields[f.GetFieldID()] = f
					}
				}
				if pkType != schemapb.DataType_None && pkType != cachedPKType {
					return nil, merr.WrapErrDataIntegrityMsg("delta primary keys mismatch schema at %d", tt)
				}
				pkType = cachedPKType
			}
			for _, b := range e.GetUpdate().GetBlocks() {
				if len(b.GetAssignments()) == 0 || b.SchemaVersion == nil || b.GetSchemaVersion() != schema.GetVersion() {
					return nil, merr.WrapErrDataIntegrityMsg("invalid delta payload or schema version at %d", tt)
				}
				if err := add(b.GetPartitionId(), deltacodec.Row{TimeTick: tt, Operation: deltacodec.Update, PrimaryKeys: b.GetPrimaryKeys(), Assignments: b.GetAssignments()}, proto.Size(b)); err != nil {
					return nil, err
				}
			}
		}
		for _, key := range ordered {
			batch := batches[key]
			g := current[key]
			if g != nil && (g.delta.Layout.PKType != pkType || g.bytes+batch.bytes > maxBytes || g.logicalRows+batch.keys > maxRows) {
				finish(key)
				g = nil
			}
			if g == nil {
				layout := deltacodec.Layout{CollectionID: collectionID, VChannel: req.VChannel, PartitionID: key.scope, PKType: pkType}
				if err := layout.ValidateIdentity(); err != nil {
					return nil, err
				}
				g = &materializeGroup{operation: key.operation, fromTimeTick: tt, delta: storage.MutationDelta{Layout: layout}}
				current[key] = g
			}
			if key.operation == deltacodec.Update {
				if err := g.collectUpdateFields(batch.rows, fields); err != nil {
					return nil, err
				}
			}
			g.toTimeTick = tt
			g.logicalRows += batch.keys
			g.bytes += batch.bytes
			g.delta.Rows = append(g.delta.Rows, batch.rows...)
			clear(batch.rows)
			batch.rows = batch.rows[:0]
			batch.bytes, batch.keys = 0, 0
		}
	}
	for _, key := range slices.SortedFunc(maps.Keys(current), func(a, b groupKey) int {
		if order := cmp.Compare(a.scope, b.scope); order != 0 {
			return order
		}
		return cmp.Compare(a.operation, b.operation)
	}) {
		finish(key)
	}
	return groups, nil
}
