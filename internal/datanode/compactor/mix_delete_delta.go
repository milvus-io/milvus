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
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/flushcommon/io"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const l2DeleteDeltaBatchCap = 1024

// l2DeleteDeltaAccumulator lazily accumulates negative vector sums for deleted
// or TTL-expired rows physically purged during an L2 MixCompaction, and emits
// a dual-track MCDP delta file (negative track only) on Finish when >= 1 row
// was purged.
type l2DeleteDeltaAccumulator struct {
	ctx        context.Context
	binlogIO   io.BinlogIO
	plan       *datapb.CompactionPlan
	vecField   *schemapb.FieldSchema
	vecWidth   int
	mappingRef *clusteringpb.ClusterSnapshotRef
	deltaPath  string

	initialized bool
	snapshot    *clusterutil.Snapshot
	topoVer     int64
	drift       *analyzecgowrapper.ClusterDrift

	negVecs    []byte
	negOffsets []uint32
	err        error
}

func newL2DeleteDeltaAccumulator(ctx context.Context, binlogIO io.BinlogIO, plan *datapb.CompactionPlan) (*l2DeleteDeltaAccumulator, error) {
	if plan == nil || plan.GetType() != datapb.CompactionType_MixCompaction {
		return nil, nil
	}
	mappingRef := plan.GetClusterMappingSnapshot()
	deltaPath := plan.GetClusterDriftPartialPath()
	if mappingRef == nil || deltaPath == "" || len(plan.GetSegmentBinlogs()) == 0 {
		return nil, nil
	}
	if !clusterutil.HasClusterOwnership(plan.GetSegmentBinlogs()[0]) {
		return nil, nil
	}
	fieldID := mappingRef.GetScope().GetFieldId()
	if fieldID <= 0 {
		fieldID = plan.GetClusteringKeyField()
	}
	var vecField *schemapb.FieldSchema
	for _, f := range plan.GetSchema().GetFields() {
		if f.GetFieldID() == fieldID {
			vecField = f
			break
		}
	}
	if vecField == nil || !typeutil.IsVectorType(vecField.GetDataType()) || vecField.GetNullable() {
		return nil, merr.WrapErrDataIntegrityMsg("invalid vector field %d for L2 delete delta accounting", fieldID)
	}
	dim, err := typeutil.GetDim(vecField)
	if err != nil {
		return nil, err
	}
	return &l2DeleteDeltaAccumulator{
		ctx:        ctx,
		binlogIO:   binlogIO,
		plan:       plan,
		vecField:   vecField,
		vecWidth:   vectorByteWidth(vecField.GetDataType(), dim),
		mappingRef: mappingRef,
		deltaPath:  deltaPath,
	}, nil
}

func (a *l2DeleteDeltaAccumulator) ensureInit() error {
	if a.initialized {
		return nil
	}
	blobs, err := a.binlogIO.Download(a.ctx, []string{a.mappingRef.GetPath()})
	if err != nil {
		return err
	}
	if len(blobs) != 1 {
		return merr.WrapErrDataIntegrityMsg("missing mapping snapshot %s", a.mappingRef.GetPath())
	}
	meta := &clusteringpb.ClusterStatsSnapshot{}
	if err := proto.Unmarshal(blobs[0], meta); err != nil {
		return err
	}
	if err := clusterutil.ValidateSnapshotBinding(meta, a.mappingRef); err != nil {
		return err
	}
	snap, err := clusterutil.NewSnapshot(meta)
	if err != nil {
		return err
	}
	if meta.GetCentroidsFile() == "" {
		return merr.WrapErrDataIntegrityMsg("mapping snapshot %d missing centroids file", meta.GetVersion())
	}
	centroidBlobs, err := a.binlogIO.Download(a.ctx, []string{meta.GetCentroidsFile()})
	if err != nil {
		return err
	}
	if len(centroidBlobs) != 1 || int64(len(centroidBlobs[0])) != meta.GetCentroidsFileSize() {
		return merr.WrapErrDataIntegrityMsg("missing or truncated centroids file %s", meta.GetCentroidsFile())
	}
	drift, err := analyzecgowrapper.OpenClusterDrift(
		centroidBlobs[0],
		meta.GetDataType(),
		meta.GetMetricType(),
		paramtable.Get().KnowhereConfig.ClusterType.GetValue(),
		0,
		uint32(len(meta.GetClusterIds())),
	)
	if err != nil {
		return err
	}
	a.snapshot = snap
	a.topoVer = clusterutil.EffectiveTopologyVersion(meta)
	a.drift = drift
	a.negVecs = make([]byte, 0, l2DeleteDeltaBatchCap*a.vecWidth)
	a.negOffsets = make([]uint32, 0, l2DeleteDeltaBatchCap)
	a.initialized = true
	return nil
}

func (a *l2DeleteDeltaAccumulator) RecordDeleted(r storage.Record, row int) error {
	if a == nil {
		return nil
	}
	if a.err != nil {
		return a.err
	}
	oldCluster := storage.GetRecordClusterData(r)
	if oldCluster == nil || row < 0 || row >= len(oldCluster.Stats.ClusterIDs) {
		a.err = merr.WrapErrDataIntegrityMsg("L2 segment record missing cluster row stats during MixCompaction")
		return a.err
	}
	if err := a.ensureInit(); err != nil {
		a.err = err
		return a.err
	}
	cid := oldCluster.Stats.ClusterIDs[row]
	off, ok := a.snapshot.Offset(cid)
	if !ok {
		a.err = merr.WrapErrDataIntegrityMsg("unknown historical cluster ID %d during L2 MixCompaction", cid)
		return a.err
	}
	vecCol, ok := r.Column(a.vecField.GetFieldID()).(*array.FixedSizeBinary)
	if !ok {
		a.err = merr.WrapErrDataIntegrityMsg("unexpected vector column type for field %d during L2 MixCompaction", a.vecField.GetFieldID())
		return a.err
	}
	rawVec := vecCol.Value(row)
	if len(rawVec) != a.vecWidth {
		a.err = merr.WrapErrDataIntegrityMsg("unexpected vector byte width %d (want %d)", len(rawVec), a.vecWidth)
		return a.err
	}
	a.negVecs = append(a.negVecs, rawVec...)
	a.negOffsets = append(a.negOffsets, uint32(off))
	if len(a.negOffsets) >= l2DeleteDeltaBatchCap {
		if err := a.flush(); err != nil {
			a.err = err
			return a.err
		}
	}
	return nil
}

func (a *l2DeleteDeltaAccumulator) flush() error {
	if len(a.negOffsets) == 0 {
		return nil
	}
	if err := a.drift.AccumulateNegative(a.ctx, a.negVecs, a.negOffsets); err != nil {
		return err
	}
	a.negVecs = a.negVecs[:0]
	a.negOffsets = a.negOffsets[:0]
	return nil
}

func (a *l2DeleteDeltaAccumulator) Err() error {
	if a == nil {
		return nil
	}
	return a.err
}

func (a *l2DeleteDeltaAccumulator) Finish(ctx context.Context) (*clusteringpb.ClusterDeltaRef, error) {
	if a == nil {
		return nil, nil
	}
	if a.err != nil {
		return nil, a.err
	}
	if !a.initialized {
		return nil, nil
	}
	if err := a.flush(); err != nil {
		return nil, err
	}
	partial, err := a.drift.ExportPartial(a.topoVer)
	if err != nil {
		return nil, err
	}
	if partial.Empty() {
		return nil, nil
	}
	raw, err := clusterutil.MarshalDriftPartial(partial)
	if err != nil {
		return nil, err
	}
	if err := a.binlogIO.Upload(ctx, map[string][]byte{a.deltaPath: raw}); err != nil {
		return nil, err
	}
	return &clusteringpb.ClusterDeltaRef{
		Scope:           proto.Clone(a.mappingRef.GetScope()).(*clusteringpb.ClusterScope),
		DeltaId:         a.plan.GetPlanID(),
		Path:            a.deltaPath,
		TopologyVersion: a.topoVer,
		PositiveRows:    partial.Positive.TotalRows(),
		NegativeRows:    partial.Negative.TotalRows(),
		FileSize:        int64(len(raw)),
		CreateTs:        time.Now().Unix(),
	}, nil
}

func (a *l2DeleteDeltaAccumulator) Close() {
	if a != nil && a.drift != nil {
		_ = a.drift.Close()
		a.drift = nil
	}
}
