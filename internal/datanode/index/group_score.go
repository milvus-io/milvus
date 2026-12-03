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

package index

import (
	"context"
	"math"
	"slices"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzecgowrapper"
	"github.com/milvus-io/milvus/pkg/v3/proto/clusteringpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func (st *statsTask) measureSegmentScore(ctx context.Context) error {
	ref := st.req.GetClusterSnapshot()
	scope := ref.GetScope()
	if st.req.GetSegmentID() <= 0 || st.req.GetClusterGroupId() <= 0 || st.req.GetNumRows() < 0 ||
		scope == nil || scope.GetCollectionId() != st.req.GetCollectionID() ||
		scope.GetPartitionId() != st.req.GetPartitionID() || scope.GetChannel() != st.req.GetInsertChannel() {
		return merr.WrapErrDataIntegrityMsg("cluster score task scope or segment metadata is invalid")
	}
	root := st.req.GetStorageConfig().GetRootPath()
	parsedScope, parsedVer, ok := metautil.ParseClusterStatsSnapshotPath(root, ref.GetPath())
	if !ok || parsedVer != ref.GetVersion() || !proto.Equal(parsedScope, scope) {
		return merr.WrapErrDataIntegrityMsg("cluster score snapshot path %q is outside storage root", ref.GetPath())
	}
	raw, err := st.cm.Read(ctx, ref.GetPath())
	if err != nil {
		return err
	}
	snapshot, err := clusterutil.UnmarshalSnapshot(raw)
	if err != nil {
		return err
	}
	md := snapshot.Metadata()
	if err = clusterutil.ValidateSnapshotBinding(md, ref); err != nil {
		return merr.WrapErrDataIntegrity(err, "mismatched cluster score snapshot")
	}
	field := typeutil.GetField(st.req.GetSchema(), scope.GetFieldId())
	if field == nil || field.GetNullable() {
		return merr.WrapErrDataIntegrityMsg("cluster score field is absent or nullable")
	}
	switch field.GetDataType() {
	case schemapb.DataType_FloatVector, schemapb.DataType_Float16Vector, schemapb.DataType_BFloat16Vector:
	default:
		return merr.WrapErrDataIntegrityMsg("cluster score unsupported vector data type %s", field.GetDataType())
	}
	dim, err := typeutil.GetDim(field)
	if err != nil || dim != md.GetDim() || field.GetDataType() != md.GetDataType() {
		return merr.WrapErrDataIntegrityMsg("cluster score vector schema differs from snapshot")
	}
	if st.req.GetNumRows() == 0 {
		st.manager.StoreClusterScoreResult(
			st.req.GetClusterID(), st.req.GetTaskID(), st.info,
			st.req.GetCollectionID(), st.req.GetPartitionID(), st.req.GetSegmentID(),
			st.req.GetInsertChannel(), 0, 0, 0,
		)
		return nil
	}
	if !strings.HasPrefix(md.GetCentroidsFile(), metautil.ClusterAttemptsPrefix(root)) || strings.Contains(md.GetCentroidsFile(), "..") {
		return merr.WrapErrDataIntegrityMsg("cluster score centroid file %q is outside attempt prefix", md.GetCentroidsFile())
	}
	keyBytes, err := st.cm.Size(ctx, md.GetCentroidsFile())
	if err != nil {
		return err
	}
	if keyBytes <= 0 || keyBytes != md.GetCentroidsFileSize() {
		return merr.WrapErrDataIntegrityMsg("cluster score centroid file size differs from snapshot")
	}
	keys, err := st.cm.Read(ctx, md.GetCentroidsFile())
	if err != nil {
		return err
	}
	owner, err := analyzecgowrapper.OpenClusterOwnership(keys, md.GetDataType(), md.GetMetricType(), paramtable.Get().KnowhereConfig.ClusterType.GetValue())
	if err != nil {
		return err
	}
	defer owner.Close()

	valueBytes := 2
	if md.GetDataType() == schemapb.DataType_FloatVector {
		valueBytes = 4
	}
	if dim <= 0 || dim > int64(math.MaxInt32/valueBytes) {
		return merr.WrapErrDataIntegrityMsg("invalid vector width")
	}
	width := int(dim) * valueBytes

	var manifestBase string
	if manifest := st.req.GetManifestPath(); manifest != "" {
		manifestBase, _, err = packed.UnmarshalManifestPath(manifest)
		if err != nil {
			return err
		}
	}
	paths, rows, err := packed.NewStatsResolver(st.req.GetManifestPath(), st.req.GetStorageConfig()).
		WithClusterStatsLogs(st.req.GetClusterStatsLogs()).
		ClusterRowStats(scope.GetFieldId(), root, st.req.GetCollectionID(), st.req.GetPartitionID(), st.req.GetSegmentID())
	if err != nil {
		return err
	}
	if err := clusterutil.ValidateRowStatsChunks(paths, rows, st.req.GetNumRows()); err != nil {
		return merr.WrapErrDataIntegrity(err, "invalid cluster score row statistics")
	}
	if !metautil.MatchesClusterRowStatsPaths(root, manifestBase, st.req.GetCollectionID(), st.req.GetPartitionID(), st.req.GetSegmentID(), scope.GetFieldId(), paths) {
		return merr.WrapErrDataIntegrityMsg("foreign cluster score row statistics for segment %d", st.req.GetSegmentID())
	}

	n, err := clusterutil.ScoreSampleCount(st.req.GetNumRows(), st.req.GetScoreSampleRatio())
	if err != nil {
		return err
	}
	info, err := st.scoreSegmentInfo(field, dim)
	if err != nil {
		return err
	}
	cursor := scoreMembershipReader{paths: paths, rows: rows, cm: st.cm, snapshot: snapshot, group: st.req.GetClusterGroupId()}
	seed := uint64(st.req.GetSegmentID()) ^ (uint64(ref.GetVersion()) * 0x9e3779b97f4a7c15)
	var sampleRows, totalHits int64
	err = analyzecgowrapper.VisitClusterSample(ctx, info, st.pluginContext, n, seed, func(first int64, data []byte) error {
		batchRows := len(data) / width
		offsets, err := cursor.offsets(ctx, first, batchRows)
		if err != nil {
			return err
		}
		hits, err := owner.Measure(data, offsets)
		if err != nil {
			return err
		}
		for _, hit := range hits {
			totalHits += int64(hit)
		}
		sampleRows += int64(batchRows)
		return nil
	})
	if err != nil {
		return err
	}
	st.manager.StoreClusterScoreResult(
		st.req.GetClusterID(), st.req.GetTaskID(), st.info,
		st.req.GetCollectionID(), st.req.GetPartitionID(), st.req.GetSegmentID(),
		st.req.GetInsertChannel(), st.req.GetNumRows(), sampleRows, totalHits,
	)
	return nil
}

func (st *statsTask) scoreSegmentInfo(f *schemapb.FieldSchema, dim int64) (*clusteringpb.AnalyzeInfo, error) {
	segID := st.req.GetSegmentID()
	source := &indexpb.SegmentStats{ID: segID, NumRows: st.req.GetNumRows(), ManifestPath: st.req.GetManifestPath()}
	if st.req.GetManifestPath() == "" {
		var matched *indexpb.AnalyzeColumnGroup
		for _, g := range st.req.GetInsertLogs() {
			if g.GetFieldID() == f.GetFieldID() || slices.Contains(g.GetChildFields(), f.GetFieldID()) {
				ids := make([]int64, 0, len(g.GetBinlogs()))
				for _, b := range g.GetBinlogs() {
					id := b.GetLogID()
					if id == 0 && b.GetLogPath() != "" {
						var err error
						id, err = binlog.GetLogIDFromBingLogPath(b.GetLogPath())
						if err != nil {
							return nil, err
						}
					}
					ids = append(ids, id)
				}
				matched = &indexpb.AnalyzeColumnGroup{GroupId: g.GetFieldID(), LogIds: ids}
				break
			}
		}
		if matched == nil || len(matched.LogIds) == 0 {
			return nil, merr.WrapErrDataIntegrityMsg("missing cluster score vector input")
		}
		if st.req.GetStorageVersion() == storage.StorageV2 {
			source.PackedLog = matched
		} else {
			source.LogIDs = matched.LogIds
		}
	}
	return buildAnalyzeInfo(&workerpb.AnalyzeRequest{
		TaskID:        st.req.GetTaskID(),
		CollectionID:  st.req.GetCollectionID(),
		PartitionID:   st.req.GetPartitionID(),
		Version:       st.req.GetTaskVersion(),
		StorageConfig: st.req.GetStorageConfig(),
		FieldID:       f.GetFieldID(),
		Field:         f,
		Dim:           dim,
		FieldType:     f.GetDataType(),
		Mode:          clusteringpb.AnalyzeMode_AssignOnly,
		SegmentStats:  map[int64]*indexpb.SegmentStats{segID: source},
	}), nil
}

// Sample callbacks arrive in physical row order. Only row-stat chunks touched
// by the sample are read, and one decoded chunk is retained at any time.
type scoreMembershipReader struct {
	paths       []string
	rows        []int64
	cm          storage.ChunkManager
	snapshot    *clusterutil.Snapshot
	group, base int64
	stats       *clusterutil.VectorRowStats
}

func (r *scoreMembershipReader) offsets(ctx context.Context, first int64, count int) ([]uint32, error) {
	out := make([]uint32, 0, count)
	for len(out) < count {
		for len(r.rows) > 0 && first-r.base >= r.rows[0] {
			r.base += r.rows[0]
			r.paths = r.paths[1:]
			r.rows = r.rows[1:]
			r.stats = nil
		}
		if len(r.rows) == 0 || first < r.base {
			return nil, merr.WrapErrDataIntegrityMsg("cluster score row outside membership stats")
		}
		if r.stats == nil {
			raw, err := r.cm.Read(ctx, r.paths[0])
			if err != nil {
				return nil, err
			}
			r.stats, err = clusterutil.UnmarshalRowStats(raw, r.rows[0])
			if err != nil {
				return nil, err
			}
		}
		pos := first - r.base
		take := min(int64(count-len(out)), r.rows[0]-pos)
		for _, id := range r.stats.ClusterIDs[pos : pos+take] {
			offset, ok := r.snapshot.Offset(id)
			group, exists := r.snapshot.Group(id)
			if !ok || !exists || group != r.group || uint64(offset) > math.MaxUint32 {
				return nil, merr.WrapErrDataIntegrityMsg("cluster score row has invalid stored cluster %d for group %d", id, r.group)
			}
			out = append(out, uint32(offset))
		}
		first += take
	}
	return out, nil
}
