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

package meta

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Catalog reload can reorder the field records and expand size estimates.
// Only the ordered physical objects within each column group identify input.
func clusterRevisionLogs(fields []*datapb.FieldBinlog) ([]*datapb.FieldBinlog, error) {
	logs := make([]*datapb.FieldBinlog, 0, len(fields))
	for _, field := range fields {
		group := &datapb.FieldBinlog{FieldID: field.GetFieldID(), ChildFields: field.GetChildFields()}
		for _, log := range field.GetBinlogs() {
			id := log.GetLogID()
			if key := log.GetLogPath(); key != "" {
				var err error
				id, err = strconv.ParseInt(key[strings.LastIndexByte(key, '/')+1:], 10, 64)
				if err != nil {
					return nil, merr.WrapErrDataIntegrity(err, "invalid physical cluster input log key")
				}
			}
			group.Binlogs = append(group.Binlogs, &datapb.Binlog{LogID: id, EntriesNum: log.GetEntriesNum(), TimestampFrom: log.GetTimestampFrom(), TimestampTo: log.GetTimestampTo()})
		}
		logs = append(logs, group)
	}
	sort.Slice(logs, func(i, j int) bool { return logs[i].FieldID < logs[j].FieldID })
	return logs, nil
}

func clusterMaintenanceInputDigest(g *model.SegmentChangeGroup) (string, error) {
	digest := sha256.New()
	if expected := g.Cluster.ExpectedSnapshot; expected != nil {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(expected)
		if err != nil {
			return "", merr.Wrap(err, "encode expected cluster snapshot")
		}
		part := sha256.Sum256(raw)
		digest.Write(part[:])
	}
	ids := slices.Clone(g.Cluster.ConsumedDeltaIDs)
	slices.Sort(ids)
	var buf [8]byte
	for _, id := range ids {
		binary.LittleEndian.PutUint64(buf[:], uint64(id))
		digest.Write(buf[:])
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

func clusterInputRevisions(g *model.SegmentChangeGroup, visible []int64, get func(int64) *datapb.SegmentInfo, recovery bool) (string, error) {
	if !g.HasCluster() {
		return "", merr.WrapErrDataIntegrityMsg("cluster group %d lacks cluster state", g.GroupID)
	}
	kind := g.Cluster.EffectiveKind()
	if kind == model.ClusterChangeKindMaintenance {
		return clusterMaintenanceInputDigest(g)
	}

	field := g.Cluster.Scope().GetFieldId()
	selected := typeutil.NewUniqueSet(g.SupersededSegmentIDs...)
	calibrationOnly := len(selected) == 0
	isDeltaAppend := kind == model.ClusterChangeKindDeltaAppend
	selectedGroups := typeutil.NewUniqueSet()
	untouchedGroups := typeutil.NewUniqueSet()
	ordered := slices.Clone(visible)
	slices.Sort(ordered)
	digest := sha256.New()

	if isDeltaAppend {
		// Concurrent DeltaAppend binds to topology_version (not ExpectedSnapshot.Version)
		// so Maintenance advancing centroid versions never invalidates in-flight shuffles.
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], uint64(g.Cluster.TopologyVersion))
		digest.Write(buf[:])
	} else if expected := g.Cluster.ExpectedSnapshot; expected != nil {
		raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(expected)
		if err != nil {
			return "", merr.Wrap(err, "encode expected cluster snapshot")
		}
		part := sha256.Sum256(raw)
		digest.Write(part[:])
	}

	found := typeutil.NewUniqueSet()
	for _, id := range ordered {
		seg := get(id)
		if seg == nil || seg.GetPartitionID() != g.PartitionID || seg.GetInsertChannel() != g.VChannel || seg.GetCollectionID() != g.CollectionID {
			return "", merr.WrapErrDataIntegrityMsg("cluster plan %d has missing or foreign visible segment %d", g.SourceJobID, id)
		}
		isSource := selected.Contain(id)
		if !isSource && seg.GetLevel() != datapb.SegmentLevel_L2 {
			continue // A newly flushed L1 contributes no prior L2 group membership.
		}
		if (seg.GetState() != commonpb.SegmentState_Flushed && seg.GetState() != commonpb.SegmentState_Flushing) && !(recovery && isSource && seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted()) {
			return "", merr.WrapErrDataIntegrityMsg("cluster input %d has been retired", id)
		}
		hasAnyCluster := clusterutil.HasClusterOwnership(seg) || len(seg.GetClusterStatsLogs()) > 0
		belongsToField := seg.GetClusterFieldId() == field && seg.GetClusterGroupId() > 0
		if !isSource && !belongsToField {
			continue
		}
		if isSource && hasAnyCluster && !belongsToField {
			return "", merr.WrapErrDataIntegrityMsg("single-field cluster plan cannot rewrite segment %d assigned to another field", id)
		}
		if isSource && seg.GetState() != commonpb.SegmentState_Flushed && !(recovery && seg.GetState() == commonpb.SegmentState_Dropped && seg.GetCompacted()) {
			return "", merr.WrapErrDataIntegrityMsg("cluster source %d is not a finalized sealed segment", id)
		}
		if seg.GetLevel() == datapb.SegmentLevel_L2 {
			if !belongsToField {
				return "", merr.WrapErrDataIntegrityMsg("cluster L2 segment %d lacks cluster assignment for field %d", id, field)
			}
			if seg.GetManifestPath() == "" && seg.GetNumOfRows() > 0 {
				if err := clusterutil.ValidateClusterStatsLogs(field, seg.GetClusterStatsLogs(), seg.GetNumOfRows()); err != nil {
					return "", merr.WrapErrDataIntegrity(err, "invalid cluster input segment stats")
				}
			}
			if !isSource {
				untouchedGroups.Insert(seg.GetClusterGroupId())
				if !calibrationOnly {
					continue
				}
			}
		}
		revision := &datapb.SegmentInfo{
			ID:             id,
			NumOfRows:      seg.GetNumOfRows(),
			Level:          seg.GetLevel(),
			StorageVersion: seg.GetStorageVersion(),
			ManifestPath:   seg.GetManifestPath(),
		}
		if seg.GetLevel() == datapb.SegmentLevel_L2 {
			if isSource {
				selectedGroups.Insert(seg.GetClusterGroupId())
			}
			revision.ClusterGroupId = seg.GetClusterGroupId()
			revision.ClusterFieldId = field
			revision.ClusterSnapshotVersion = seg.GetClusterSnapshotVersion()
			if revision.ManifestPath == "" {
				var err error
				revision.ClusterStatsLogs, err = clusterRevisionLogs(seg.GetClusterStatsLogs())
				if err != nil {
					return "", err
				}
			}
		}
		if isSource {
			var err error
			found.Insert(id)
			if revision.ManifestPath == "" {
				revision.Binlogs, err = clusterRevisionLogs(seg.GetBinlogs())
				if err != nil {
					return "", err
				}
			}
			revision.Deltalogs, err = clusterRevisionLogs(seg.GetDeltalogs())
			if err != nil {
				return "", err
			}
		} else {
			var err error
			revision.Deltalogs, err = clusterRevisionLogs(seg.GetDeltalogs())
			if err != nil {
				return "", err
			}
		}
		data, err := proto.MarshalOptions{Deterministic: true}.Marshal(revision)
		if err != nil {
			return "", merr.Wrap(err, "encode frozen cluster input")
		}
		part := sha256.Sum256(data)
		digest.Write(part[:])
	}
	for id := range selected {
		if !found.Contain(id) {
			return "", merr.WrapErrDataIntegrityMsg("cluster plan %d source %d is no longer visible", g.SourceJobID, id)
		}
	}
	// For Clustering L2 repair (DeltaAppend from Clustering), ensure every visible L2 segment
	// of each repaired group is covered so group-level score stays coherent.
	// MixCompaction only merges a subset of L2 fragments inside one group and does not require whole-group coverage.
	if g.Source == model.SegmentChangeSourceClustering && (isDeltaAppend || g.Cluster.ExpectedSnapshot != nil) && !calibrationOnly {
		for id := range selectedGroups {
			if untouchedGroups.Contain(id) {
				return "", merr.WrapErrDataIntegrityMsg("cluster shuffle %d does not cover all visible segments of group %d", g.SourceJobID, id)
			}
		}
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}

// Bind the complete worker result before the catalog writes any private segment.
// Sorting the member IDs makes RPC list order immaterial. Each per-segment hash
// covers the full protobuf, including physical/logical stats and sorted flags.
func clusterMaterializationDigest(outputs []*datapb.SegmentInfo) (string, error) {
	ordered := slices.Clone(outputs)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].GetID() < ordered[j].GetID() })
	digest := sha256.New()
	var previous int64
	for _, output := range ordered {
		id := output.GetID()
		if id <= 0 || id == previous {
			return "", merr.WrapErrDataIntegrityMsg("invalid or repeated cluster output %d", id)
		}
		previous = id
		data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(output)
		if err != nil {
			return "", err
		}
		part := sha256.Sum256(data)
		digest.Write(part[:])
	}
	return hex.EncodeToString(digest.Sum(nil)), nil
}
