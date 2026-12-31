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

package metastore

import (
	"cmp"
	"context"
	"encoding/base64"
	"reflect"
	"slices"
	"strings"

	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ImportGlobalStatsEntry holds a worker receipt until its output is committed or discarded.
type ImportGlobalStatsEntry struct {
	SegmentID int64
	Deltas    model.ImportGlobalStats
}

func UpdateImportGlobalStats(segmentID int64, deltas model.ImportGlobalStats) UpdateAction {
	action := ActionUpdate
	if len(deltas) == 0 {
		action = ActionDelete
	}
	return UpdateAction{Type: action, Entry: &ImportGlobalStatsEntry{SegmentID: segmentID, Deltas: deltas}}
}

// Partition retirement shares the RootCoord partition key and wire format.
var PartitionDropType = registerProtoType("root-coord/partitions/{}/{}", func(p *etcdpb.PartitionInfo) []string {
	return []string{id(p.GetCollectionId()), id(p.GetPartitionID())}
})

func SavePartition(p *model.Partition) UpdateAction { return save(model.MarshalPartitionModel(p)) }

var ImportGlobalStatsType = RegisterModelType(ModelType{
	Layout:     "datacoord-meta/import-task-global-stats/{}",
	GoType:     reflect.TypeOf((*ImportGlobalStatsEntry)(nil)),
	Coordinate: func(v any) []string { return []string{id(v.(*ImportGlobalStatsEntry).SegmentID)} },
	Marshal:    func(v any) ([]byte, error) { return json.Marshal(v.(*ImportGlobalStatsEntry).Deltas) },
	Unmarshal: func(parts []string, data []byte) (any, error) {
		ids, err := parseIDs(parts, 1)
		if err != nil || ids[0] <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid import stats coordinate %q", parts)
		}
		e := &ImportGlobalStatsEntry{SegmentID: ids[0]}
		return e, json.Unmarshal(data, &e.Deltas)
	},
})

// GlobalStatsOwner identifies an independent diff KV within a Global instance.
type GlobalStatsOwner struct {
	Key     model.GlobalStatsKey
	Type    model.GlobalStatsUpdateKind
	OwnerID int64
}

// globalStatsInfo replaces the stable channel and partition baselines.
type globalStatsInfo struct {
	MainDmlTs          uint64          `json:"mainDmlTs"`
	Format             string          `json:"format"`
	Main               int64           `json:"main,omitempty"`
	PartitionMains     map[int64]int64 `json:"partitionMains,omitempty"`
	LastCompactionTime int64           `json:"lastCompactionTime,omitempty"`
}

// globalStatsDiff is the payload shared by the partitions of a single owner.
type globalStatsDiff struct {
	DmlTs      uint64            `json:"dmlTs"`
	Partitions map[int64][]int64 `json:"partitions"`
}

const droppedPartitionsColumn = "dropped_partitions"

// GlobalStatsColumn addresses one independently updated value under an instance.
// The final coordinate is a column name, optionally qualified by an owner ID.
type GlobalStatsColumn struct {
	Key               model.GlobalStatsKey
	name              string
	OwnerID           int64
	Version           int64
	merged            bool
	truncateTT        uint64
	droppedPartitions []int64
	info              *globalStatsInfo
	diff              *globalStatsDiff
}

func (e *GlobalStatsColumn) IsMerged() bool { return e.name == "merged" }

func (e *GlobalStatsColumn) ownerKind() model.GlobalStatsUpdateKind {
	switch e.name {
	case "segment":
		return model.GlobalStatsSegment
	case "compaction":
		return model.GlobalStatsCompaction
	}
	return 0
}

func (e *GlobalStatsColumn) payload() any {
	switch e.name {
	case "info":
		return &e.info
	case "version", "complete":
		return &e.Version
	case "merged":
		return &e.merged
	case "truncateTT":
		return &e.truncateTT
	case droppedPartitionsColumn:
		return &e.droppedPartitions
	default:
		return &e.diff
	}
}

func (e *GlobalStatsColumn) validate() error {
	if err := e.Key.Validate(); err != nil {
		return err
	}
	switch e.name {
	case "info":
		if e.info == nil || e.info.Format == "" || e.info.Main < 0 {
			return merr.WrapErrDataIntegrityMsg("invalid Global baseline")
		}
		for pid, main := range e.info.PartitionMains {
			if pid <= 0 || main <= 0 {
				return merr.WrapErrDataIntegrityMsg("invalid Global partition main")
			}
		}
	case "version", "complete":
		if e.Version <= 0 {
			return merr.WrapErrDataIntegrityMsg("invalid Global version")
		}
	case "merged":
		if e.OwnerID <= 0 || !e.merged {
			return merr.WrapErrDataIntegrityMsg("invalid Global segment coverage marker")
		}
	case droppedPartitionsColumn:
		seen := make(map[int64]bool, len(e.droppedPartitions))
		for _, pid := range e.droppedPartitions {
			if pid <= 0 || seen[pid] {
				return merr.WrapErrDataIntegrityMsg("invalid or duplicate Global drop")
			}
			seen[pid] = true
		}
	case "truncateTT":
		if e.truncateTT == 0 {
			return merr.WrapErrDataIntegrityMsg("empty Global truncate timestamp")
		}
	default:
		kind := e.ownerKind()
		if kind == 0 || e.OwnerID <= 0 || e.diff == nil || len(e.diff.Partitions) == 0 {
			return merr.WrapErrDataIntegrityMsg("invalid Global diff owner")
		}
		for pid, files := range e.diff.Partitions {
			p := model.GlobalStatsPartition{PartitionID: pid, Diffs: model.GlobalStatsDiffs{kind: {e.OwnerID: {FileIDs: files}}}}
			if err := p.Validate(); err != nil {
				return err
			}
		}
	}
	return nil
}

var GlobalStatsType = RegisterModelType(ModelType{
	Layout:          "datacoord-meta/global-stats/instances/{}/{}/{}/{}/{}",
	GoType:          reflect.TypeOf((*GlobalStatsColumn)(nil)),
	CheckCoordinate: true,
	Coordinate: func(v any) []string {
		e := v.(*GlobalStatsColumn)
		name := e.name
		if e.IsMerged() || e.ownerKind() != 0 {
			name += ":" + id(e.OwnerID)
		}
		return []string{id(e.Key.CollectionID), base64.RawURLEncoding.EncodeToString([]byte(e.Key.VChannel)), id(e.Key.FieldID), id(e.Key.GlobalID), name}
	},
	Marshal: func(v any) ([]byte, error) {
		e := v.(*GlobalStatsColumn)
		if err := e.validate(); err != nil {
			return nil, err
		}
		return json.Marshal(e.payload())
	},
	Unmarshal: func(parts []string, data []byte) (any, error) {
		ids, err := parseIDs([]string{parts[0], parts[2], parts[3]}, 3)
		if err != nil {
			return nil, err
		}
		channel, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid Global channel")
		}
		name, owner, qualified := strings.Cut(parts[4], ":")
		e := &GlobalStatsColumn{Key: model.GlobalStatsKey{CollectionID: ids[0], VChannel: string(channel), FieldID: ids[1], GlobalID: ids[2]}, name: name}
		if qualified {
			ownerIDs, err := parseIDs([]string{owner}, 1)
			if err != nil {
				return nil, err
			}
			e.OwnerID = ownerIDs[0]
		}
		if err := json.Unmarshal(data, e.payload()); err != nil {
			return nil, err
		}
		return e, e.validate()
	},
})

func SaveGlobalStatsInfo(info *model.GlobalStatsInfo) UpdateAction {
	base := &globalStatsInfo{Format: info.Format, Main: info.Main, MainDmlTs: info.MainDmlTs, LastCompactionTime: info.LastCompactionTime, PartitionMains: make(map[int64]int64)}
	for _, p := range info.Partitions {
		if p.Main != 0 {
			base.PartitionMains[p.PartitionID] = p.Main
		}
	}
	return save(&GlobalStatsColumn{Key: info.Key, name: "info", info: base})
}

func SaveGlobalStatsComplete(key model.GlobalStatsKey, version int64) UpdateAction {
	return save(&GlobalStatsColumn{Key: key, name: "complete", Version: version})
}

func DropGlobalStatsInstance(key model.GlobalStatsKey) UpdateAction {
	return dropSubtree(GlobalStatsType, id(key.CollectionID), base64.RawURLEncoding.EncodeToString([]byte(key.VChannel)), id(key.FieldID), id(key.GlobalID))
}

func SaveGlobalStatsMerged(key model.GlobalStatsKey, segmentID int64) UpdateAction {
	return save(&GlobalStatsColumn{Key: key, name: "merged", OwnerID: segmentID, merged: true})
}

func DropGlobalStatsMerged(key model.GlobalStatsKey, segmentID int64) UpdateAction {
	return drop(&GlobalStatsColumn{Key: key, name: "merged", OwnerID: segmentID})
}

func SaveGlobalStatsVersion(ref model.GlobalStatsRef) UpdateAction {
	return save(&GlobalStatsColumn{Key: ref.Key, name: "version", Version: ref.Version})
}

func SaveGlobalStatsDroppedPartitions(key model.GlobalStatsKey, droppedPartitions []int64) UpdateAction {
	return save(&GlobalStatsColumn{Key: key, name: droppedPartitionsColumn, droppedPartitions: droppedPartitions})
}

func SaveGlobalStatsTruncate(key model.GlobalStatsKey, tt uint64) UpdateAction {
	return save(&GlobalStatsColumn{Key: key, name: "truncateTT", truncateTT: tt})
}

func (o GlobalStatsOwner) column() *GlobalStatsColumn {
	e := &GlobalStatsColumn{Key: o.Key, OwnerID: o.OwnerID}
	switch o.Type {
	case model.GlobalStatsSegment:
		e.name = "segment"
	case model.GlobalStatsCompaction:
		e.name = "compaction"
	}
	return e
}

func SaveGlobalStatsDiff(owner GlobalStatsOwner, partitions map[int64][]int64, dmlTs uint64) UpdateAction {
	e := owner.column()
	e.diff = &globalStatsDiff{DmlTs: dmlTs, Partitions: partitions}
	return save(e)
}
func DropGlobalStatsDiff(owner GlobalStatsOwner) UpdateAction { return drop(owner.column()) }

// ListGlobalStats rebuilds the per-partition index once, before writers start.
func ListGlobalStats(ctx context.Context, c GenericCatalog) ([]*model.GlobalStatsInfo, error) {
	columns, err := ListValues[*GlobalStatsColumn](ctx, c, GlobalStatsType, nil)
	if err != nil {
		return nil, err
	}
	type instance struct {
		model.GlobalStatsInfo
		parts map[int64]*model.GlobalStatsPartition
	}
	instances := make(map[model.GlobalStatsKey]*instance)
	for _, e := range columns {
		g := instances[e.Key]
		if g == nil {
			g = &instance{parts: make(map[int64]*model.GlobalStatsPartition)}
			g.Key = e.Key
			instances[e.Key] = g
		}
		partition := func(pid int64) *model.GlobalStatsPartition {
			if g.parts[pid] == nil {
				g.parts[pid] = &model.GlobalStatsPartition{PartitionID: pid}
			}
			return g.parts[pid]
		}
		switch e.name {
		case "info":
			g.Format, g.Main, g.MainDmlTs, g.LastCompactionTime = e.info.Format, e.info.Main, e.info.MainDmlTs, e.info.LastCompactionTime
			for pid, main := range e.info.PartitionMains {
				partition(pid).Main = main
			}
		case "version":
			g.Version = e.Version
		case "complete":
			g.CompleteVersion = e.Version
		case "truncateTT":
			g.TruncateTT = e.truncateTT
		case droppedPartitionsColumn:
			g.DroppedPartitions = e.droppedPartitions
		case "merged":
			if g.MergedSegments == nil {
				g.MergedSegments = typeutil.NewUniqueSet()
			}
			g.MergedSegments.Insert(e.OwnerID)
		default:
			for pid, files := range e.diff.Partitions {
				partition(pid).Diffs.Add(e.ownerKind(), e.OwnerID, model.GlobalStatsDiff{DmlTs: e.diff.DmlTs, FileIDs: files})
			}
		}
	}
	infos := make([]*model.GlobalStatsInfo, 0, len(instances))
	for _, g := range instances {
		for _, p := range g.parts {
			g.Partitions = append(g.Partitions, *p)
		}
		slices.SortFunc(g.Partitions, func(a, b model.GlobalStatsPartition) int { return cmp.Compare(a.PartitionID, b.PartitionID) })
		// Recovery reconciles stale dropped partition IDs before publishing any view.
		check := g.GlobalStatsInfo
		check.DroppedPartitions = nil
		if err := check.Validate(); err != nil {
			return nil, err
		}
		infos = append(infos, &g.GlobalStatsInfo)
	}
	return infos, nil
}
