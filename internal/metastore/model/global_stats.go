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

package model

import (
	"cmp"
	"iter"
	"maps"
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// GlobalID is local to a collection's vchannel and field. Each instance has its own Version.
type GlobalStatsKey struct {
	CollectionID int64  `json:"collectionID"`
	VChannel     string `json:"vchannel"`
	FieldID      int64  `json:"fieldID"`
	GlobalID     int64  `json:"globalID"`
}

func (k GlobalStatsKey) Validate() error {
	if k.CollectionID <= 0 || k.VChannel == "" || k.FieldID <= 0 || k.GlobalID <= 0 {
		return merr.WrapErrServiceInternalMsg("global stats require collection, vchannel, field and Global ID")
	}
	return nil
}

// GlobalStatsDiff groups one owner’s files for a partition.
type GlobalStatsDiff struct {
	DmlTs   uint64  `json:"dmlTs"`
	FileIDs []int64 `json:"fileIDs"`
}

// GlobalStatsAfterTruncate uses the same inclusive cut as segment retirement.
// With no truncate, even legacy segments without a DML position are live.
func GlobalStatsAfterTruncate(dmlTs, cutoff uint64) bool {
	return cutoff == 0 || dmlTs > cutoff
}

func (d GlobalStatsDiff) Clone() GlobalStatsDiff {
	d.FileIDs = slices.Clone(d.FileIDs)
	return d
}

// Flush and import own their segment IDs. Compactions own their plan IDs.
type GlobalStatsDiffs map[GlobalStatsUpdateKind]map[int64]GlobalStatsDiff

func (d *GlobalStatsDiffs) Add(kind GlobalStatsUpdateKind, ownerID int64, diff GlobalStatsDiff) {
	if *d == nil {
		*d = make(GlobalStatsDiffs)
	}
	if (*d)[kind] == nil {
		(*d)[kind] = make(map[int64]GlobalStatsDiff)
	}
	(*d)[kind][ownerID] = diff
}

type GlobalStatsPartition struct {
	PartitionID int64            `json:"partitionID"`
	Main        int64            `json:"main,omitempty"`
	Diffs       GlobalStatsDiffs `json:"diffs"`
}

func (p GlobalStatsPartition) Clone() GlobalStatsPartition {
	if p.Diffs == nil {
		return p
	}
	diffs := make(GlobalStatsDiffs, len(p.Diffs))
	for kind, owners := range p.Diffs {
		copied := make(map[int64]GlobalStatsDiff, len(owners))
		for id, diff := range owners {
			copied[id] = diff.Clone()
		}
		diffs[kind] = copied
	}
	p.Diffs = diffs
	return p
}

// WithDiff copies only the bucket being changed. Published file lists are immutable.
func (p GlobalStatsPartition) WithDiff(kind GlobalStatsUpdateKind, id int64, diff GlobalStatsDiff) GlobalStatsPartition {
	p.Diffs = maps.Clone(p.Diffs)
	if p.Diffs[kind] != nil {
		p.Diffs[kind] = maps.Clone(p.Diffs[kind])
	}
	p.Diffs.Add(kind, id, diff)
	return p
}

// Resources projects file groups for workers in the same order before and after recovery.
func (d GlobalStatsDiffs) Resources() iter.Seq[GlobalStatsDiff] {
	return func(yield func(GlobalStatsDiff) bool) {
		for _, kind := range slices.Sorted(maps.Keys(d)) {
			for _, id := range slices.Sorted(maps.Keys(d[kind])) {
				if !yield(d[kind][id]) {
					return
				}
			}
		}
	}
}

func (p GlobalStatsPartition) Validate() error {
	if err := validateStatsPartition(p.PartitionID, p.Main, len(p.Diffs)); err != nil {
		return err
	}
	files := map[int64]bool{p.Main: true}
	for kind, owners := range p.Diffs {
		if (kind != GlobalStatsSegment && kind != GlobalStatsCompaction) || len(owners) == 0 {
			return merr.WrapErrDataIntegrityMsg("invalid global stats owner type or empty owner bucket")
		}
		for id, diff := range owners {
			if id <= 0 {
				return merr.WrapErrDataIntegrityMsg("invalid global stats diff owner")
			}
			if err := validateStatsFiles(diff.FileIDs, files); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateStatsPartition(id, main int64, diffCount int) error {
	if id <= 0 || main < 0 || (main == 0 && diffCount == 0) {
		return merr.WrapErrDataIntegrityMsg("invalid or empty global stats partition")
	}
	return nil
}

func validateStatsFiles(ids []int64, seen map[int64]bool) error {
	if len(ids) == 0 {
		return merr.WrapErrDataIntegrityMsg("empty global stats diff")
	}
	for _, id := range ids {
		if id <= 0 || seen[id] {
			return merr.WrapErrDataIntegrityMsg("invalid or duplicate global stats file")
		}
		seen[id] = true
	}
	return nil
}

// GlobalStatsFormatMap is the default BM25 format for unsuffixed segment and Global files.
const GlobalStatsFormatMap = "map"

// GlobalStatsInfo holds an instance's current resources in its immutable format.
// Published instances are read-only; call Clone before modifying their fields or slices.
type GlobalStatsInfo struct {
	// Captured in its own column. Once complete, all subsequent writes must provide typed deltas.
	CompleteVersion    int64                  `json:"-"`
	TruncateTT         uint64                 `json:"truncateTT"` // Current cutoff, persisted independently.
	MainDmlTs          uint64                 `json:"mainDmlTs"`  // Maximum DML timestamp covered by the mains.
	Key                GlobalStatsKey         `json:"key"`
	Format             string                 `json:"format"`
	Version            int64                  `json:"version"`
	Main               int64                  `json:"main,omitempty"` // File ID of the channel baseline.
	DroppedPartitions  []int64                `json:"droppedPartitions,omitempty"`
	LastCompactionTime int64                  `json:"lastCompactionTime,omitempty"`
	Partitions         []GlobalStatsPartition `json:"partitions"`
	// Restored from per-segment keys. Each DataView keeps its own fallback set.
	MergedSegments typeutil.UniqueSet `json:"-"`
}

// GlobalStatsRef identifies an Info without copying its resource list.
type GlobalStatsRef struct {
	Key     GlobalStatsKey `json:"key"`
	Version int64          `json:"version"`
}

func (v *GlobalStatsInfo) Clone() *GlobalStatsInfo {
	if v == nil {
		return nil
	}
	cloned := *v
	cloned.DroppedPartitions = slices.Clone(v.DroppedPartitions)
	cloned.MergedSegments = maps.Clone(v.MergedSegments)
	if v.Partitions != nil {
		cloned.Partitions = make([]GlobalStatsPartition, len(v.Partitions))
		for i := range v.Partitions {
			cloned.Partitions[i] = v.Partitions[i].Clone()
		}
	}
	return &cloned
}

// CloneForAppend shares immutable partitions until WithDiff replaces a changed one.
func (v *GlobalStatsInfo) CloneForAppend() *GlobalStatsInfo {
	cloned := *v
	cloned.Partitions = slices.Clone(v.Partitions)
	return &cloned
}

func (v *GlobalStatsInfo) Validate() error {
	if v == nil {
		return merr.WrapErrDataIntegrityMsg("invalid global stats info")
	}
	if v.CompleteVersion < 0 || v.CompleteVersion > v.Version {
		return merr.WrapErrDataIntegrityMsg("invalid Global completion version")
	}
	if v.Version == 0 && v.Format == GlobalStatsFormatMap && v.Main == 0 && v.MainDmlTs == 0 &&
		len(v.Partitions) == 0 && len(v.DroppedPartitions) == 0 && len(v.MergedSegments) == 0 {
		return v.Key.Validate()
	}
	return validateGlobalStatsInfo(GlobalStatsRef{Key: v.Key, Version: v.Version}, v.Format, v.Main, v.DroppedPartitions, v.Partitions,
		func(p GlobalStatsPartition) (int64, error) { return p.PartitionID, p.Validate() })
}

// Catalog and load descriptors share partition, drop and file validation.
func validateGlobalStatsInfo[P any](ref GlobalStatsRef, format string, main int64, droppedPartitions []int64, partitions []P, validate func(P) (int64, error)) error {
	if ref.Version <= 0 || format == "" {
		return merr.WrapErrDataIntegrityMsg("invalid global stats info")
	}
	if err := ref.Key.Validate(); err != nil {
		return err
	}
	if main < 0 {
		return merr.WrapErrDataIntegrityMsg("invalid global stats main file ID")
	}
	seen := make(map[int64]bool, len(partitions))
	for _, p := range partitions {
		id, err := validate(p)
		if err != nil {
			return err
		}
		if seen[id] {
			return merr.WrapErrDataIntegrityMsg("invalid or duplicate partition in global stats info")
		}
		seen[id] = true
	}
	for _, id := range droppedPartitions {
		if !seen[id] {
			return merr.WrapErrDataIntegrityMsg("invalid or duplicate global stats drop")
		}
		delete(seen, id)
	}
	return nil
}

type GlobalStatsUpdateKind int32

const (
	GlobalStatsSegment GlobalStatsUpdateKind = iota + 1
	GlobalStatsCompaction
)

// ImportGlobalStats is one output's receipt, keyed by field and format.
// A present format with no files is a computed zero contribution.
type ImportGlobalStats map[int64]map[string][]int64

// GlobalStatsDelta reports one partition's contribution for an output field and stats format.
type GlobalStatsDelta struct {
	PartitionID     int64   `json:"partitionID"`
	FieldID         int64   `json:"fieldID"`
	Format          string  `json:"format"`
	FileIDs         []int64 `json:"fileIDs"`
	TargetGlobalIDs []int64 `json:"targetGlobalIDs,omitempty"`
	MergedSegments  []int64 `json:"-"`
	RetiredSegments []int64 `json:"-"`
}

// GlobalStatsUpdate is a frozen producer result. New segments use their segment
// IDs and compactions use plan IDs. Retries retain both identity and payload.
// InputSegmentIDs includes every compaction input for retirement validation;
// Deltas subtract only inputs already covered by Global.
type GlobalStatsUpdate struct {
	DmlTs            uint64                `json:"-"` // Effective DML timestamp of the source segments.
	CollectionID     int64                 `json:"collectionID"`
	VChannel         string                `json:"vchannel"`
	Kind             GlobalStatsUpdateKind `json:"kind"`
	OperationID      int64                 `json:"operationID"`
	InputSegmentIDs  []int64               `json:"inputSegmentIDs"`
	OutputSegmentIDs []int64               `json:"outputSegmentIDs"`
	Deltas           []GlobalStatsDelta    `json:"deltas"`
}

// CompareType groups contributions that can be adopted by the same field instances.
func (d GlobalStatsDelta) CompareType(other GlobalStatsDelta) int {
	return cmp.Or(cmp.Compare(d.FieldID, other.FieldID), cmp.Compare(d.Format, other.Format), slices.Compare(d.TargetGlobalIDs, other.TargetGlobalIDs))
}

// Canonical returns an owned producer result ordered by field, format and partition.
func (u *GlobalStatsUpdate) Canonical() (*GlobalStatsUpdate, error) {
	if u == nil || u.OperationID <= 0 || len(u.Deltas) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("global stats update requires an operation and deltas")
	}
	if u.CollectionID <= 0 || u.VChannel == "" {
		return nil, merr.WrapErrServiceInternalMsg("global stats require a collection and vchannel")
	}
	switch u.Kind {
	case GlobalStatsSegment:
		if len(u.InputSegmentIDs) != 0 || len(u.OutputSegmentIDs) != 1 || u.OutputSegmentIDs[0] != u.OperationID {
			return nil, merr.WrapErrServiceInternalMsg("global stats contribution must identify its output segment")
		}
	case GlobalStatsCompaction:
		if len(u.InputSegmentIDs) == 0 {
			return nil, merr.WrapErrServiceInternalMsg("global stats compaction has no inputs")
		}
	default:
		return nil, merr.WrapErrServiceInternalMsg("unknown global stats update kind %d", u.Kind)
	}
	cloned := *u
	cloned.InputSegmentIDs = slices.Clone(u.InputSegmentIDs)
	cloned.OutputSegmentIDs = slices.Clone(u.OutputSegmentIDs)
	cloned.Deltas = slices.Clone(u.Deltas)
	for i := range cloned.Deltas {
		delta := &cloned.Deltas[i]
		if u.Kind == GlobalStatsSegment {
			if len(delta.TargetGlobalIDs) != 0 || len(delta.RetiredSegments) != 0 || len(delta.MergedSegments) != 0 {
				return nil, merr.WrapErrServiceInternalMsg("full-segment stats cannot specify compaction targets or coverage")
			}
			continue
		}
		delta.MergedSegments = slices.Clone(delta.MergedSegments)
		delta.RetiredSegments = slices.Clone(delta.RetiredSegments)
		delta.TargetGlobalIDs = slices.Clone(delta.TargetGlobalIDs)
		slices.Sort(delta.TargetGlobalIDs)
	}
	slices.Sort(cloned.InputSegmentIDs)
	slices.Sort(cloned.OutputSegmentIDs)
	seen := make(map[int64]struct{}, len(u.InputSegmentIDs)+len(u.OutputSegmentIDs))
	for _, ids := range [][]int64{cloned.InputSegmentIDs, cloned.OutputSegmentIDs} {
		for _, id := range ids {
			if _, exists := seen[id]; id <= 0 || exists {
				return nil, merr.WrapErrServiceInternalMsg("invalid or repeated global stats segment %d", id)
			}
			seen[id] = struct{}{}
		}
	}
	slices.SortFunc(cloned.Deltas, func(a, b GlobalStatsDelta) int {
		return cmp.Or(a.CompareType(b), cmp.Compare(a.PartitionID, b.PartitionID))
	})
	for i := range cloned.Deltas {
		delta := &cloned.Deltas[i]
		if delta.FieldID <= 0 || delta.PartitionID <= 0 || delta.Format == "" {
			return nil, merr.WrapErrServiceInternalMsg("global stats delta requires a field, partition and format")
		}
		if i > 0 && delta.CompareType(cloned.Deltas[i-1]) == 0 {
			previous := cloned.Deltas[i-1]
			if previous.PartitionID == delta.PartitionID {
				return nil, merr.WrapErrServiceInternalMsg("duplicate global stats delta for field %d partition %d", delta.FieldID, delta.PartitionID)
			}
		}
		delta.FileIDs = slices.Clone(delta.FileIDs)
		slices.Sort(delta.FileIDs)
		for j, id := range delta.FileIDs {
			if id <= 0 || j > 0 && id == delta.FileIDs[j-1] {
				return nil, merr.WrapErrServiceInternalMsg("global stats delta has an invalid or duplicate file ID")
			}
		}
	}
	return &cloned, nil
}

// GlobalStatsCompactionPartition freezes a baseline and candidate diff metadata.
// Dropped inputs have no output; unchanged live inputs reuse their main.
type GlobalStatsCompactionPartition struct {
	PartitionID int64             `json:"partitionID"`
	InputMain   int64             `json:"inputMain,omitempty"`
	InputDiffs  []GlobalStatsDiff `json:"inputDiffs"`
	OutputMain  int64             `json:"outputMain,omitempty"`
}

// GlobalStatsCompactionUpdate replaces both baselines and consumes only the
// dropped partitions and owner groups in the plan. Later drops and appends survive.
type GlobalStatsCompactionUpdate struct {
	TruncateTT             uint64                           `json:"truncateTT"`
	MainDmlTs              uint64                           `json:"mainDmlTs"`
	OperationID            int64                            `json:"operationID"`
	Key                    GlobalStatsKey                   `json:"key"`
	InputMain              int64                            `json:"inputMain,omitempty"`
	InputDroppedPartitions []int64                          `json:"inputDroppedPartitions,omitempty"`
	Partitions             []GlobalStatsCompactionPartition `json:"partitions"`
	OutputMain             int64                            `json:"outputMain"`
}

// canonicalInput freezes and validates the task inputs independently of its output.
func (u *GlobalStatsCompactionUpdate) canonicalInput() (*GlobalStatsCompactionUpdate, error) {
	if u == nil || u.OperationID <= 0 || len(u.Partitions) == 0 {
		return nil, merr.WrapErrServiceInternalMsg("global stats compaction requires an operation and partitions")
	}
	if err := u.Key.Validate(); err != nil {
		return nil, err
	}
	cloned := *u
	cloned.InputDroppedPartitions = slices.Clone(u.InputDroppedPartitions)
	slices.Sort(cloned.InputDroppedPartitions)
	droppedPartitions := make(map[int64]bool, len(u.InputDroppedPartitions))
	for _, id := range cloned.InputDroppedPartitions {
		if id <= 0 || droppedPartitions[id] {
			return nil, merr.WrapErrDataIntegrityMsg("invalid dropped partitions in global stats compaction")
		}
		droppedPartitions[id] = true
	}
	if u.InputMain < 0 {
		return nil, merr.WrapErrDataIntegrityMsg("invalid global stats compaction main file ID")
	}
	cloned.Partitions = slices.Clone(u.Partitions)
	slices.SortFunc(cloned.Partitions, func(a, b GlobalStatsCompactionPartition) int { return cmp.Compare(a.PartitionID, b.PartitionID) })
	last := int64(0)
	work := len(droppedPartitions) > 0
	for i := range cloned.Partitions {
		p := &cloned.Partitions[i]
		if p.PartitionID <= last || p.InputMain < 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid compaction partition or main")
		}
		last = p.PartitionID
		delete(droppedPartitions, p.PartitionID)
		p.InputDiffs = slices.Clone(p.InputDiffs)
		seen := map[int64]bool{p.InputMain: true}
		for j := range p.InputDiffs {
			diff := &p.InputDiffs[j]
			*diff = diff.Clone()
			if len(diff.FileIDs) == 0 {
				return nil, merr.WrapErrDataIntegrityMsg("empty compaction diff")
			}
			for _, id := range diff.FileIDs {
				if id <= 0 || seen[id] {
					return nil, merr.WrapErrDataIntegrityMsg("empty or repeated compaction input")
				}
				seen[id] = true
			}
		}
		work = work || len(p.InputDiffs) > 0
	}
	if len(droppedPartitions) != 0 || !work {
		return nil, merr.WrapErrDataIntegrityMsg("compaction has missing dropped partitions or no work")
	}
	return &cloned, nil
}
