package model

import (
	"slices"

	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func (r GlobalStatsRef) IntoProto() *viewpb.GlobalStatsRef {
	return &viewpb.GlobalStatsRef{
		CollectionId: r.Key.CollectionID, Vchannel: r.Key.VChannel,
		Field: &viewpb.FieldGlobalStatsRef{FieldId: r.Key.FieldID, GlobalId: r.Key.GlobalID, Version: r.Version},
	}
}

func GlobalStatsRefFromProto(r *viewpb.GlobalStatsRef) GlobalStatsRef {
	return GlobalStatsRef{
		Key: GlobalStatsKey{
			CollectionID: r.GetCollectionId(), VChannel: r.GetVchannel(),
			FieldID: r.GetField().GetFieldId(), GlobalID: r.GetField().GetGlobalId(),
		},
		Version: r.GetField().GetVersion(),
	}
}

// IntoProto captures only loading resources; the consolidation clock remains
// metadata-local and is not part of an immutable loaded version's identity.
// The dropped partition IDs are shared. Both source and result must remain read-only.
func (v *GlobalStatsInfo) IntoProto() *viewpb.GlobalStatsInfo {
	result := &viewpb.GlobalStatsInfo{
		Ref:    (GlobalStatsRef{Key: v.Key, Version: v.Version}).IntoProto(),
		Format: v.Format, Main: v.Main, DroppedPartitions: v.DroppedPartitions, TruncateTt: v.TruncateTT, MainDmlTs: v.MainDmlTs,
	}
	for _, partition := range v.Partitions {
		p := &viewpb.GlobalStatsPartition{PartitionId: partition.PartitionID, Main: partition.Main}
		p.Diffs = partition.Diffs.IntoProto()
		result.Partitions = append(result.Partitions, p)
	}
	return result
}

// IntoProto projects owners in a stable order; workers only need the file groups.
func (d GlobalStatsDiffs) IntoProto() []*viewpb.GlobalStatsDiff {
	var result []*viewpb.GlobalStatsDiff
	for diff := range d.Resources() {
		result = append(result, &viewpb.GlobalStatsDiff{FileIds: diff.FileIDs, DmlTs: diff.DmlTs})
	}
	return result
}

// Legacy fallback is defined only for the default map.
func GlobalStatsCanServe(v *viewpb.GlobalStatsInfo) bool {
	return v.GetFormat() == GlobalStatsFormatMap && !v.GetHasUnresolvedSegments()
}

// ValidateGlobalStatsLegacy checks the membership owned by a single View.
func ValidateGlobalStatsLegacy(v *viewpb.GlobalStatsInfo) error {
	var count int
	for _, p := range v.GetLegacyPartitions() {
		if p.GetPartitionId() <= 0 || len(p.GetSegmentIds()) == 0 {
			return merr.WrapErrDataIntegrityMsg("invalid Global stats legacy partition")
		}
		count += len(p.SegmentIds)
	}
	seen := make(map[int64]bool, count)
	for _, p := range v.GetLegacyPartitions() {
		for _, id := range p.SegmentIds {
			if id <= 0 || seen[id] {
				return merr.WrapErrDataIntegrityMsg("invalid or repeated Global stats legacy segment")
			}
			seen[id] = true
		}
	}
	return nil
}

// ValidateGlobalStatsVersion checks the shared resources before their first load.
func ValidateGlobalStatsVersion(v *viewpb.GlobalStatsInfo) error {
	ref := GlobalStatsRefFromProto(v.GetRef())
	// V0 has no Global files. Its DataView can still reference uncovered segments.
	if ref.Version == 0 && GlobalStatsCanServe(v) && v.GetMain() == 0 && v.GetTruncateTt() == 0 &&
		v.GetMainDmlTs() == 0 && len(v.GetPartitions()) == 0 && len(v.GetDroppedPartitions()) == 0 {
		return ref.Key.Validate()
	}
	return validateGlobalStatsInfo(ref, v.GetFormat(), v.GetMain(), v.GetDroppedPartitions(), v.GetPartitions(),
		func(p *viewpb.GlobalStatsPartition) (int64, error) {
			id, main := p.GetPartitionId(), p.GetMain()
			if err := validateStatsPartition(id, main, len(p.GetDiffs())); err != nil {
				return id, err
			}
			files := map[int64]bool{main: true}
			for _, diff := range p.GetDiffs() {
				if err := validateStatsFiles(diff.GetFileIds(), files); err != nil {
					return id, err
				}
			}
			return id, nil
		})
}

// GlobalStatsCompactionFromProto reads the fixed task inputs without predicting outputs.
func GlobalStatsCompactionFromProto(operationID int64, channel string, plan *datapb.GlobalStatsCompactionPlan) (*GlobalStatsCompactionUpdate, error) {
	u := &GlobalStatsCompactionUpdate{
		OperationID: operationID, TruncateTT: plan.GetTruncateTt(), MainDmlTs: plan.GetMainDmlTs(),
		Key:       GlobalStatsKey{CollectionID: plan.GetCollectionId(), VChannel: channel, FieldID: plan.GetFieldId(), GlobalID: plan.GetGlobalId()},
		InputMain: plan.GetInputMain(), InputDroppedPartitions: plan.GetInputDroppedPartitions(),
	}
	for _, p := range plan.GetPartitions() {
		partition := GlobalStatsCompactionPartition{PartitionID: p.GetPartitionId(), InputMain: p.GetInputMain()}
		for _, diff := range p.GetInputDiffs() {
			partition.InputDiffs = append(partition.InputDiffs, GlobalStatsDiff{FileIDs: diff.GetFileIds(), DmlTs: diff.GetDmlTs()})
		}
		u.Partitions = append(u.Partitions, partition)
	}
	input, err := u.canonicalInput()
	if err != nil {
		return nil, err
	}
	ids := plan.GetPreAllocatedFileIds()
	if ids.GetBegin() <= 0 || ids.GetEnd() <= ids.GetBegin() {
		return nil, merr.WrapErrServiceInternalMsg("global stats compaction requires allocated file IDs")
	}
	inRange := func(id int64) bool { return id >= ids.GetBegin() && id < ids.GetEnd() }
	if inRange(input.InputMain) {
		return nil, merr.WrapErrDataIntegrityMsg("compaction file IDs overlap its inputs")
	}
	for _, p := range input.Partitions {
		if inRange(p.InputMain) {
			return nil, merr.WrapErrDataIntegrityMsg("compaction file IDs overlap its inputs")
		}
		for _, diff := range p.InputDiffs {
			for _, id := range diff.FileIDs {
				if inRange(id) {
					return nil, merr.WrapErrDataIntegrityMsg("compaction file IDs overlap its inputs")
				}
			}
		}
	}
	return input, nil
}

// GlobalStatsCompactionResultFromProto combines the frozen cleanup set with actual worker outputs.
func GlobalStatsCompactionResultFromProto(operationID int64, channel string, plan *datapb.GlobalStatsCompactionPlan, result *datapb.CompactionPlanResult) (*GlobalStatsCompactionUpdate, error) {
	update, err := GlobalStatsCompactionFromProto(operationID, channel, plan)
	if err != nil {
		return nil, err
	}
	output := result.GetGlobalStatsCompaction()
	if result.GetPlanID() != operationID || output == nil || output.GetTruncateTt() != update.TruncateTT {
		return nil, merr.WrapErrDataIntegrityMsg("global stats compaction result differs from its task")
	}
	ids := plan.GetPreAllocatedFileIds()
	inRange := func(id int64) bool { return id >= ids.GetBegin() && id < ids.GetEnd() }
	if !inRange(output.GetMain()) {
		return nil, merr.WrapErrDataIntegrityMsg("global stats main outside allocated file IDs")
	}
	update.OutputMain = output.GetMain()
	used := map[int64]bool{update.OutputMain: true}
	remaining := len(output.GetPartitionMains())
	for i := range update.Partitions {
		p := &update.Partitions[i]
		main, ok := output.GetPartitionMains()[p.PartitionID]
		if !ok {
			continue
		}
		if _, dropped := slices.BinarySearch(update.InputDroppedPartitions, p.PartitionID); dropped || main <= 0 {
			return nil, merr.WrapErrDataIntegrityMsg("invalid global stats partition output")
		}
		// The validated plan reserves a file range disjoint from every input.
		if main != p.InputMain || !GlobalStatsAfterTruncate(update.MainDmlTs, update.TruncateTT) {
			if !inRange(main) || used[main] {
				return nil, merr.WrapErrDataIntegrityMsg("global stats partition output is unallocated or repeated")
			}
			used[main] = true
		}
		p.OutputMain = main
		remaining--
	}
	if remaining != 0 {
		return nil, merr.WrapErrDataIntegrityMsg("global stats result contains an unknown partition")
	}
	return update, nil
}
