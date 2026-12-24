package dml

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (it *InsertTask) reassignAutoIDForStableIdempotency(primaryFieldSchema *schemapb.FieldSchema, channelNames []vChan) error {
	it.vChannels = channelNames
	return it.stabilizeAutoIDOffsets(primaryFieldSchema, channelNames, nil)
}

func (it *InsertTask) restabilizePendingAutoIDForSplitRetry(channelNames []vChan, pendingOffsets []int) error {
	if !it.idempotencyEnabled || !it.excludeAutoIDPrimary || len(pendingOffsets) == 0 {
		return nil
	}
	return it.stabilizeAutoIDOffsets(it.primaryFieldSchema, channelNames, pendingOffsets)
}

func (it *InsertTask) stabilizeAutoIDOffsets(primaryFieldSchema *schemapb.FieldSchema, channelNames []vChan, selectedOffsets []int) error {
	if it.writeRoute.TargetCount(channelNames) <= 1 || len(it.insertMsg.GetRowIDs()) == 0 {
		return nil
	}
	if it.idempotencyKey == "" {
		return merr.WrapErrServiceInternalMsg("idempotency key is required to stabilize auto id shard assignment")
	}
	if it.idAllocator == nil {
		return merr.WrapErrServiceInternalMsg("id allocator is required to stabilize auto id shard assignment")
	}

	clusterID := paramtable.Get().CommonCfg.ClusterID.GetAsUint64()
	changed, err := reassignAutoIDOffsetsByRoute(
		it.insertMsg.RowIDs,
		selectedOffsets,
		primaryFieldSchema.GetDataType(),
		it.writeRoute,
		channelNames,
		clusterID,
		it.idAllocator.Alloc,
	)
	if err != nil {
		return err
	}
	if !changed && selectedOffsets != nil {
		return nil
	}

	primaryFieldData, err := autoGenPrimaryFieldData(primaryFieldSchema, it.insertMsg.GetRowIDs())
	if err != nil {
		return err
	}
	primaryFieldData.FieldId = primaryFieldSchema.GetFieldID()
	replacePrimaryFieldData(it, primaryFieldSchema, primaryFieldData)

	ids, err := parsePrimaryFieldData2IDs(primaryFieldData)
	if err != nil {
		return err
	}
	it.result.IDs = ids
	return nil
}

func replacePrimaryFieldData(it *InsertTask, primaryFieldSchema *schemapb.FieldSchema, primaryFieldData *schemapb.FieldData) {
	for idx, fieldData := range it.insertMsg.GetFieldsData() {
		if fieldData.GetFieldId() == primaryFieldSchema.GetFieldID() || fieldData.GetFieldName() == primaryFieldSchema.GetName() {
			it.insertMsg.FieldsData[idx] = primaryFieldData
			return
		}
	}
	it.insertMsg.FieldsData = append(it.insertMsg.FieldsData, primaryFieldData)
}

func reassignAutoIDByOffsetChannels(
	rowIDs []int64,
	primaryDataType schemapb.DataType,
	channelNames []vChan,
	clusterID uint64,
	allocFunc func(uint32) (int64, int64, error),
) error {
	return reassignAutoIDByOffsetRoute(rowIDs, primaryDataType, nil, channelNames, clusterID, allocFunc)
}

func reassignAutoIDByOffsetRoute(
	rowIDs []int64,
	primaryDataType schemapb.DataType,
	writeRoute *routing.WriteRoute,
	channelNames []vChan,
	clusterID uint64,
	allocFunc func(uint32) (int64, int64, error),
) error {
	_, err := reassignAutoIDOffsetsByRoute(rowIDs, nil, primaryDataType, writeRoute, channelNames, clusterID, allocFunc)
	return err
}

func reassignAutoIDOffsetsByRoute(
	rowIDs []int64,
	selectedOffsets []int,
	primaryDataType schemapb.DataType,
	writeRoute *routing.WriteRoute,
	channelNames []vChan,
	clusterID uint64,
	allocFunc func(uint32) (int64, int64, error),
) (bool, error) {
	numTargets := writeRoute.TargetCount(channelNames)
	if len(rowIDs) == 0 || numTargets <= 1 {
		return false, nil
	}
	if selectedOffsets != nil && len(selectedOffsets) == 0 {
		return false, nil
	}
	if allocFunc == nil {
		return false, merr.WrapErrServiceInternalMsg("id allocator is nil")
	}

	legacyLen := len(channelNames)
	required := make([]int, numTargets)
	var candidates []int64
	if selectedOffsets == nil {
		for offset := range rowIDs {
			required[writeRoute.TargetForOffset(offset, legacyLen)]++
		}
		candidates = rowIDs
	} else {
		candidates = make([]int64, len(selectedOffsets))
		for i, offset := range selectedOffsets {
			required[writeRoute.TargetForOffset(offset, legacyLen)]++
			candidates[i] = rowIDs[offset]
		}
	}

	buckets := make([][]int64, numTargets)
	candidateTargets, err := appendAutoIDCandidatesByRoute(buckets, candidates, primaryDataType, writeRoute, channelNames)
	if err != nil {
		return false, err
	}
	if selectedOffsets != nil {
		alreadyAligned := true
		for i, offset := range selectedOffsets {
			if int(candidateTargets[i]) != writeRoute.TargetForOffset(offset, legacyLen) {
				alreadyAligned = false
				break
			}
		}
		if alreadyAligned {
			return false, nil
		}
	}

	// Each round allocates fresh IDs scaled by the missing targets' residue weights
	// and routes them into target buckets by PK hash. Bound the loop so a
	// pathological hash distribution cannot spin forever.
	const maxAutoIDStabilizeRounds = 256
	shortByTarget := make([]int, numTargets)
	for round := 0; ; round++ {
		missing := computeShortAutoIDTargets(required, buckets, shortByTarget)
		if missing == 0 {
			break
		}
		if round >= maxAutoIDStabilizeRounds {
			return false, merr.WrapErrServiceInternalMsg(
				"failed to stabilize idempotent autoID assignment: still short %d candidate(s) across %d target shards after %d allocation rounds",
				missing, numTargets, maxAutoIDStabilizeRounds,
			)
		}
		allocCount := writeRoute.TopUpAllocationCount(shortByTarget)
		begin, end, err := common.AllocAutoID(allocFunc, allocCount, clusterID)
		if err != nil {
			return false, err
		}
		if _, err := appendAutoIDRangeCandidates(buckets, begin, end, primaryDataType, writeRoute, channelNames); err != nil {
			return false, err
		}
	}

	cursor := make([]int, numTargets)
	changed := false
	if selectedOffsets == nil {
		for offset := range rowIDs {
			target := writeRoute.TargetForOffset(offset, legacyLen)
			next := buckets[target][cursor[target]]
			cursor[target]++
			if rowIDs[offset] != next {
				rowIDs[offset] = next
				changed = true
			}
		}
	} else {
		for _, offset := range selectedOffsets {
			target := writeRoute.TargetForOffset(offset, legacyLen)
			next := buckets[target][cursor[target]]
			cursor[target]++
			if rowIDs[offset] != next {
				rowIDs[offset] = next
				changed = true
			}
		}
	}
	return changed, nil
}

func appendAutoIDRangeCandidates(buckets [][]int64, begin, end int64, primaryDataType schemapb.DataType, writeRoute *routing.WriteRoute, channelNames []vChan) ([]uint32, error) {
	rowIDs := make([]int64, 0, end-begin)
	for id := begin; id < end; id++ {
		rowIDs = append(rowIDs, id)
	}
	return appendAutoIDCandidatesByRoute(buckets, rowIDs, primaryDataType, writeRoute, channelNames)
}

func appendAutoIDCandidatesByChannels(buckets [][]int64, rowIDs []int64, primaryDataType schemapb.DataType, channelNames []vChan) error {
	_, err := appendAutoIDCandidatesByRoute(buckets, rowIDs, primaryDataType, nil, channelNames)
	return err
}

func appendAutoIDCandidatesByRoute(buckets [][]int64, rowIDs []int64, primaryDataType schemapb.DataType, writeRoute *routing.WriteRoute, channelNames []vChan) ([]uint32, error) {
	ids, err := autoIDCandidatesToPrimaryIDs(rowIDs, primaryDataType)
	if err != nil {
		return nil, err
	}
	hashes, err := writeRoute.HashIndexes(ids, channelNames)
	if err != nil {
		return nil, err
	}
	for bucket, selected := range groupRowsByChannel(hashes, len(buckets)) {
		for _, row := range selected {
			buckets[bucket] = append(buckets[bucket], rowIDs[row])
		}
	}
	return hashes, nil
}

func computeShortAutoIDTargets(required []int, buckets [][]int64, shortByTarget []int) int {
	missing := 0
	for target, count := range required {
		short := count - len(buckets[target])
		if short > 0 {
			shortByTarget[target] = short
			missing += short
		} else {
			shortByTarget[target] = 0
		}
	}
	return missing
}

func autoIDCandidatesToPrimaryIDs(rowIDs []int64, primaryDataType schemapb.DataType) (*schemapb.IDs, error) {
	switch primaryDataType {
	case schemapb.DataType_Int64:
		return &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{
				IntId: &schemapb.LongArray{Data: rowIDs},
			},
		}, nil
	case schemapb.DataType_VarChar:
		fieldData, err := autoGenPrimaryFieldData(&schemapb.FieldSchema{DataType: schemapb.DataType_VarChar}, rowIDs)
		if err != nil {
			return nil, err
		}
		return parsePrimaryFieldData2IDs(fieldData)
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported auto id primary field type: %s", primaryDataType.String())
	}
}
