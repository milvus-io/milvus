package dml

import (
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func (it *InsertTask) reassignAutoIDForStableIdempotency(primaryFieldSchema *schemapb.FieldSchema, channelNames []vChan) error {
	channelNames = it.writeRoute.ChannelNames(channelNames)
	if len(channelNames) <= 1 || len(it.insertMsg.GetRowIDs()) == 0 {
		return nil
	}
	if it.idempotencyKey == "" {
		return merr.WrapErrServiceInternalMsg("idempotency key is required to stabilize auto id shard assignment")
	}
	if it.idAllocator == nil {
		return merr.WrapErrServiceInternalMsg("id allocator is required to stabilize auto id shard assignment")
	}

	// The routing base must stay exactly the channel list returned by the channel
	// manager: PK routing is index-based (HashPK2Channels only uses len(channels),
	// then channelNames[idx]), and delete / the delete leg of upsert hash against
	// that same unpermuted list. Reordering it here would map a PK to a different
	// vchannel than delete later picks for the very same PK.
	it.vChannels = channelNames
	clusterID := paramtable.Get().CommonCfg.ClusterID.GetAsUint64()
	if err := reassignAutoIDByOffsetChannels(
		it.insertMsg.RowIDs,
		primaryFieldSchema.GetDataType(),
		channelNames,
		clusterID,
		it.idAllocator.Alloc, it.writeRoute,
	); err != nil {
		return err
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
	route *routing.WriteRoute,
) error {
	channelNames = route.ChannelNames(channelNames)
	numChannels := len(channelNames)
	if len(rowIDs) == 0 || numChannels <= 1 {
		return nil
	}
	if allocFunc == nil {
		return merr.WrapErrServiceInternalMsg("id allocator is nil")
	}

	// Retry stability comes from the offset bucketing alone: offset%numChannels is
	// evaluated against the caller's channel order, which is the collection's stored
	// vchannel list. That order must not be permuted here, otherwise the resulting
	// PK->vchannel map diverges from the one delete uses; see
	// reassignAutoIDForStableIdempotency.
	required := make([]int, numChannels)
	for offset := range rowIDs {
		required[autoIDOffsetBucket(route, offset, numChannels)]++
	}

	buckets := make([][]int64, numChannels)
	if err := appendAutoIDCandidatesByChannels(buckets, rowIDs, primaryDataType, channelNames, route); err != nil {
		return err
	}
	// Each round allocates ids and routes them to buckets by PK hash, which
	// normally fills every short bucket within a couple of rounds. Bound the loop
	// so a pathological hash distribution cannot spin forever and keep burning the
	// global id space; fail loudly after a generous cap instead.
	//
	// COST (accepted by design): a candidate that hashes into an already-satisfied
	// bucket is discarded, and each top-up round deliberately over-allocates
	// (missing * numChannels) so that one round almost always suffices. Id
	// amplification therefore grows with shard count and shrinks with batch size:
	// ~1.01x for 100k rows over 4 shards, ~1.25x for 10k over 16, but ~21x for a
	// 100-row insert over 64 shards, where the over-allocation dominates. Rounds
	// stay at 1 in the common case, far below maxAutoIDStabilizeRounds. The id
	// space is int64, so even the worst ratio is immaterial in absolute terms:
	// 21x of a 100-row insert is ~2k ids. The alternatives do not work: deriving the
	// shard from the row offset directly would break Delete/Upsert, whose
	// index-based routing hashes the PK against the same channel list (the
	// insert's row->shard assignment MUST equal hash(assignedPK)%%n), and
	// deterministic PRNG-generated ids cannot guarantee global uniqueness. The
	// id space is int64, so the burn is negligible; the extra RTT only applies
	// to autoID inserts carrying an explicit idempotency key.
	const maxAutoIDStabilizeRounds = 256
	for round := 0; ; round++ {
		missing := missingAutoIDBucketCount(required, buckets)
		if missing == 0 {
			break
		}
		if round >= maxAutoIDStabilizeRounds {
			return merr.WrapErrServiceInternalMsg("failed to stabilize idempotent autoID assignment: still short %d candidate(s) across %d channels after %d allocation rounds", missing, numChannels, maxAutoIDStabilizeRounds)
		}
		allocCount := uint64(missing) * uint64(route.MinBucketEstimate(required, buckets, numChannels))
		if allocCount < uint64(numChannels) {
			allocCount = uint64(numChannels)
		}
		if allocCount > math.MaxUint32 {
			allocCount = math.MaxUint32
		}
		begin, end, err := common.AllocAutoID(allocFunc, uint32(allocCount), clusterID)
		if err != nil {
			return err
		}
		if err := appendAutoIDRangeCandidates(buckets, begin, end, primaryDataType, channelNames, route); err != nil {
			return err
		}
	}

	cursor := make([]int, numChannels)
	for offset := range rowIDs {
		bucket := autoIDOffsetBucket(route, offset, numChannels)
		rowIDs[offset] = buckets[bucket][cursor[bucket]]
		cursor[bucket]++
	}
	return nil
}

func appendAutoIDRangeCandidates(buckets [][]int64, begin, end int64, primaryDataType schemapb.DataType, channelNames []vChan, route *routing.WriteRoute) error {
	rowIDs := make([]int64, 0, end-begin)
	for id := begin; id < end; id++ {
		rowIDs = append(rowIDs, id)
	}
	return appendAutoIDCandidatesByChannels(buckets, rowIDs, primaryDataType, channelNames, route)
}

func appendAutoIDCandidatesByChannels(buckets [][]int64, rowIDs []int64, primaryDataType schemapb.DataType, channelNames []vChan, route *routing.WriteRoute) error {
	ids, err := autoIDCandidatesToPrimaryIDs(rowIDs, primaryDataType)
	if err != nil {
		return err
	}
	indexes, err := route.HashIndexes(ids, channelNames)
	if err != nil {
		return err
	}
	for channel, selected := range groupRowsByChannel(indexes, len(channelNames)) {
		for _, row := range selected {
			buckets[channel] = append(buckets[channel], rowIDs[row])
		}
	}
	return nil
}

func missingAutoIDBucketCount(required []int, buckets [][]int64) int {
	missing := 0
	for bucket, count := range required {
		if count > len(buckets[bucket]) {
			missing += count - len(buckets[bucket])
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

func autoIDOffsetBucket(route *routing.WriteRoute, offset, count int) int {
	if route == nil {
		return offset % count
	}
	return int(route.OffsetIndex(uint64(offset)))
}
