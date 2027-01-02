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

package dml

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/routing"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/fastpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// repackInsertMessages encodes ordinary Insert rows without delete effects or CAS.
func repackInsertMessages(ctx context.Context, cache Cache, channels []string, source *msgstream.InsertMsg, ids *schemapb.IDs, partitionKeys *schemapb.FieldData, schema *schemapb.CollectionSchema, version int32, key message.IdempotencyKey) ([]message.MutableMessage, error) {
	return packInsertOrUpsertMessages(ctx, cache, channels, source, ids, partitionKeys, schema, version, nil, key, nil, 0, message.MessageTypeInsert, nil, nil)
}

// repackUpsertMessages encodes rows with explicit delete effects and optional CAS.
func repackUpsertMessages(ctx context.Context, cache Cache, channels []string, source *msgstream.InsertMsg, ids *schemapb.IDs, partitionKeys *schemapb.FieldData, schema *schemapb.CollectionSchema, version int32, cas map[string]*messagespb.PartialUpdateCAS, key message.IdempotencyKey, deletion *msgpb.DeleteRequest, deleteTimestamp uint64) ([]message.MutableMessage, error) {
	return packInsertOrUpsertMessages(ctx, cache, channels, source, ids, partitionKeys, schema, version, cas, key, deletion, deleteTimestamp, message.MessageTypeUpsert, nil, nil)
}

// packInsertOrUpsertMessages builds one logical write per nonempty VChannel.
// Partition placement is independent of the explicit Upsert deletion scope.
func packInsertOrUpsertMessages(ctx context.Context, cache Cache, channels []string, source *msgstream.InsertMsg, ids *schemapb.IDs, partitionKeys *schemapb.FieldData, schema *schemapb.CollectionSchema, version int32, cas map[string]*messagespb.PartialUpdateCAS, key message.IdempotencyKey, deletion *msgpb.DeleteRequest, deleteTimestamp uint64, typ message.MessageType, route *routing.WriteRoute, filter *splitWriteRows) ([]message.MutableMessage, error) {
	channels = route.ChannelNames(channels)
	hashes, err := route.HashIndexes(ids, channels)
	if err != nil {
		return nil, err
	}
	source.HashValues = hashes
	grouped := groupRowsByChannel(hashes, len(channels))
	var included []bool
	if filter != nil {
		included = make([]bool, len(hashes))
		for channelIndex, channel := range channels {
			physical := route.Target(channel).PhysicalWriteVChannel
			selected := grouped[channelIndex][:0]
			for _, row := range grouped[channelIndex] {
				if filter.include(physical, row) {
					included[row] = true
					selected = append(selected, row)
				}
			}
			grouped[channelIndex] = selected
		}
	}
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil {
		return nil, err
	}
	partitions, partitionIndexes, err := resolveInsertPartitions(ctx, cache, source, partitionKeys)
	if err != nil {
		return nil, err
	}
	columns := make([]*schemapb.FieldData, 0, len(source.GetFieldsData()))
	for _, field := range source.GetFieldsData() {
		if field.GetFieldId() > 1 && field.GetFieldId() != pk.GetFieldID() {
			columns = append(columns, field)
		}
	}
	viewSource := &msgpb.InsertRequest{NumRows: source.GetNumRows(), RowIDs: source.GetRowIDs(), Timestamps: source.GetTimestamps(), FieldsData: columns, Version: msgpb.InsertDataVersion_ColumnBased}
	// Current Proxy deletes refer to preserved existing keys. Group their
	// occurrences by VChannel in original delete order.
	var deleteOffsets map[uint32][]int
	if included == nil {
		deleteOffsets, err = matchUpsertDeletes(ids, deletion.GetPrimaryKeys(), source.HashValues)
	} else {
		deleteOffsets, err = matchUpsertDeletesFiltered(ids, deletion.GetPrimaryKeys(), source.HashValues, included)
	}
	if err != nil {
		return nil, err
	}
	fallbackCipher := hookutil.GetEzByCollProperties(schema.GetProperties(), source.GetCollectionID()).AsMessageConfig()
	result := make([]message.MutableMessage, 0, len(channels))
	for channelIndex, channel := range channels {
		selected := grouped[channelIndex]
		if len(selected) == 0 {
			continue
		}
		target := route.Target(channel)
		rows, assignments, err := packInsertRows(source, ids, selected, key, partitions, partitionIndexes)
		if err != nil {
			return nil, err
		}
		var splitTarget *message.SplitTarget
		if target.Preparing() {
			splitTarget = &message.SplitTarget{
				Ordinal:  target.SplitTargetOrdinal,
				Vchannel: target.LogicalVChannel,
			}
		}
		var built message.MutableMessage
		switch typ {
		case message.MessageTypeInsert:
			encoder, err := fastpb.NewInsertMessageViewEncoder(&messagespb.InsertMessageBody{Rows: rows}, viewSource, selected)
			if err != nil {
				return nil, err
			}
			header := &message.InsertMessageHeaderV2{CollectionId: source.GetCollectionID(), Partitions: assignments, SchemaVersion: &version}
			built, err = message.NewInsertMessageBuilderV2().WithVChannel(target.PhysicalWriteVChannel).WithHeader(header).WithBodyEncoder(encoder).WithFallbackCipher(fallbackCipher).WithIdempotencyKey(key).WithSplitTarget(splitTarget).BuildMutable()
			if err != nil {
				return nil, err
			}
		case message.MessageTypeUpsert:
			body := &message.UpsertMessageBody{Rows: rows}
			if cas != nil {
				proof, ok := cas[target.PhysicalWriteVChannel]
				if !ok || proof == nil {
					return nil, merr.WrapErrServiceInternalMsg("missing partial update CAS proof")
				}
				body.PartialUpdateCas = proof
			}
			offsets := deleteOffsets[uint32(channelIndex)]
			body.DeleteEffects, err = packUpsertDeleteEffects(ctx, deletion, target.PhysicalWriteVChannel, deleteTimestamp, offsets)
			if err != nil {
				return nil, err
			}
			encoder, err := fastpb.NewUpsertViewEncoder(body, viewSource, selected)
			if err != nil {
				return nil, err
			}
			header := &message.UpsertMessageHeader{CollectionId: source.GetCollectionID(), Partitions: assignments, SchemaVersion: &version, DeleteRows: uint64(len(offsets))}
			builder := message.NewUpsertMessageBuilderV2().WithVChannel(target.PhysicalWriteVChannel).WithHeader(header).WithBodyEncoder(encoder).WithFallbackCipher(fallbackCipher).WithIdempotencyKey(key).WithSplitTarget(splitTarget)
			if body.PartialUpdateCas != nil {
				builder.WithProperty("_puc", "")
			}
			built, err = builder.BuildMutable()
			if err != nil {
				return nil, err
			}
		default:
			panic("unexpected row write message type")
		}
		result = append(result, built)
	}
	return result, nil
}

// packUpsertDeleteEffects applies the same logical DeleteRequest quota as Delete,
// before allInsertedKeys compaction or encryption. Only effects are split; the
// VChannel's rows and tombstones remain in one atomic Upsert message.
func packUpsertDeleteEffects(ctx context.Context, deletion *msgpb.DeleteRequest, channel string, timestamp uint64, offsets []int) ([]*messagespb.UpsertDeleteEffect, error) {
	if len(offsets) == 0 {
		return nil, nil
	}
	// Borrow the prepared Proxy metadata without copying PKs or timestamps.
	// Upsert has no separately allocated Delete MsgID; use its actual Base.
	template := &msgpb.DeleteRequest{
		Base: deletion.GetBase(), DbName: deletion.GetDbName(),
		CollectionName: deletion.GetCollectionName(), PartitionName: deletion.GetPartitionName(),
		CollectionID: deletion.GetCollectionID(), PartitionID: deletion.GetPartitionID(), ShardName: channel,
	}
	limit := paramtable.Get().QuotaConfig.MaxDeleteSize.GetAsInt()
	var effects []*messagespb.UpsertDeleteEffect
	for len(offsets) > 0 {
		count, err := deleteMessageRowCount(ctx, template, deletion.GetPrimaryKeys(), offsets, timestamp, limit)
		if err != nil {
			return nil, err
		}
		keys, err := idsByOffsets(deletion.GetPrimaryKeys(), offsets[:count])
		if err != nil {
			return nil, err
		}
		effect := &messagespb.UpsertDeleteEffect{KeySource: &messagespb.UpsertDeleteEffect_PrimaryKeys{PrimaryKeys: keys}}
		if deletion.GetPartitionID() == -1 {
			effect.Scope = &messagespb.UpsertDeleteEffect_AllPartitions{AllPartitions: &messagespb.UpsertAllPartitions{}}
		} else {
			effect.Scope = &messagespb.UpsertDeleteEffect_PartitionId{PartitionId: deletion.GetPartitionID()}
		}
		effects = append(effects, effect)
		offsets = offsets[count:]
	}
	return effects, nil
}

// groupRowsByChannel preserves request order within each routed VChannel.
func groupRowsByChannel(channels []uint32, channelCount int) [][]int {
	groups := make([][]int, channelCount)
	for row, channel := range channels {
		groups[channel] = append(groups[channel], row)
	}
	return groups
}

// resolveInsertPartitions resolves the request placement before VChannel packing.
// A fixed partition has no per-row indexes.
func resolveInsertPartitions(ctx context.Context, cache Cache, source *msgstream.InsertMsg, partitionKeys *schemapb.FieldData) ([]int64, []uint32, error) {
	if partitionKeys == nil {
		partition, err := cache.GetPartitionID(ctx, source.GetDbName(), source.CollectionName, source.PartitionName)
		return []int64{partition}, nil, err
	}
	names, err := getDefaultPartitionsInPartitionKeyMode(ctx, cache, source.GetDbName(), source.CollectionName)
	if err != nil {
		return nil, nil, err
	}
	indexes, err := typeutil.HashKey2Partitions(partitionKeys, names)
	if err != nil {
		return nil, nil, err
	}
	partitions := make([]int64, len(names))
	for index, name := range names {
		partitions[index], err = cache.GetPartitionID(ctx, source.GetDbName(), source.CollectionName, name)
		if err != nil {
			return nil, nil, err
		}
	}
	return partitions, indexes, nil
}

// packInsertRows selects row identity and builds this VChannel's partition table
// in one pass over original source offsets. The receiver supplies logical sizes.
func packInsertRows(source *msgstream.InsertMsg, ids *schemapb.IDs, selected []int, key message.IdempotencyKey, partitions []int64, partitionIndexes []uint32) (*messagespb.InsertRows, []*message.PartitionSegmentAssignment, error) {
	keys, err := idsByOffsets(ids, selected)
	if err != nil {
		return nil, nil, err
	}
	rows := &messagespb.InsertRows{PrimaryKeys: keys, RowIdsEncoding: &messagespb.InsertRows_RowIds{RowIds: &schemapb.LongArray{Data: make([]int64, len(selected))}}}
	if key != "" {
		rows.RequestRowMapping = &messagespb.RequestRowMapping{RowOffsets: make([]uint32, len(selected))}
	}
	var assignments []*message.PartitionSegmentAssignment
	var localIndexes map[uint32]uint32
	if partitionIndexes == nil {
		assignments = []*message.PartitionSegmentAssignment{{PartitionId: partitions[0]}}
	} else {
		localIndexes = make(map[uint32]uint32)
	}
	for index, row := range selected {
		rows.GetRowIds().Data[index] = source.GetRowIDs()[row]
		if rows.RequestRowMapping != nil {
			rows.RequestRowMapping.RowOffsets[index] = uint32(row)
		}
		local := uint32(0)
		if partitionIndexes != nil {
			partition := partitionIndexes[row]
			var exists bool
			local, exists = localIndexes[partition]
			if !exists {
				local = uint32(len(assignments))
				localIndexes[partition] = local
				assignments = append(assignments, &message.PartitionSegmentAssignment{PartitionId: partitions[partition]})
				if local == 1 {
					rows.PartitionIndexes = make([]uint32, len(selected))
				}
			}
		}
		assignments[local].Rows++
		if rows.PartitionIndexes != nil {
			rows.PartitionIndexes[index] = local
		}
	}
	return rows, assignments, nil
}

// matchUpsertDeletes groups each delete occurrence by its preserved row's
// VChannel. channels comes from PK routing, so duplicate keys share a channel.
// Appending in original delete order keeps occurrences ordered.
func matchUpsertDeletes(inserted, deleted *schemapb.IDs, channels []uint32) (map[uint32][]int, error) {
	return matchUpsertDeletesFiltered(inserted, deleted, channels, nil)
}

func matchUpsertDeletesFiltered(inserted, deleted *schemapb.IDs, channels []uint32, included []bool) (map[uint32][]int, error) {
	if typeutil.GetSizeOfIDs(deleted) == 0 {
		return nil, nil
	}
	offsets := make(map[uint32][]int)
	byInt := make(map[int64]uint32)
	keepInt := make(map[int64]bool)
	byString := make(map[string]uint32)
	keepString := make(map[string]bool)
	for row, key := range inserted.GetIntId().GetData() {
		byInt[key] = channels[row]
		keepInt[key] = included == nil || included[row]
	}
	for row, key := range inserted.GetStrId().GetData() {
		byString[key] = channels[row]
		keepString[key] = included == nil || included[row]
	}
	for offset, key := range deleted.GetIntId().GetData() {
		channel, ok := byInt[key]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("Upsert deletion has no corresponding preserved row")
		}
		if keepInt[key] {
			offsets[channel] = append(offsets[channel], offset)
		}
	}
	for offset, key := range deleted.GetStrId().GetData() {
		channel, ok := byString[key]
		if !ok {
			return nil, merr.WrapErrServiceInternalMsg("Upsert deletion has no corresponding preserved row")
		}
		if keepString[key] {
			offsets[channel] = append(offsets[channel], offset)
		}
	}
	return offsets, nil
}

// deleteMessageRowCount selects a prefix that fits the logical Delete limit.
// request contains fixed fields but no rows yet; timestamp is the Proxy row timestamp.
// Routing supplies valid PKs and source offsets. No candidate body is encoded.
func deleteMessageRowCount(ctx context.Context, request *msgpb.DeleteRequest, keys *schemapb.IDs, selected []int, timestamp uint64, maxDeleteSize int) (int, error) {
	if maxDeleteSize == -1 {
		return len(selected), nil
	}
	baseSize := proto.Size(request)
	timestampSize := protowire.SizeVarint(timestamp)
	keyBytes := 0
	for index, row := range selected {
		var keysSize int
		switch data := keys.GetIdField().(type) {
		case *schemapb.IDs_IntId:
			keyBytes += protowire.SizeVarint(uint64(data.IntId.Data[row]))
			keysSize = protowire.SizeTag(1) + protowire.SizeBytes(protowire.SizeTag(1)+protowire.SizeBytes(keyBytes))
		case *schemapb.IDs_StrId:
			keyBytes += protowire.SizeTag(1) + protowire.SizeBytes(len(data.StrId.Data[row]))
			keysSize = protowire.SizeTag(2) + protowire.SizeBytes(keyBytes)
		default:
			panic("unexpected delete primary key type")
		}
		rows := index + 1
		size := baseSize + protowire.SizeTag(12) + protowire.SizeBytes(keysSize) +
			protowire.SizeTag(10) + protowire.SizeBytes(rows*timestampSize) +
			protowire.SizeTag(11) + protowire.SizeVarint(uint64(rows))
		if size > maxDeleteSize {
			if index > 0 {
				return index, nil
			}
			mlog.Warn(ctx, "materialized delete message exceeds maxDeleteSize",
				mlog.Int("message size", size), mlog.Int("maxDeleteSize", maxDeleteSize))
			return 0, merr.WrapErrAsInputError(merr.WrapErrParameterTooLarge(
				fmt.Sprintf("delete materialized message size %d exceeds maxDeleteSize %d", size, maxDeleteSize)))
		}
	}
	return len(selected), nil
}

func repackDeleteMessages(
	ctx context.Context,
	primaryKeys *schemapb.IDs,
	vChannels []string,
	idAllocator allocator.Interface,
	ts uint64,
	collectionID int64,
	collectionName string,
	partitionID int64,
	partitionName string,
	dbName string,
) ([]*msgstream.DeleteMsg, int64, error) {
	return packDeleteMessages(ctx, primaryKeys, vChannels, idAllocator, ts, collectionID, collectionName, partitionID, partitionName, dbName, nil, nil)
}

func packDeleteMessages(
	ctx context.Context,
	primaryKeys *schemapb.IDs,
	vChannels []string,
	idAllocator allocator.Interface,
	ts uint64,
	collectionID int64,
	collectionName string,
	partitionID int64,
	partitionName string,
	dbName string,
	route *routing.WriteRoute,
	filter *splitWriteRows,
) ([]*msgstream.DeleteMsg, int64, error) {
	vChannels = route.ChannelNames(vChannels)
	hashValues, err := route.HashIndexes(primaryKeys, vChannels)
	if err != nil {
		return nil, 0, err
	}
	// Route first. Only the logical Delete quota splits a VChannel's keys;
	// DeleteTask.Execute appends split messages as independent autocommit waves
	// (no WAL txn), while the WAL remains responsible for backend-size chunking
	// of each message.
	groups := groupRowsByChannel(hashValues, len(vChannels))
	totalRows := 0
	for channel, vchannel := range vChannels {
		if filter != nil {
			physical := route.Target(vchannel).PhysicalWriteVChannel
			selected := groups[channel][:0]
			for _, offset := range groups[channel] {
				if filter.include(physical, offset) {
					selected = append(selected, offset)
				}
			}
			groups[channel] = selected
		}
		totalRows += len(groups[channel])
	}
	filter.resetMessages()
	messages := make([]*msgstream.DeleteMsg, 0, len(vChannels))
	maxDeleteSize := paramtable.Get().QuotaConfig.MaxDeleteSize.GetAsInt()
	for channel, vchannel := range vChannels {
		selected := groups[channel]
		for len(selected) > 0 {
			msgID, err := idAllocator.AllocOne()
			if err != nil {
				return nil, 0, err
			}
			msg := &msgstream.DeleteMsg{
				BaseMsg: msgstream.BaseMsg{Ctx: ctx},
				DeleteRequest: &msgpb.DeleteRequest{
					Base: commonpbutil.NewMsgBase(
						commonpbutil.WithMsgType(commonpb.MsgType_Delete),
						commonpbutil.WithMsgID(msgID),
						commonpbutil.WithTimeStamp(ts),
						commonpbutil.WithSourceID(paramtable.GetNodeID()),
					),
					ShardName: vchannel, CollectionName: collectionName,
					PartitionName: partitionName, DbName: dbName,
					CollectionID: collectionID, PartitionID: partitionID,
				},
			}
			rows, err := deleteMessageRowCount(ctx, msg.DeleteRequest, primaryKeys, selected, ts, maxDeleteSize)
			if err != nil {
				return nil, 0, err
			}
			msg.PrimaryKeys, err = idsByOffsets(primaryKeys, selected[:rows])
			if err != nil {
				return nil, 0, err
			}
			msg.NumRows = int64(rows)
			msg.Timestamps = make([]uint64, rows)
			msg.HashValues = make([]uint32, rows)
			for row := range rows {
				msg.Timestamps[row] = ts
				msg.HashValues[row] = uint32(channel)
			}
			messages = append(messages, msg)
			filter.recordMessage(selected[:rows])
			selected = selected[rows:]
		}
	}
	return messages, int64(totalRows), nil
}

func idsByOffsets(ids *schemapb.IDs, rowOffsets []int) (*schemapb.IDs, error) {
	if ids == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing mutation result ids")
	}
	if intIDs := ids.GetIntId(); intIDs != nil {
		data := intIDs.GetData()
		selected := make([]int64, 0, len(rowOffsets))
		for _, offset := range rowOffsets {
			if offset < 0 || offset >= len(data) {
				return nil, merr.WrapErrServiceInternalMsg("row offset %d out of int id range %d", offset, len(data))
			}
			selected = append(selected, data[offset])
		}
		return &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: selected}},
		}, nil
	}
	if strIDs := ids.GetStrId(); strIDs != nil {
		data := strIDs.GetData()
		selected := make([]string, 0, len(rowOffsets))
		for _, offset := range rowOffsets {
			if offset < 0 || offset >= len(data) {
				return nil, merr.WrapErrServiceInternalMsg("row offset %d out of string id range %d", offset, len(data))
			}
			selected = append(selected, data[offset])
		}
		return &schemapb.IDs{
			IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: selected}},
		}, nil
	}
	return nil, merr.WrapErrServiceInternalMsg("unsupported mutation result ids type")
}

func getDefaultPartitionsInPartitionKeyMode(ctx context.Context, metaCache Cache, dbName string, collectionName string) ([]string, error) {
	partitions, err := metaCache.GetPartitions(ctx, dbName, collectionName)
	if err != nil {
		return nil, err
	}

	// Make sure the order of the partition names got every time is the same
	partitionNames, _, err := typeutil.RearrangePartitionsForPartitionKey(partitions)
	if err != nil {
		return nil, err
	}

	return partitionNames, nil
}
