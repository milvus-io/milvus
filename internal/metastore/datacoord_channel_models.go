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
	"context"
	"reflect"
	"strconv"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// ChannelCheckpointType is the model type of channel checkpoints, values of
// *msgpb.MsgPosition stored at datacoord-meta/channel-cp/{vchannel}. The
// vchannel is the position's ChannelName; a decoded position takes it from
// its key (the last component, as the typed method took it), as recovery
// did for positions 2.2.2 stored under another name (#22181).
var ChannelCheckpointType = func() *ModelType {
	t := protoModelType("datacoord-meta/channel-cp", 1,
		func(v *msgpb.MsgPosition) []string { return []string{v.GetChannelName()} })
	decode := t.Unmarshal
	t.Unmarshal = func(coordinate []string, value []byte) (any, error) {
		v, err := decode(coordinate, value)
		if err != nil {
			return nil, err
		}
		pos := v.(*msgpb.MsgPosition)
		pos.ChannelName = lo.LastOrEmpty(coordinate)
		return pos, nil
	}
	return RegisterModelType(t)
}()

// SaveChannelCheckpoint returns an UpdateAction that creates or replaces the
// checkpoint of vChannel with pos. A pos naming another channel is saved as
// a copy named vChannel, so the record sits under vChannel.
func SaveChannelCheckpoint(vChannel string, pos *msgpb.MsgPosition) UpdateAction {
	if pos != nil && pos.GetChannelName() != vChannel {
		pos = proto.Clone(pos).(*msgpb.MsgPosition)
		pos.ChannelName = vChannel
	}
	return save(pos)
}

// DropChannelCheckpoint returns an UpdateAction that removes the checkpoint
// of vChannel.
func DropChannelCheckpoint(vChannel string) UpdateAction {
	return drop(&msgpb.MsgPosition{ChannelName: vChannel})
}

// ListChannelCheckpoints returns every channel checkpoint by vchannel.
func ListChannelCheckpoints(ctx context.Context, c GenericCatalog) (map[string]*msgpb.MsgPosition, error) {
	positions, err := ListValues[*msgpb.MsgPosition](ctx, c, ChannelCheckpointType, nil)
	if err != nil {
		return nil, err
	}
	byChannel := make(map[string]*msgpb.MsgPosition, len(positions))
	for _, pos := range positions {
		byChannel[pos.GetChannelName()] = pos
	}
	return byChannel, nil
}

// The values of a channel flag.
const (
	// ChannelFlagAdded marks a live channel.
	ChannelFlagAdded = "non-removed"
	// ChannelFlagRemoved is what older versions wrote for a dropped channel
	// instead of deleting the flag.
	ChannelFlagRemoved = "removed"
)

// ChannelFlag is the removal flag of a channel: Value is ChannelFlagAdded
// while the channel is live. A missing flag reads as a dropped channel.
type ChannelFlag struct {
	Channel string
	Value   string
}

// ChannelFlagType is the model type of channel flags, stored as the bare
// Value string at datacoord-meta/channel-removal/{channel}. The channel is
// taken from the key's last component, as the typed methods took it.
var ChannelFlagType = RegisterModelType(ModelType{
	Root:   "datacoord-meta/channel-removal",
	Depth:  1,
	GoType: reflect.TypeOf((*ChannelFlag)(nil)),
	Coordinate: func(v any) []string {
		return []string{v.(*ChannelFlag).Channel}
	},
	Marshal: func(v any) ([]byte, error) {
		return []byte(v.(*ChannelFlag).Value), nil
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		return &ChannelFlag{Channel: lo.LastOrEmpty(coordinate), Value: string(value)}, nil
	},
})

// MarkChannelAdded returns an UpdateAction that marks channel live.
func MarkChannelAdded(channel string) UpdateAction {
	return save(&ChannelFlag{Channel: channel, Value: ChannelFlagAdded})
}

// DropChannelFlag returns an UpdateAction that deletes the flag of a dropped
// channel. Channel drop composes it after the channel's dropped segments, so
// the chunked fallback lands it last.
func DropChannelFlag(channel string) UpdateAction {
	return drop(&ChannelFlag{Channel: channel})
}

// ChannelExists reports whether channel is marked live. A missing flag is
// an absent channel; other lookup failures are returned.
func ChannelExists(ctx context.Context, c GenericCatalog, channel string) (bool, error) {
	v, _, err := c.Get(ctx, ChannelFlagType, []string{channel})
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, merr.Wrapf(err, "failed to load channel marker %s", channel)
	}
	return v.(*ChannelFlag).Value == ChannelFlagAdded, nil
}

// RemoveDroppedChannelFlags deletes every flag whose value is
// ChannelFlagRemoved and returns how many it deleted. A missing flag reads
// the same as "removed" for every reader, including older versions after a
// downgrade, so the delete changes no behavior.
func RemoveDroppedChannelFlags(ctx context.Context, c GenericCatalog) (int, error) {
	listed, err := c.List(ctx, ChannelFlagType, nil, ListOptions{
		Filter: func(v any) bool { return v.(*ChannelFlag).Value == ChannelFlagRemoved },
	})
	if err != nil {
		return 0, err
	}
	if len(listed.Values) == 0 {
		return 0, nil
	}
	actions := make([]UpdateAction, 0, len(listed.Values))
	for _, v := range listed.Values {
		actions = append(actions, drop(v))
	}
	if err := c.Update(ctx, actions...); err != nil {
		return 0, err
	}
	return len(actions), nil
}

// PartitionStatsInfoType is the model type of partition stats infos, values
// of *datapb.PartitionStatsInfo stored at
// datacoord-meta/partition-stats/{collectionID}/{partitionID}/{vchannel}/{version}.
var PartitionStatsInfoType = registerProtoType("datacoord-meta/partition-stats", 4,
	func(v *datapb.PartitionStatsInfo) []string {
		return []string{id(v.GetCollectionID()), id(v.GetPartitionID()), v.GetVChannel(), id(v.GetVersion())}
	})

// AddPartitionStats returns an UpdateAction that creates or replaces info.
// In a clustering publication it precedes the SavePartitionStatsVersion
// action that repoints the current version to it; the version pointer goes
// in the publication's final UpdateAtomic.
func AddPartitionStats(info *datapb.PartitionStatsInfo) UpdateAction { return save(info) }

// DropPartitionStats returns an UpdateAction that removes info. A
// partition-stats cleanup composes it after DropAnalyzeTask and any
// SavePartitionStatsVersion rollback; the cleanup always fits one txn.
func DropPartitionStats(info *datapb.PartitionStatsInfo) UpdateAction {
	// A nil info has an empty vchannel, which the catalog rejects.
	return drop(&datapb.PartitionStatsInfo{
		CollectionID: info.GetCollectionID(),
		PartitionID:  info.GetPartitionID(),
		VChannel:     info.GetVChannel(),
		Version:      info.GetVersion(),
	})
}

// PartitionStatsVersion is the current partition stats version of a
// channel partition: the version of the PartitionStatsInfo that queries
// use.
type PartitionStatsVersion struct {
	CollectionID int64
	PartitionID  int64
	VChannel     string
	Version      int64
}

// PartitionStatsVersionType is the model type of current partition stats
// versions, stored as the bare decimal Version at
// datacoord-meta/current-partition-stats-version/{collectionID}/{partitionID}/{vchannel}.
// The identity is taken from the key.
var PartitionStatsVersionType = RegisterModelType(ModelType{
	Root:   "datacoord-meta/current-partition-stats-version",
	Depth:  3,
	GoType: reflect.TypeOf((*PartitionStatsVersion)(nil)),
	Coordinate: func(v any) []string {
		p := v.(*PartitionStatsVersion)
		return []string{id(p.CollectionID), id(p.PartitionID), p.VChannel}
	},
	Marshal: func(v any) ([]byte, error) {
		return []byte(id(v.(*PartitionStatsVersion).Version)), nil
	},
	Unmarshal: func(coordinate []string, value []byte) (any, error) {
		version, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return nil, merr.WrapErrDataIntegrity(err, "invalid current partition stats version %q", value)
		}
		p := &PartitionStatsVersion{Version: version}
		if len(coordinate) == 3 {
			p.VChannel = coordinate[2]
			if p.CollectionID, err = strconv.ParseInt(coordinate[0], 10, 64); err == nil {
				p.PartitionID, err = strconv.ParseInt(coordinate[1], 10, 64)
			}
			if err != nil {
				return nil, merr.WrapErrDataIntegrity(err, "invalid current partition stats version key %q", coordinate)
			}
		}
		return p, nil
	},
})

// SavePartitionStatsVersion returns an UpdateAction that repoints a
// channel partition's current partition stats version.
func SavePartitionStatsVersion(collectionID, partitionID int64, vchannel string, version int64) UpdateAction {
	return save(&PartitionStatsVersion{
		CollectionID: collectionID,
		PartitionID:  partitionID,
		VChannel:     vchannel,
		Version:      version,
	})
}

// GetCurrentPartitionStatsVersion returns the current partition stats
// version of a channel partition, 0 when it has none.
func GetCurrentPartitionStatsVersion(ctx context.Context, c GenericCatalog, collectionID, partitionID int64, vchannel string) (int64, error) {
	v, _, err := c.Get(ctx, PartitionStatsVersionType, []string{id(collectionID), id(partitionID), vchannel})
	if errors.Is(err, merr.ErrIoKeyNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return v.(*PartitionStatsVersion).Version, nil
}
