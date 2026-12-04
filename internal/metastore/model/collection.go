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
	"slices"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	pb "github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

// TODO: These collection is dirty implementation and easy to be broken, we should drop it in the future.
//
// Fields and the Fields of each StructArrayFields entry are shared with
// the published collection view (see SchemaView) and with every
// ShallowClone: they are read-only. To change a field, replace it with
// a modified CloneField, or modify a Clone of the collection.
type Collection struct {
	TenantID          string
	DBID              int64
	CollectionID      int64
	Partitions        []*Partition
	Name              string
	DBName            string
	Description       string
	AutoID            bool
	Fields            []*Field
	StructArrayFields []*StructArrayField
	Functions         []*Function

	VirtualChannelNames    []string
	PhysicalChannelNames   []string
	ShardsNum              int32
	StartPositions         []*commonpb.KeyDataPair
	CreateTime             uint64
	ConsistencyLevel       commonpb.ConsistencyLevel
	Aliases                []string // TODO: deprecate this.
	Properties             []*commonpb.KeyValuePair
	State                  pb.CollectionState
	EnableDynamicField     bool
	EnableNamespace        bool
	UpdateTimestamp        uint64
	SchemaVersion          int32
	ShardInfos             map[string]*ShardInfo
	ShardModulus           uint32
	NextVChannelIndex      uint32
	PublishedShardTopology *pb.PublishedShardTopology
	FileResourceIds        []int64
	ExternalSource         string
	ExternalSpec           string
}

type ShardInfo struct {
	State                 pb.ShardState
	Residues              []uint32
	PhysicalWriteVChannel string
	SplitTimeTick         uint64
	PChannelName          string // the pchannel name of the shard, it is the same with the physical channel name.
	VChannelName          string // the vchannel name of the shard, it is the same with the virtual channel name.
	LastTruncateTimeTick  uint64 // the last truncate time tick of the shard, if the shard is not truncated, the value is 0.
}

// DDLChannels includes both sides of a split until source retirement. A
// retired source retains a WAL tombstone and has no collection/partition runtime.
func (c *Collection) DDLChannels() []string {
	channels := make([]string, 0, len(c.VirtualChannelNames))
	for _, name := range c.VirtualChannelNames {
		if shard := c.ShardInfos[name]; shard != nil && shard.State == pb.ShardState_ShardRetired {
			continue
		}
		channels = append(channels, name)
	}
	return channels
}

func (c *Collection) Available() bool {
	return c.State == pb.CollectionState_CollectionCreated
}

func (c *Collection) ShallowClone() *Collection {
	return &Collection{
		TenantID:               c.TenantID,
		DBID:                   c.DBID,
		CollectionID:           c.CollectionID,
		Name:                   c.Name,
		DBName:                 c.DBName,
		Description:            c.Description,
		AutoID:                 c.AutoID,
		Fields:                 c.Fields,
		StructArrayFields:      c.StructArrayFields,
		Partitions:             c.Partitions,
		VirtualChannelNames:    c.VirtualChannelNames,
		PhysicalChannelNames:   c.PhysicalChannelNames,
		ShardsNum:              c.ShardsNum,
		ConsistencyLevel:       c.ConsistencyLevel,
		CreateTime:             c.CreateTime,
		StartPositions:         c.StartPositions,
		Aliases:                c.Aliases,
		Properties:             c.Properties,
		State:                  c.State,
		EnableDynamicField:     c.EnableDynamicField,
		EnableNamespace:        c.EnableNamespace,
		Functions:              c.Functions,
		UpdateTimestamp:        c.UpdateTimestamp,
		SchemaVersion:          c.SchemaVersion,
		ShardInfos:             c.ShardInfos,
		ShardModulus:           c.ShardModulus,
		NextVChannelIndex:      c.NextVChannelIndex,
		PublishedShardTopology: c.PublishedShardTopology,
		FileResourceIds:        c.FileResourceIds,
		ExternalSource:         c.ExternalSource,
		ExternalSpec:           c.ExternalSpec,
	}
}

func (c *Collection) Clone() *Collection {
	shardInfos := make(map[string]*ShardInfo, len(c.ShardInfos))
	for channelName, shardInfo := range c.ShardInfos {
		shardInfos[channelName] = &ShardInfo{
			VChannelName:          channelName,
			PChannelName:          shardInfo.PChannelName,
			LastTruncateTimeTick:  shardInfo.LastTruncateTimeTick,
			State:                 shardInfo.State,
			Residues:              slices.Clone(shardInfo.Residues),
			PhysicalWriteVChannel: shardInfo.PhysicalWriteVChannel,
			SplitTimeTick:         shardInfo.SplitTimeTick,
		}
	}
	return &Collection{
		TenantID:               c.TenantID,
		DBID:                   c.DBID,
		CollectionID:           c.CollectionID,
		Name:                   c.Name,
		DBName:                 c.DBName,
		Description:            c.Description,
		AutoID:                 c.AutoID,
		Fields:                 CloneFields(c.Fields),
		StructArrayFields:      CloneStructArrayFields(c.StructArrayFields),
		Partitions:             ClonePartitions(c.Partitions),
		VirtualChannelNames:    common.CloneStringList(c.VirtualChannelNames),
		PhysicalChannelNames:   common.CloneStringList(c.PhysicalChannelNames),
		ShardsNum:              c.ShardsNum,
		ConsistencyLevel:       c.ConsistencyLevel,
		CreateTime:             c.CreateTime,
		StartPositions:         common.CloneKeyDataPairs(c.StartPositions),
		Aliases:                common.CloneStringList(c.Aliases),
		Properties:             common.CloneKeyValuePairs(c.Properties),
		State:                  c.State,
		EnableDynamicField:     c.EnableDynamicField,
		EnableNamespace:        c.EnableNamespace,
		Functions:              CloneFunctions(c.Functions),
		UpdateTimestamp:        c.UpdateTimestamp,
		SchemaVersion:          c.SchemaVersion,
		ShardInfos:             shardInfos,
		ShardModulus:           c.ShardModulus,
		NextVChannelIndex:      c.NextVChannelIndex,
		PublishedShardTopology: proto.CloneOf(c.PublishedShardTopology),
		FileResourceIds:        slices.Clone(c.FileResourceIds),
		ExternalSource:         c.ExternalSource,
		ExternalSpec:           c.ExternalSpec,
	}
}

// ToCollectionSchemaPB returns a schemapb.CollectionSchema populated from the
// current Collection. All schema-level fields are copied verbatim — callers
// override Version, Properties, EnableDynamicField, etc. after the call when
// the operation requires a different value.
//
// Centralizing the conversion here ensures that newly added schema fields are
// propagated consistently across every rootcoord broadcast/response path.
func (c *Collection) ToCollectionSchemaPB() *schemapb.CollectionSchema {
	return c.schemaPB(CloneFields)
}

// SchemaView returns the schema ToCollectionSchemaPB returns, except that
// it shares the model's field schemas instead of copying them: Fields
// holds c.Fields' elements, and each StructArrayFields entry is a new
// shell whose Fields holds the model's sub-fields. Callers must not
// modify the fields; use ToCollectionSchemaPB for a schema they may
// change.
func (c *Collection) SchemaView() *schemapb.CollectionSchema {
	// Clip so an append by a reader reallocates instead of writing into
	// the model's backing array.
	return c.schemaPB(slices.Clip[[]*Field])
}

// schemaPB builds the CollectionSchema with Fields and each struct
// field's sub-fields taken from fields(...).
func (c *Collection) schemaPB(fields func([]*Field) []*Field) *schemapb.CollectionSchema {
	return &schemapb.CollectionSchema{
		Name:               c.Name,
		Description:        c.Description,
		AutoID:             c.AutoID,
		Fields:             fields(c.Fields),
		StructArrayFields:  marshalStructArrayFieldModels(c.StructArrayFields, fields),
		Functions:          MarshalFunctionModels(c.Functions),
		EnableDynamicField: c.EnableDynamicField,
		EnableNamespace:    c.EnableNamespace,
		Properties:         c.Properties,
		DbName:             c.DBName,
		Version:            c.SchemaVersion,
		FileResourceIds:    c.FileResourceIds,
		ExternalSource:     c.ExternalSource,
		ExternalSpec:       c.ExternalSpec,
	}
}

func (c *Collection) GetPartitionNum(filterUnavailable bool) int {
	if !filterUnavailable {
		return len(c.Partitions)
	}
	return lo.CountBy(c.Partitions, func(p *Partition) bool { return p.Available() })
}

func (c *Collection) Equal(other Collection) bool {
	return c.TenantID == other.TenantID &&
		c.DBID == other.DBID &&
		CheckPartitionsEqual(c.Partitions, other.Partitions) &&
		c.Name == other.Name &&
		c.Description == other.Description &&
		c.AutoID == other.AutoID &&
		CheckFieldsEqual(c.Fields, other.Fields) &&
		CheckStructArrayFieldsEqual(c.StructArrayFields, other.StructArrayFields) &&
		c.ShardsNum == other.ShardsNum &&
		c.ConsistencyLevel == other.ConsistencyLevel &&
		checkParamsEqual(c.Properties, other.Properties) &&
		c.EnableDynamicField == other.EnableDynamicField &&
		c.EnableNamespace == other.EnableNamespace
}

func (c *Collection) ApplyUpdates(header *message.AlterCollectionMessageHeader, body *message.AlterCollectionMessageBody) {
	updateMask := header.UpdateMask
	updates := body.Updates
	for _, field := range updateMask.GetPaths() {
		switch field {
		case message.FieldMaskDB:
			c.DBID = updates.DbId
			c.DBName = updates.DbName
		case message.FieldMaskCollectionName:
			c.Name = updates.CollectionName
		case message.FieldMaskCollectionDescription:
			c.Description = updates.Description
		case message.FieldMaskCollectionConsistencyLevel:
			c.ConsistencyLevel = updates.ConsistencyLevel
		case message.FieldMaskCollectionProperties:
			c.Properties = updates.Properties
		case message.FieldMaskCollectionSchema:
			c.AutoID = updates.Schema.AutoID
			c.Fields = CloneFields(updates.Schema.Fields)
			c.EnableDynamicField = updates.Schema.EnableDynamicField
			c.EnableNamespace = updates.Schema.EnableNamespace
			c.Functions = UnmarshalFunctionModels(updates.Schema.Functions)
			c.StructArrayFields = UnmarshalStructArrayFieldModels(updates.Schema.StructArrayFields)
			c.SchemaVersion = updates.Schema.Version
			c.FileResourceIds = updates.Schema.GetFileResourceIds()
			c.ExternalSource = updates.Schema.ExternalSource
			c.ExternalSpec = updates.Schema.ExternalSpec
		case message.FieldMaskCollectionExternalSpec:
			// Defensive: only overwrite when the update carries a value.
			// Legacy WAL messages from before the atomic-tuple invariant may
			// arrive with one half empty; preserving the existing field in
			// that case avoids silently clearing a previously persisted
			// source or spec on replay.
			if v := updates.Schema.GetExternalSource(); v != "" {
				c.ExternalSource = v
			}
			if v := updates.Schema.GetExternalSpec(); v != "" {
				c.ExternalSpec = v
			}
		}
	}
}

func UnmarshalCollectionModel(coll *pb.CollectionInfo) *Collection {
	if coll == nil {
		return nil
	}

	// backward compatible for deprecated fields
	partitions := make([]*Partition, len(coll.PartitionIDs))
	for idx := range coll.PartitionIDs {
		partitions[idx] = &Partition{
			PartitionID:               coll.PartitionIDs[idx],
			PartitionName:             coll.PartitionNames[idx],
			PartitionCreatedTimestamp: coll.PartitionCreatedTimestamps[idx],
		}
	}
	shardInfos := UnmarshalShardInfos(coll.VirtualChannelNames, coll.PhysicalChannelNames, coll.ShardInfos)

	return &Collection{
		CollectionID:           coll.ID,
		DBID:                   coll.DbId,
		Name:                   coll.Schema.Name,
		DBName:                 coll.Schema.DbName,
		Description:            coll.Schema.Description,
		AutoID:                 coll.Schema.AutoID,
		Fields:                 CloneFields(coll.GetSchema().GetFields()),
		StructArrayFields:      UnmarshalStructArrayFieldModels(coll.GetSchema().GetStructArrayFields()),
		Partitions:             partitions,
		VirtualChannelNames:    coll.VirtualChannelNames,
		PhysicalChannelNames:   coll.PhysicalChannelNames,
		ShardsNum:              coll.ShardsNum,
		ConsistencyLevel:       coll.ConsistencyLevel,
		CreateTime:             coll.CreateTime,
		StartPositions:         coll.StartPositions,
		State:                  coll.State,
		Properties:             coll.Properties,
		EnableDynamicField:     coll.Schema.EnableDynamicField,
		EnableNamespace:        coll.Schema.EnableNamespace,
		UpdateTimestamp:        coll.UpdateTimestamp,
		SchemaVersion:          coll.Schema.Version,
		ShardInfos:             shardInfos,
		ShardModulus:           coll.ShardModulus,
		NextVChannelIndex:      coll.NextVchannelIndex,
		PublishedShardTopology: proto.CloneOf(coll.PublishedShardTopology),
		FileResourceIds:        coll.Schema.GetFileResourceIds(),
		ExternalSource:         coll.Schema.ExternalSource,
		ExternalSpec:           coll.Schema.ExternalSpec,
	}
}

// MarshalShardInfos preserves the collection's virtual channel order.
func (coll *Collection) MarshalShardInfos() []*pb.CollectionShardInfo {
	shardInfos := make([]*pb.CollectionShardInfo, len(coll.VirtualChannelNames))
	for idx, channelName := range coll.VirtualChannelNames {
		if shard, ok := coll.ShardInfos[channelName]; ok {
			shardInfos[idx] = &pb.CollectionShardInfo{
				LastTruncateTimeTick:  shard.LastTruncateTimeTick,
				State:                 shard.State,
				Residues:              slices.Clone(shard.Residues),
				PhysicalWriteVchannel: shard.PhysicalWriteVChannel,
				SplitTimeTick:         shard.SplitTimeTick,
			}
		} else {
			shardInfos[idx] = &pb.CollectionShardInfo{
				LastTruncateTimeTick: 0,
			}
		}
	}
	return shardInfos
}

// MarshalCollectionModel marshal only collection-related information.
// partitions, aliases and fields won't be marshaled. They should be written to newly path.
func MarshalCollectionModel(coll *Collection) *pb.CollectionInfo {
	return marshalCollectionModelWithConfig(coll, newDefaultConfig())
}

type config struct {
	withFields            bool
	withPartitions        bool
	withStructArrayFields bool
}

type Option func(c *config)

func newDefaultConfig() *config {
	return &config{withFields: false, withPartitions: false, withStructArrayFields: false}
}

func WithFields() Option {
	return func(c *config) {
		c.withFields = true
	}
}

func WithPartitions() Option {
	return func(c *config) {
		c.withPartitions = true
	}
}

func WithStructArrayFields() Option {
	return func(c *config) {
		c.withStructArrayFields = true
	}
}

func marshalCollectionModelWithConfig(coll *Collection, c *config) *pb.CollectionInfo {
	if coll == nil {
		return nil
	}

	collSchema := &schemapb.CollectionSchema{
		Name:               coll.Name,
		Description:        coll.Description,
		AutoID:             coll.AutoID,
		EnableDynamicField: coll.EnableDynamicField,
		EnableNamespace:    coll.EnableNamespace,
		DbName:             coll.DBName,
		Version:            coll.SchemaVersion,
		FileResourceIds:    coll.FileResourceIds,
		ExternalSource:     coll.ExternalSource,
		ExternalSpec:       coll.ExternalSpec,
	}

	if c.withFields {
		fields := CloneFields(coll.Fields)
		collSchema.Fields = fields
	}

	if c.withStructArrayFields {
		structArrayFields := MarshalStructArrayFieldModels(coll.StructArrayFields)
		collSchema.StructArrayFields = structArrayFields
	}

	shardInfos := coll.MarshalShardInfos()

	collectionPb := &pb.CollectionInfo{
		ID:                     coll.CollectionID,
		DbId:                   coll.DBID,
		Schema:                 collSchema,
		CreateTime:             coll.CreateTime,
		VirtualChannelNames:    coll.VirtualChannelNames,
		PhysicalChannelNames:   coll.PhysicalChannelNames,
		ShardsNum:              coll.ShardsNum,
		ConsistencyLevel:       coll.ConsistencyLevel,
		StartPositions:         coll.StartPositions,
		State:                  coll.State,
		Properties:             coll.Properties,
		UpdateTimestamp:        coll.UpdateTimestamp,
		ShardInfos:             shardInfos,
		ShardModulus:           coll.ShardModulus,
		NextVchannelIndex:      coll.NextVChannelIndex,
		PublishedShardTopology: proto.CloneOf(coll.PublishedShardTopology),
	}

	if c.withPartitions {
		for _, partition := range coll.Partitions {
			collectionPb.PartitionNames = append(collectionPb.PartitionNames, partition.PartitionName)
			collectionPb.PartitionIDs = append(collectionPb.PartitionIDs, partition.PartitionID)
			collectionPb.PartitionCreatedTimestamps = append(collectionPb.PartitionCreatedTimestamps, partition.PartitionCreatedTimestamp)
		}
	}

	return collectionPb
}

func MarshalCollectionModelWithOption(coll *Collection, opts ...Option) *pb.CollectionInfo {
	c := newDefaultConfig()
	for _, opt := range opts {
		opt(c)
	}
	return marshalCollectionModelWithConfig(coll, c)
}

func UnmarshalShardInfos(vchannels, pchannels []string, infos []*pb.CollectionShardInfo) map[string]*ShardInfo {
	shardInfos := make(map[string]*ShardInfo, len(vchannels))
	for idx, channelName := range vchannels {
		var info *pb.CollectionShardInfo
		if len(infos) > 0 {
			info = infos[idx]
		}
		shardInfos[channelName] = &ShardInfo{
			VChannelName:          channelName,
			PChannelName:          pchannels[idx],
			LastTruncateTimeTick:  info.GetLastTruncateTimeTick(),
			State:                 info.GetState(),
			Residues:              slices.Clone(info.GetResidues()),
			PhysicalWriteVChannel: info.GetPhysicalWriteVchannel(),
			SplitTimeTick:         info.GetSplitTimeTick(),
		}
	}

	return shardInfos
}
