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

package metacache

import "github.com/milvus-io/milvus-proto/go-api/v3/schemapb"

const (
	collectionBaseBytes      int64 = 256
	schemaBaseBytes          int64 = 512
	schemaFieldBaseBytes     int64 = 260
	schemaStructBaseBytes    int64 = 128
	schemaParamPairBytes     int64 = 48
	schemaFunctionBytes      int64 = 256
	kvPairBytes              int64 = 64
	stringHeaderBytes        int64 = 16
	partitionSingleFastBytes int64 = 128
	partitionMultiBaseBytes  int64 = 256
	partitionEntryBytes      int64 = 128
	partitionIndexNameBytes  int64 = 32
)

// estimateCollectionBytes estimates the live Go heap footprint of a CollectionInfo
// without using reflection. It is computed once at write-back time and cached on
// the shard node.
func estimateCollectionBytes(info *CollectionInfo) int64 {
	if info == nil {
		return 0
	}
	bytes := collectionBaseBytes
	bytes += int64(len(info.DBName)) + int64(len(info.QueryMode))
	for _, vc := range info.VChannels {
		bytes += stringHeaderBytes + int64(len(vc))
	}
	for _, pc := range info.PChannels {
		bytes += stringHeaderBytes + int64(len(pc))
	}
	for _, alias := range info.Aliases {
		bytes += stringHeaderBytes + int64(len(alias))
	}
	for _, kv := range info.Properties {
		bytes += kvPairBytes
		if kv != nil {
			bytes += int64(len(kv.GetKey())) + int64(len(kv.GetValue()))
		}
	}
	bytes += estimateSchemaBytes(info.Schema)
	return bytes
}

func estimateSchemaBytes(schema *SchemaInfo) int64 {
	if schema == nil || schema.CollectionSchema == nil {
		return 0
	}
	bytes := schemaBaseBytes
	bytes += int64(len(schema.GetName())) + int64(len(schema.GetDescription())) + int64(len(schema.GetDbName()))
	for _, field := range schema.GetFields() {
		bytes += estimateFieldBytes(field)
	}
	for _, sf := range schema.GetStructArrayFields() {
		if sf == nil {
			continue
		}
		bytes += schemaStructBaseBytes + int64(len(sf.GetName()))
		for _, sub := range sf.GetFields() {
			bytes += estimateFieldBytes(sub)
		}
	}
	bytes += int64(len(schema.GetFunctions())) * schemaFunctionBytes
	for _, kv := range schema.GetProperties() {
		bytes += kvPairBytes
		if kv != nil {
			bytes += int64(len(kv.GetKey())) + int64(len(kv.GetValue()))
		}
	}
	return bytes
}

func estimateFieldBytes(field *schemapb.FieldSchema) int64 {
	if field == nil {
		return 0
	}
	bytes := schemaFieldBaseBytes + int64(len(field.GetName()))
	bytes += int64(len(field.GetTypeParams())+len(field.GetIndexParams())) * schemaParamPairBytes
	return bytes
}

// estimatePartitionsBytes estimates the live Go heap footprint of a PartitionInfos
// without using reflection.
func estimatePartitionsBytes(p *PartitionInfos) int64 {
	if p == nil {
		return 0
	}
	n := len(p.PartitionInfos)
	if n <= 1 && len(p.IndexedPartitionNames) == 0 {
		if n == 1 {
			return partitionSingleFastBytes + int64(len(p.PartitionInfos[0].Name))
		}
		return partitionSingleFastBytes
	}
	bytes := partitionMultiBaseBytes + int64(n)*partitionEntryBytes
	for i := range p.PartitionInfos {
		bytes += int64(len(p.PartitionInfos[i].Name))
	}
	if len(p.IndexedPartitionNames) > 0 {
		bytes += int64(len(p.IndexedPartitionNames)) * partitionIndexNameBytes
		for _, name := range p.IndexedPartitionNames {
			bytes += int64(len(name))
		}
	}
	return bytes
}
