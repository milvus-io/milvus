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

package util

import (
	"sort"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func structShapeRank(child *schemapb.FieldSchema) int {
	switch {
	case child.GetDataType() == schemapb.DataType_Array && typeutil.IsNativeListArrayField(child):
		return 0
	case child.GetDataType() == schemapb.DataType_Array:
		return 1
	default:
		return 2
	}
}

// StructShapeCandidates returns cloned sibling fields of st (excluding
// excludeFieldID) ordered by StructShapeProvider priority so a lazy reader can
// select the first physically present sibling without up-front manifest I/O.
func StructShapeCandidates(st *schemapb.StructArrayFieldSchema, excludeFieldID int64) []*schemapb.FieldSchema {
	var raw []*schemapb.FieldSchema
	for _, child := range st.GetFields() {
		if child.GetFieldID() == excludeFieldID {
			continue
		}
		raw = append(raw, child)
	}
	sort.Slice(raw, func(i, j int) bool {
		ri, rj := structShapeRank(raw[i]), structShapeRank(raw[j])
		if ri != rj {
			return ri < rj
		}
		return raw[i].GetFieldID() < raw[j].GetFieldID()
	})
	candidates := make([]*schemapb.FieldSchema, len(raw))
	for i, child := range raw {
		candidates[i] = proto.Clone(child).(*schemapb.FieldSchema)
	}
	return candidates
}

// StructShapeProvider picks the stored sibling that gives a partially stored
// struct its element counts and row validity: a selected sub-field that is
// stored needs no other sibling; otherwise a scalar Array (a native list
// before a legacy one) before an ArrayOfVector, whose payload is the most
// expensive to read, then the lowest field ID, as the sealed loader prefers.
// It returns nil when the segment stores no sub-field of the struct.
func StructShapeProvider(st *schemapb.StructArrayFieldSchema, existingFields map[int64]struct{}, selected map[int64]struct{}) *schemapb.FieldSchema {
	var provider *schemapb.FieldSchema
	for _, child := range st.GetFields() {
		if _, stored := existingFields[child.GetFieldID()]; !stored {
			continue
		}
		if _, isSelected := selected[child.GetFieldID()]; isSelected {
			return child
		}
		if provider == nil || structShapeRank(child) < structShapeRank(provider) ||
			(structShapeRank(child) == structShapeRank(provider) && child.GetFieldID() < provider.GetFieldID()) {
			provider = child
		}
	}
	return provider
}
