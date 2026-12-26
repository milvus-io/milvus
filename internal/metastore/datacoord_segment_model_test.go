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
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestSegmentTypeClearsLegacyFieldLogicalSizes(t *testing.T) {
	fields := make(map[int64]*datapb.FieldLogicalSize, 32)
	for id := int64(100); id < 132; id++ {
		fields[id] = &datapb.FieldLogicalSize{
			PayloadBytes: uint64(id * 1024),
			ValidityBits: 10000,
		}
	}
	manifest := `{"base_path":"files/insert_log/100/1/1001","ver":1}`
	legacy := &datapb.SegmentInfo{
		ID:                        1001,
		CollectionID:              100,
		PartitionID:               1,
		NumOfRows:                 10000,
		State:                     commonpb.SegmentState_Flushed,
		StorageVersion:            3,
		ManifestPath:              manifest,
		FieldLogicalSizesManifest: manifest, //nolint:staticcheck
		Stats: &datapb.Statistics{
			InsertBinlogSize:  65536,
			InsertBinlogCount: 4,
			NullCounts:        map[int64]int64{100: 0, 101: 5},
			FieldLogicalSizes: &datapb.FieldLogicalSizes{ //nolint:staticcheck
				Version:  1,
				RowCount: 10000,
				Fields:   fields,
			},
		},
	}

	// Simulate legacy etcd bytes written before Plan B1.
	legacyBytes, err := proto.Marshal(legacy)
	require.NoError(t, err)

	// Unmarshal must strip deprecated FieldLogicalSizes & FieldLogicalSizesManifest
	// immediately and leave zero unknownFields on both SegmentInfo and Statistics.
	rawUnmarshaled, err := SegmentType.Unmarshal([]string{"100", "1", "1001"}, legacyBytes)
	require.NoError(t, err)
	unmarshaled, ok := rawUnmarshaled.(*datapb.SegmentInfo)
	require.True(t, ok)
	require.EqualValues(t, 1001, unmarshaled.GetID())
	require.EqualValues(t, 10000, unmarshaled.GetNumOfRows())
	require.Equal(t, manifest, unmarshaled.GetManifestPath())
	require.EqualValues(t, 65536, unmarshaled.GetStats().GetInsertBinlogSize())
	require.Equal(t, map[int64]int64{100: 0, 101: 5}, unmarshaled.GetStats().GetNullCounts())
	require.Nil(t, unmarshaled.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, unmarshaled.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	require.Empty(t, unmarshaled.ProtoReflect().GetUnknown())
	require.Empty(t, unmarshaled.GetStats().ProtoReflect().GetUnknown())

	// Marshal must also strip on a clone without mutating caller's input,
	// significantly shrinking the etcd payload, and re-unmarshaling leaves no residual.
	scrubbedBytes, err := SegmentType.Marshal(legacy)
	require.NoError(t, err)
	require.Less(t, len(scrubbedBytes), len(legacyBytes)/2)
	// Caller input must remain intact.
	require.NotNil(t, legacy.GetStats().GetFieldLogicalSizes())       //nolint:staticcheck
	require.Equal(t, manifest, legacy.GetFieldLogicalSizesManifest()) //nolint:staticcheck

	roundTripped := &datapb.SegmentInfo{}
	require.NoError(t, proto.Unmarshal(scrubbedBytes, roundTripped))
	require.EqualValues(t, 65536, roundTripped.GetStats().GetInsertBinlogSize())
	require.Equal(t, map[int64]int64{100: 0, 101: 5}, roundTripped.GetStats().GetNullCounts())
	require.Nil(t, roundTripped.GetStats().GetFieldLogicalSizes()) //nolint:staticcheck
	require.Empty(t, roundTripped.GetFieldLogicalSizesManifest())  //nolint:staticcheck
	require.Empty(t, roundTripped.ProtoReflect().GetUnknown())
	require.Empty(t, roundTripped.GetStats().ProtoReflect().GetUnknown())
}
