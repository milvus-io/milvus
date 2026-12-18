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

package meta

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

func TestPKLookupWritePolicy(t *testing.T) {
	key := &Params.DataCoordCfg.SegmentPKReadyPolicy
	old := key.GetValue()
	t.Cleanup(func() { require.NoError(t, Params.Save(key.Key, old)) })
	pk := &schemapb.FieldSchema{FieldID: 100, IsPrimaryKey: true, DataType: schemapb.DataType_Int64}
	coll := &CollectionInfo{Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{pk}}}
	seg := &SegmentInfo{SegmentInfo: &datapb.SegmentInfo{ID: 3, Level: datapb.SegmentLevel_L1, NumOfRows: 1}}
	policy := NewPKLookupPolicy(coll)
	require.False(t, NeedsFlushSort(coll, seg.Level))
	require.True(t, policy.Builds(seg))
	seg.IsInvisible = true
	require.False(t, policy.Builds(seg), "finish an existing invisible flush by sorting")
	seg.CreatedByCompaction = true
	seg.CompactionFrom = []int64{1, 2}
	require.True(t, policy.Builds(seg), "staged mix output")
	seg.IsSorted = true
	require.False(t, policy.Builds(seg))
	require.NoError(t, Params.Save(key.Key, "pk_indexed"))
	require.True(t, NewPKLookupPolicy(coll).Builds(seg))
	require.NoError(t, Params.Save(key.Key, "sorted"))
	require.True(t, NeedsFlushSort(coll, seg.Level))
	seg.IsSorted = false
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	require.NoError(t, Params.Save(key.Key, "auto"))
	coll.Schema.EnableNamespace = true
	require.True(t, NeedsFlushSort(coll, seg.Level))
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	require.False(t, NeedsFlushSort(coll, datapb.SegmentLevel_L0))
	require.NoError(t, Params.Save(key.Key, "pk_indexed"))
	require.True(t, NeedsFlushSort(coll, seg.Level))
	require.False(t, NewPKLookupPolicy(coll).Builds(seg))
	readiness := NewEmptyTestMeta().PrepareReadiness(coll)
	require.False(t, readiness.PKLookupReady(seg))
	seg.IsSortedByNamespace = true
	require.True(t, readiness.PKLookupReady(seg))
}
