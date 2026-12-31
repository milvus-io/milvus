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

package dataview

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
)

func TestRewriteFrontierTransfer(t *testing.T) {
	s := &viewpb.DataViewOfShard{Vchannel: "c", GrowingTransformStartAfterTimetick: 250, CompactedTransformStartAfterTimetick: 100, Partitions: []*viewpb.DataViewOfPartition{{SegmentIds: []int64{1}, SegmentTransformStartAfterTimeticks: []uint64{250}}}}
	v := &viewpb.DataViewOfCollection{Shards: []*viewpb.DataViewOfShard{s}}
	require.NoError(t, advanceWithRewrites(v, nil, map[string]uint64{"c": 100}))
	require.EqualValues(t, 100, transformStart(s))
	frozen := proto.Clone(v).(*viewpb.DataViewOfCollection)
	s.Partitions[0].SegmentTransformStartAfterTimeticks[0] = 200
	require.NoError(t, advanceWithRewrites(v, nil, map[string]uint64{}))
	require.EqualValues(t, 200, transformStart(s))
	require.NoError(t, advanceTransformFrontiers(frozen, nil))
	require.EqualValues(t, 100, transformStart(frozen.Shards[0]))
	for _, bad := range []uint64{0, 150} {
		require.Error(t, advanceWithRewrites(v, nil, map[string]uint64{"c": bad}))
		require.EqualValues(t, 200, transformStart(s))
	}
}
