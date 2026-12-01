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

package view

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestMixViewPlanRowCaps(t *testing.T) {
	label := &CompactionGroupLabel{CollectionID: 1}
	input := &SegmentView{ID: 1, Label: label, NumOfRows: 201, InsertBytes: 10, SegmentSize: 10, ResidualSize: 10}
	mix := MixView{
		RewriteInputs:   RewriteInputs{Group: label, Schema: &schemapb.CollectionSchema{}, ExpectedSize: 1000, Segments: []*SegmentView{input}},
		RewriteRequired: map[int64]struct{}{1: {}},
		MaxSegmentRows:  100,
	}
	plans, err := mix.Plan()
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.EqualValues(t, 100, plans[0].GetMaxSegmentRows())
	require.EqualValues(t, 3, plans[0].GetOutputSegmentCountHint())

	mix.MaxSegmentRows = 0
	plans, err = mix.Plan()
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.Zero(t, plans[0].GetMaxSegmentRows())
	require.EqualValues(t, 1, plans[0].GetOutputSegmentCountHint())

	// An explicit OPTIMIZE target retains force-merge byte sizing.
	mix.MaxSegmentRows = 100
	mix.OptimizeSize = 2000
	mix.OptimizeInputs = mix.Segments
	plans, err = mix.Plan()
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.Zero(t, plans[0].GetMaxSegmentRows())
	require.EqualValues(t, 1, plans[0].GetOutputSegmentCountHint())
}

func TestMixViewPlanFragmentRowCap(t *testing.T) {
	label := &CompactionGroupLabel{CollectionID: 1}
	inputs := []*SegmentView{
		{ID: 1, Label: label, NumOfRows: 20, SegmentSize: 200, ResidualSize: 100},
		{ID: 2, Label: label, NumOfRows: 20, SegmentSize: 200, ResidualSize: 100},
	}
	mix := &MixView{
		RewriteInputs: RewriteInputs{Group: label, Schema: &schemapb.CollectionSchema{}, ExpectedSize: 1000, Segments: inputs},
		SizeInputs:    inputs, SizeExpected: 1000, MaxSegmentRows: 100,
	}
	plans, err := mix.Plan()
	require.NoError(t, err)
	require.Len(t, plans, 1)
	require.EqualValues(t, 250, plans[0].GetMaxSize())
	require.EqualValues(t, 25, plans[0].GetMaxSegmentRows())
	require.EqualValues(t, 2, plans[0].GetOutputSegmentCountHint())
}
