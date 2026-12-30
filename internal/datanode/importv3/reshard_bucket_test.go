// Licensed to the LF AI & Data foundation under one or more contributor
// license agreements. See the NOTICE file distributed with this work for
// additional information regarding copyright ownership. The ASF licenses this
// file to you under the Apache License, Version 2.0 (the "License"); you may not
// use this file except in compliance with the License. You may obtain a copy of
// the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package importv3

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
)

func TestBucketIndexRowLimits(t *testing.T) {
	index := func(target, maxRows int64, widths ...int64) []fragmentSize {
		var b bucket
		for _, width := range widths {
			b.indexRow(importv2.RowSize{Logical: width, Buffered: width}, target, maxRows)
		}
		return b.fragments
	}
	t.Run("no row limit cuts on bytes alone", func(t *testing.T) {
		require.Equal(t, []fragmentSize{{rows: 4, bytes: 40}, {rows: 1, bytes: 10}},
			index(40, 0, 10, 10, 10, 10, 10))
	})
	t.Run("narrow rows are cut on the row limit", func(t *testing.T) {
		require.Equal(t, []fragmentSize{{rows: 2, bytes: 20}, {rows: 2, bytes: 20}, {rows: 1, bytes: 10}},
			index(1<<30, 2, 10, 10, 10, 10, 10))
	})
	t.Run("the limit reached first cuts", func(t *testing.T) {
		// Wide rows reach the byte target before the row limit, narrow rows
		// reach the row limit first.
		require.Equal(t, []fragmentSize{{rows: 2, bytes: 80}, {rows: 3, bytes: 42}, {rows: 2, bytes: 2}},
			index(100, 3, 40, 40, 40, 1, 1, 1, 1))
	})
	t.Run("a row above the byte target is a fragment of its own", func(t *testing.T) {
		require.Equal(t, []fragmentSize{{rows: 1, bytes: 500}, {rows: 2, bytes: 2}},
			index(100, 2, 500, 1, 1))
	})
}

func TestBucketSeparatesLayoutFromArrayExpansion(t *testing.T) {
	var b bucket
	for range 2 {
		b.indexRow(importv2.RowSize{Logical: 100, Buffered: 1006}, 200, 0)
	}
	require.Equal(t, []fragmentSize{{rows: 2, bytes: 200, expansion: 1812}}, b.fragments)
}

// A reshard run of a row capped collection writes fragments of at most
// fragment_max_rows rows, also when the byte target is far away.
func TestReshardCutsFragmentsOnRowLimit(t *testing.T) {
	run := func(t *testing.T, maxRows int64) []int64 {
		initReshardPipelineParams(t)
		fix := newReshardPipelineFixture()
		plan := fix.plan([]*internalpb.ImportFile{fix.source(1)}, 64<<20)
		plan.FragmentMaxRows = maxRows
		req := fix.request(plan, 1)
		req.ReadBasisBytes = 64 << 20
		recorder := &reshardCallRecorder{}
		mockReshardBoundaries(t, map[int64]reshardReaderBuilder{
			1: staticReshardReader(&scriptReader{
				batches: []*storage.InsertData{fix.batch(1, 2, 3, 4, 5, 6, 7), fix.batch(8, 9, 10)},
				size:    100,
			}),
		}, recorder)
		require.NoError(t, executeReshardPlan(t.Context(), nil, req, plan, nil, nil, NewMetrics(1), nil, 0))
		require.Len(t, recorder.published, 1)
		rows := make([]int64, 0)
		for _, f := range recorder.published[0].GetFragments() {
			rows = append(rows, f.GetRows())
		}
		return rows
	}
	t.Run("row limit", func(t *testing.T) {
		require.Equal(t, []int64{3, 3, 3, 1}, run(t, 3))
	})
	t.Run("no row limit", func(t *testing.T) {
		require.Equal(t, []int64{10}, run(t, 0))
	})
}
