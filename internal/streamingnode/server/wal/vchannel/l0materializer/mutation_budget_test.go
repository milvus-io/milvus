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

package l0materializer

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
)

func TestSummaryMutationByteLimit(t *testing.T) {
	update := schemaLookupUpdate(100, 7)
	entry := messageutil.BuildTransformLogEntry(update, messageutil.TransformEntryOption{})
	wire, err := proto.Marshal(entry)
	require.NoError(t, err)
	size := uint64(len(wire))
	for _, tc := range []struct {
		name       string
		limit      uint64
		firstBatch int
	}{
		{"exact", 2 * size, 2},
		{"one byte short", 2*size - 1, 1},
		{"oversized entry", 1, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 90)
			m.vchannel = update.VChannel()
			m.materializeMaxRows = defaultMaterializeMaxRows
			m.materializeMaxBytes = tc.limit
			// Prime the idle fast path. A subsequent UPDATE must recheck capacity.
			observeBarrier(t, m, 95)
			require.Empty(t, *tasks)
			observeTransform(t, m, update)
			if tc.limit > size {
				require.Empty(t, *tasks)
			}
			observeTransform(t, m, schemaLookupUpdate(110, 7))
			require.Len(t, *tasks, 1)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.Len(t, *batches, 1)
			require.Len(t, (*batches)[0].Entries, tc.firstBatch)
			require.EqualValues(t, 90+10*tc.firstBatch, m.MaterializedTimeTick())
			// A partially consumed section can schedule a capacity probe. It must
			// not write a below-limit tail until backlog or explicit flush requests it.
			if len(*tasks) == 2 {
				require.NoError(t, (*tasks)[1].Execute(t.Context()))
			}
			if tc.limit > size {
				require.Len(t, *batches, 1)
			}
			require.False(t, m.HasPendingMaterializeTask())
			next := len(*tasks)
			m.RequestBacklogThrough(110)
			if next < len(*tasks) {
				require.NoError(t, (*tasks)[next].Execute(t.Context()))
			}
			if tc.firstBatch == 1 {
				require.Len(t, *batches, 2)
				require.Len(t, (*batches)[1].Entries, 1)
				require.EqualValues(t, 110, (*batches)[1].Entries[0].GetTimeTick())
			}
			require.EqualValues(t, 110, m.MaterializedTimeTick())
		})
	}
}

func TestSummaryMutationPKLimitPreservesTransaction(t *testing.T) {
	for _, limit := range []uint64{2, 3, 4} {
		t.Run(map[uint64]string{2: "oversized transaction", 3: "exact", 4: "room for delete"}[limit], func(t *testing.T) {
			m, tasks, batches := testMaterializer(t, 0)
			m.materializeMaxBytes = defaultMaterializeMaxBytes
			m.materializeMaxRows = limit
			// Three PKs in two blocks must count as three rows at one commit tick.
			txn := walTxn(t, updateForPartition("v1", 100, 7, 10, 1, 2), updateForPartition("v1", 110, 7, 10, 3))
			observeTransform(t, m, txn)
			observeTransform(t, m, walDelete(310))
			require.Len(t, *tasks, 1, "PK limit triggers capacity materialization")
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.Len(t, *batches, 1)
			first := (*batches)[0].Entries[0]
			require.EqualValues(t, 300, first.GetTimeTick())
			require.Len(t, first.GetUpdate().GetBlocks(), 2)
			if limit < 4 {
				require.EqualValues(t, 300, m.MaterializedTimeTick())
				require.Len(t, (*batches)[0].Entries, 1)
				require.Len(t, *tasks, 1, "below-limit delete tail waits for backlog or flush")
				m.RequestBacklogThrough(310)
				require.Len(t, *tasks, 2)
				require.NoError(t, (*tasks)[1].Execute(t.Context()))
			} else {
				require.Len(t, (*batches)[0].Entries, 2)
			}
			last := (*batches)[len(*batches)-1].Entries
			require.NotNil(t, last[len(last)-1].GetDelete())
			require.EqualValues(t, 310, m.MaterializedTimeTick())
		})
	}
}
