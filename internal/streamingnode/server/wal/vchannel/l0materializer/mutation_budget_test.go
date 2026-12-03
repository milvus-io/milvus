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
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message/messageutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestWALMaterializerMutationCharges(t *testing.T) {
	for name, msg := range map[string]message.ImmutableMessage{
		"int64": walDelete(100), "varcharUpsert": walUpsert(100),
		"txn":    walTxn(t, walDelete(100), walUpsert(110)),
		"update": schemaLookupUpdate(120, 7),
	} {
		t.Run(name, func(t *testing.T) {
			pending, task, err := mutationBytes(t.Context(), msg)
			require.NoError(t, err)
			entry, err := messageutil.ReadTransformLogEntry(t.Context(), msg, messageutil.TransformEntryOption{})
			require.NoError(t, err)
			var wantPending, wantTask uint64
			for _, d := range entry.GetDelete().GetBlocks() {
				keys := d.GetPrimaryKeys()
				row := deltacodec.Row{PrimaryKeys: keys, Operation: deltacodec.Delete}
				wantPending += uint64(proto.Size(keys) + 8*messageutil.PrimaryKeyCount(keys))
				wantTask += uint64(proto.Size(keys)) + uint64(row.MemorySize())
			}
			if name == "update" {
				typed, err := message.AsImmutableUpdateMessageV2(msg)
				require.NoError(t, err)
				body, err := typed.Body(t.Context())
				require.NoError(t, err)
				b := entry.GetUpdate().GetBlocks()[0]
				row := deltacodec.Row{PrimaryKeys: b.GetPrimaryKeys(), Assignments: b.GetAssignments(), Operation: deltacodec.Update}
				wantTask = uint64(proto.Size(body)) + uint64(row.MemorySize())
				wantPending = wantTask
			}
			require.Equal(t, wantPending, pending)
			require.Equal(t, wantTask, task)
			require.Positive(t, wantTask)
			t.Logf("trigger=%d task=%d", pending, task)
		})
	}
}

func TestWALMaterializerTaskBudgetBoundaryAndTail(t *testing.T) {
	p := paramtable.Get()
	key := p.StreamingCfg.FlushL0MaxTaskBytes.Key
	t.Cleanup(func() { p.Reset(key) })
	pending, task, err := mutationBytes(t.Context(), walDelete(100))
	require.NoError(t, err)
	require.Greater(t, task, pending*3)
	for _, c := range []struct {
		name  string
		limit uint64
		n     int
	}{{"equal", 2 * task, 2}, {"oneByteShort", 2*task - 1, 1}, {"oversize", 1, 1}} {
		t.Run(c.name, func(t *testing.T) {
			require.NoError(t, p.Save(key, strconv.FormatUint(c.limit, 10)))
			m, tasks, batches := testWALMaterializer(t, 0, 3*pending)
			tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
			walObserve(m, tr, walDelete(100))
			walObserve(m, tr, walDelete(110))
			require.Empty(t, *tasks)
			require.Equal(t, 2*pending, m.pendingBytes)
			walObserve(m, tr, walDelete(120))
			require.Len(t, *tasks, 1)
			require.Equal(t, uint64(3-c.n)*pending, m.pendingBytes)
			require.NoError(t, (*tasks)[0].Execute(t.Context()))
			require.Len(t, (*batches)[0].Entries, c.n)
			require.Len(t, *tasks, 1)
			require.Equal(t, uint64(90+10*c.n), m.MaterializedTimeTick())
			walObserve(m, tr, walFlush(130))
			for i := 1; i < len(*tasks); i++ {
				require.NoError(t, (*tasks)[i].Execute(t.Context()))
			}
			require.Zero(t, m.pendingBytes)
			require.Empty(t, m.pending)
			require.EqualValues(t, 130, m.MaterializedTimeTick())
			require.EqualValues(t, 130, tr.CompletedPoint().TimeTick)
		})
	}
}
