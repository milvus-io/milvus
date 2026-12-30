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
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/flushcommon/syncmgr"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
)

func TestUpdateBoundaryPositions(t *testing.T) {
	m, tasks := newUpdateMaterializer(t, 0)
	require.EqualValues(t, 32<<20, m.materializeMaxBytes)
	require.EqualValues(t, 500000, m.materializeMaxRows)
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	m.materializer = NewSyncMaterializer(cm, allocator.NewLocalAllocator(1, 100), syncmgr.BrokerMetaWriter(nil, 1))
	called := 0
	pr := mockey.Mock((*syncmgr.SyncTask).Run).To(func(task *syncmgr.SyncTask, _ context.Context) error {
		called++
		require.EqualValues(t, 10, task.StartPosition().GetTimestamp())
		require.EqualValues(t, 6000, task.Checkpoint().GetTimestamp())
		for _, pos := range []*msgpb.MsgPosition{task.StartPosition(), task.Checkpoint()} {
			require.Equal(t, m.vchannel, pos.GetChannelName())
			require.Empty(t, pos.GetMsgID(), "Summary does not supply physical WAL positions")
		}
		return nil
	}).Build()
	defer pr.UnPatch()
	for i := uint64(1); i <= 600; i++ {
		observeTransform(t, m, schemaLookupUpdate(i*10, 7))
	}
	tr := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	observeFlush(t, m, tr, 6010)
	require.Len(t, *tasks, 1)
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	require.Equal(t, 1, called)
	require.EqualValues(t, 6010, m.MaterializedTimeTick())
	require.EqualValues(t, 6010, tr.CompletedPoint().TimeTick)
}
