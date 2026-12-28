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

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/messageack"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/moduleapi"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility"
	"github.com/milvus-io/milvus/pkg/v3/util/nodescheduler"
)

func TestFlushBarrierL0Materialization(t *testing.T) {
	v1, tasks, batches := testWALMaterializer(t, 0, 1)
	v2 := NewWALMaterializer(WALConfig{VChannel: "v2", MaterializeMaxBytes: 1, Runtime: v1.runtime, Materializer: v1.writer})
	b := &moduleapi.FlushBarrier{}
	v1.runtime.FlushBarrier = b
	v2.runtime.FlushBarrier = b
	b.BlockAfter("v1", 1, 100)
	tracker := messageack.NewTracker(utility.WALCheckpoint{}, nil, nil)
	walObserve(v1, tracker, walDeleteOn("v1", 100))
	require.NoError(t, (*tasks)[0].Execute(t.Context()))
	walObserve(v1, tracker, walDeleteOn("v1", 110))
	walObserve(v2, tracker, walDeleteOn("v2", 120))
	require.ErrorIs(t, (*tasks)[1].Execute(t.Context()), nodescheduler.ErrDelay)
	require.NoError(t, (*tasks)[2].Execute(t.Context()))
	require.EqualValues(t, 100, v1.MaterializedTimeTick())
	require.EqualValues(t, 120, v2.MaterializedTimeTick())
	b.Release("v1", 1)
	require.NoError(t, (*tasks)[1].Execute(t.Context()))
	require.EqualValues(t, 110, v1.MaterializedTimeTick())
	b.BlockPChannelAfter(2, 130)
	walObserve(v1, tracker, walDeleteOn("v1", 140))
	walObserve(v2, tracker, walDeleteOn("v2", 150))
	require.ErrorIs(t, (*tasks)[3].Execute(t.Context()), nodescheduler.ErrDelay)
	require.ErrorIs(t, (*tasks)[4].Execute(t.Context()), nodescheduler.ErrDelay)
	require.Len(t, *batches, 3)
	b.ReleasePChannel(2)
	require.NoError(t, (*tasks)[3].Execute(t.Context()))
	require.NoError(t, (*tasks)[4].Execute(t.Context()))
	require.EqualValues(t, 140, v1.MaterializedTimeTick())
	require.EqualValues(t, 150, v2.MaterializedTimeTick())
}
