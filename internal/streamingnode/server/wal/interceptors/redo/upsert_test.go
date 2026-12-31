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

package redo

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/interceptors/shard/shards"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

type upsertReadyShard struct {
	shards.ShardManager
	keys []shards.PartitionUniqueKey
}

func (s *upsertReadyShard) WaitUntilGrowingSegmentReady(key shards.PartitionUniqueKey, _ string) (<-chan struct{}, error) {
	s.keys = append(s.keys, key)
	ready := make(chan struct{})
	close(ready)
	return ready, nil
}

func TestUpsertWaitsForTargetPartition(t *testing.T) {
	s := &upsertReadyShard{}
	r := &redoAppendInterceptor{shardManager: s, writerDone: make(chan struct{})}
	msg := message.NewUpsertMessageBuilderV2().WithVChannel("p_10v0").
		WithHeader(&message.UpsertMessageHeader{CollectionId: 10, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 20}}}).
		WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
	require.NoError(t, r.waitUntilGrowingSegmentReady(context.Background(), msg))
	require.Equal(t, shards.PartitionUniqueKey{CollectionID: 10, PartitionID: 20}, s.keys[0])
}

func TestInsertV2WaitsForEveryTargetPartition(t *testing.T) {
	s := &upsertReadyShard{}
	r := &redoAppendInterceptor{shardManager: s, writerDone: make(chan struct{})}
	msg := message.NewInsertMessageBuilderV2().WithVChannel("p_10v0").
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10, Partitions: []*message.PartitionSegmentAssignment{{PartitionId: 20}, {PartitionId: 30}}}).
		WithBody(&message.InsertMessageBody{}).MustBuildMutable()
	require.NoError(t, r.waitUntilGrowingSegmentReady(t.Context(), msg))
	require.Equal(t, []shards.PartitionUniqueKey{{CollectionID: 10, PartitionID: 20}, {CollectionID: 10, PartitionID: 30}}, s.keys)
}

// Blocking readiness must release outer idempotency admission for every target,
// and propagate a failed admission reacquisition before starting the append.
func TestRowWriteWaitReleasesAdmissionForEveryPartition(t *testing.T) {
	for _, upsert := range []bool{false, true} {
		for _, failSecondWait := range []bool{false, true} {
			t.Run(fmt.Sprintf("upsert=%t/fail_second_wait=%t", upsert, failSecondWait), func(t *testing.T) {
				ready := []chan struct{}{make(chan struct{}), make(chan struct{})}
				s := &blockingReadyShard{ready: ready}
				r := &redoAppendInterceptor{shardManager: s, writerDone: make(chan struct{})}
				partitions := []*message.PartitionSegmentAssignment{{PartitionId: 20}, {PartitionId: 30}}
				var msg message.MutableMessage
				if upsert {
					msg = message.NewUpsertMessageBuilderV2().WithVChannel("p_10v0").WithHeader(&message.UpsertMessageHeader{CollectionId: 10, Partitions: partitions}).WithBody(&message.UpsertMessageBody{}).MustBuildMutable()
				} else {
					msg = message.NewInsertMessageBuilderV2().WithVChannel("p_10v0").WithHeader(&message.InsertMessageHeaderV2{CollectionId: 10, Partitions: partitions}).WithBody(&message.InsertMessageBody{}).MustBuildMutable()
				}
				waits := 0
				ctx := interceptors.WithAppendWait(t.Context(), func(wait func() error) error {
					close(ready[waits])
					waits++
					require.NoError(t, wait())
					if failSecondWait && waits == 2 {
						return context.Canceled
					}
					return nil
				})
				appended := false
				_, err := r.DoAppend(ctx, msg, func(context.Context, message.MutableMessage) (message.MessageID, error) {
					appended = true
					return nil, nil
				})
				if failSecondWait {
					require.ErrorIs(t, err, context.Canceled)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, !failSecondWait, appended)
				require.Equal(t, 2, waits)
				require.Equal(t, []shards.PartitionUniqueKey{{CollectionID: 10, PartitionID: 20}, {CollectionID: 10, PartitionID: 30}}, s.keys)
			})
		}
	}
}

type blockingReadyShard struct {
	shards.ShardManager
	ready []chan struct{}
	keys  []shards.PartitionUniqueKey
}

func (s *blockingReadyShard) WaitUntilGrowingSegmentReady(key shards.PartitionUniqueKey, _ string) (<-chan struct{}, error) {
	ready := s.ready[len(s.keys)]
	s.keys = append(s.keys, key)
	return ready, nil
}
