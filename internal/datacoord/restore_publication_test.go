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

package datacoord

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord/snapshot"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestRestoreAckCallbackPublishesIndexNotification(t *testing.T) {
	mockey.PatchConvey("new recipes are applied before notifying index work", t, func() {
		msg := message.NewRestoreSnapshotMessageBuilderV2().WithHeader(&message.RestoreSnapshotMessageHeader{CollectionId: 10}).WithBody(&message.RestoreSnapshotMessageBody{Collection: &message.CreateCollectionRequest{}}).WithBroadcast([]string{"target"}).MustBuildBroadcast()
		result := message.BroadcastResultRestoreSnapshotMessageV2{Message: message.MustAsBroadcastRestoreSnapshotMessageV2(msg)}
		callbacks := newDDLCallbacks(&Server{snapshotManager: newSnapshotManagerForRestoreTest(nil, nil, nil, nil, nil, nil, nil, nil, nil), notifyIndexChan: make(chan int64, 1)})
		apply := mockey.Mock((*snapshot.Manager).ApplyRestoreCollection).Return(merr.ErrServiceUnavailable).Build()
		require.ErrorIs(t, callbacks.RestoreSnapshotV2AckCallback(t.Context(), result), merr.ErrServiceUnavailable)
		require.Empty(t, callbacks.NotifyIndexChan)
		apply.Return(nil)
		require.NoError(t, callbacks.RestoreSnapshotV2AckCallback(t.Context(), result))
		require.NoError(t, callbacks.RestoreSnapshotV2AckCallback(t.Context(), result), "a full notification queue cannot hold the durable callback")
		require.EqualValues(t, 10, <-callbacks.NotifyIndexChan)
	})
}
