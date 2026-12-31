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

package querycoordv2

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	"github.com/milvus-io/milvus/internal/querycoordv2/meta"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRestoreDDLCallbacks(t *testing.T) {
	ctx := t.Context()
	store := metacache.NewMetaStore(nil)
	cb := &Server{metaView: store}
	callbacks := map[string]func() error{
		"AlterLoadConfig": func() error {
			raw := message.NewAlterLoadConfigMessageBuilderV2().WithHeader(&message.AlterLoadConfigMessageHeader{CollectionId: 100}).
				WithBody(&message.AlterLoadConfigMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.alterLoadConfigV2AckCallback(ctx, message.BroadcastResultAlterLoadConfigMessageV2{Message: message.MustAsBroadcastAlterLoadConfigMessageV2(raw)})
		},
		"DropLoadConfig": func() error {
			raw := message.NewDropLoadConfigMessageBuilderV2().WithHeader(&message.DropLoadConfigMessageHeader{CollectionId: 100}).
				WithBody(&message.DropLoadConfigMessageBody{}).WithBroadcast([]string{"replica_100v0"}).
				MustBuildBroadcast().OverwriteBroadcastHeader(7, message.NewExclusiveCollectionNameResourceKey("default", "target"))
			return cb.dropLoadConfigV2AckCallback(ctx, message.BroadcastResultDropLoadConfigMessageV2{Message: message.MustAsBroadcastDropLoadConfigMessageV2(raw)})
		},
	}
	for _, state := range []etcdpb.CollectionState{etcdpb.CollectionState_CollectionRestoring, etcdpb.CollectionState_CollectionRestoreFailed} {
		store.PutCollection(&metacache.CollectionInfo{ID: 100, State: state})
		before := testutil.ToFloat64(metrics.RestoreFailedDDLSkipped)
		for name, invoke := range callbacks {
			err := invoke()
			if state == etcdpb.CollectionState_CollectionRestoring {
				require.ErrorIs(t, err, merr.ErrServiceNotReady, name)
			} else {
				require.NoError(t, err, name)
			}
		}
		expected := before
		if state == etcdpb.CollectionState_CollectionRestoreFailed {
			expected += float64(len(callbacks))
		}
		require.Equal(t, expected, testutil.ToFloat64(metrics.RestoreFailedDDLSkipped))
	}
}

func TestStartBroadcastWithCollectionIDLock(t *testing.T) {
	srv := &Server{meta: &meta.Meta{CollectionManager: &meta.CollectionManager{}}}
	cur := &metacache.CollectionInfo{
		ID:           100,
		DatabaseName: "db",
		Schema:       &schemapb.CollectionSchema{Name: "coll"},
	}
	var lookupErr error
	pGet := mockey.Mock((*meta.CollectionManager).GetCollectionInfo).To(func(_ *meta.CollectionManager, _ typeutil.UniqueID) (*metacache.CollectionInfo, error) {
		if lookupErr != nil {
			return nil, lookupErr
		}
		return cur, nil
	}).Build()
	defer pGet.UnPatch()

	bc := mock_broadcaster.NewMockBroadcastAPI(t)
	bc.EXPECT().Close().Return().Times(3)
	var afterLock func()
	pStart := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		if afterLock != nil {
			afterLock()
		}
		return bc, nil
	}).Build()
	defer pStart.UnPatch()

	got, err := srv.startBroadcastWithCollectionIDLock(t.Context(), 100)
	require.NoError(t, err)
	got.Close()

	afterLock = func() {
		cur = &metacache.CollectionInfo{
			ID:           100,
			DatabaseName: "db",
			Schema:       &schemapb.CollectionSchema{Name: "renamed"},
		}
	}
	_, err = srv.startBroadcastWithCollectionIDLock(t.Context(), 100)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)

	afterLock = func() { lookupErr = merr.ErrCollectionNotFound }
	_, err = srv.startBroadcastWithCollectionIDLock(t.Context(), 100)
	require.ErrorIs(t, err, merr.ErrCollectionNotFound)
}
