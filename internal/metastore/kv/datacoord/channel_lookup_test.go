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
	"context"
	"fmt"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestChannelExists(t *testing.T) {
	for _, tc := range []struct {
		name    string
		value   string
		loadErr error
		exists  bool
		wantErr error
	}{
		{name: "active", value: metastore.ChannelFlagAdded, exists: true},
		{name: "removed", value: metastore.ChannelFlagRemoved},
		{name: "not found", loadErr: merr.WrapErrIoKeyNotFound("channel")},
		{name: "wrapped not found", loadErr: merr.Wrap(merr.WrapErrIoKeyNotFound("channel"), "load")},
		{name: "deadline", loadErr: context.DeadlineExceeded, wantErr: context.DeadlineExceeded},
		{name: "canceled", loadErr: context.Canceled, wantErr: context.Canceled},
		{name: "permission denied", loadErr: rpctypes.ErrPermissionDenied, wantErr: rpctypes.ErrPermissionDenied},
		{name: "unavailable", loadErr: merr.ErrServiceUnavailable, wantErr: merr.ErrServiceUnavailable},
		{name: "io failure", loadErr: merr.ErrIoFailed, wantErr: merr.ErrIoFailed},
		{name: "empty marker preserves legacy behavior"},
		{name: "unknown marker preserves legacy behavior", value: "unexpected"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			metakv := mocks.NewMetaKv(t)
			metakv.EXPECT().Load(ctx, "datacoord-meta/channel-removal/channel").Return(tc.value, tc.loadErr).Once()
			exists, err := metastore.ChannelExists(ctx, NewCatalog(metakv, "", ""), "channel")
			require.Equal(t, tc.exists, exists)
			if tc.wantErr == nil {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, tc.wantErr)
				require.Equal(t, merr.Code(tc.wantErr), merr.Code(err), "preserve the source error code")
				require.Contains(t, err.Error(), "channel")
			}
		})
	}
}

// TestChannelFlag_LegacyEncoding pins the flag's key and bare string value.
func TestChannelFlag_LegacyEncoding(t *testing.T) {
	ctx := context.Background()
	metakv := newCatalogCompactionTargetMemoryKV()
	catalog := NewCatalog(metakv, "", "")

	require.NoError(t, catalog.Update(ctx, metastore.MarkChannelAdded("ch-1")))
	stored, err := metakv.Load(ctx, "datacoord-meta/channel-removal/ch-1")
	require.NoError(t, err)
	require.Equal(t, "non-removed", stored)
	exists, err := metastore.ChannelExists(ctx, catalog, "ch-1")
	require.NoError(t, err)
	require.True(t, exists)

	require.NoError(t, catalog.Update(ctx, metastore.DropChannelFlag("ch-1")))
	_, err = metakv.Load(ctx, "datacoord-meta/channel-removal/ch-1")
	require.ErrorIs(t, err, merr.ErrIoKeyNotFound)
	exists, err = metastore.ChannelExists(ctx, catalog, "ch-1")
	require.NoError(t, err)
	require.False(t, exists)
}

func TestRemoveDroppedChannelFlags(t *testing.T) {
	t.Run("removes only removed flags", func(t *testing.T) {
		ctx := context.Background()
		metakv := newCatalogCompactionTargetMemoryKV()
		for channel, value := range map[string]string{
			"live_channel":     metastore.ChannelFlagAdded,
			"legacy_channel_1": metastore.ChannelFlagRemoved,
			"legacy_channel_2": metastore.ChannelFlagRemoved,
		} {
			require.NoError(t, metakv.Save(ctx, fmt.Sprintf("datacoord-meta/channel-removal/%v", channel), value))
		}
		catalog := NewCatalog(metakv, "", "")

		count, err := metastore.RemoveDroppedChannelFlags(ctx, catalog)
		require.NoError(t, err)
		assert.Equal(t, 2, count)
		// Only the "removed" flags go; the live channel keeps its flag.
		keys, _, err := metakv.LoadWithPrefix(ctx, ChannelRemovePrefix+"/")
		require.NoError(t, err)
		assert.Equal(t, []string{"datacoord-meta/channel-removal/live_channel"}, keys)

		count, err = metastore.RemoveDroppedChannelFlags(ctx, catalog)
		require.NoError(t, err)
		assert.Zero(t, count)
	})

	t.Run("walk fails", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).Return(errors.New("mock error"))
		_, err := metastore.RemoveDroppedChannelFlags(context.TODO(), NewCatalog(metakv, "root", ""))
		assert.Error(t, err)
	})

	t.Run("remove fails", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(128).Maybe()
		metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
			RunAndReturn(func(ctx context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
				return fn([]byte("root/"+prefix+"ch1"), []byte(metastore.ChannelFlagRemoved))
			})
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, []string{"datacoord-meta/channel-removal/ch1"}).
			Return(errors.New("mock error"))
		_, err := metastore.RemoveDroppedChannelFlags(context.TODO(), NewCatalog(metakv, "root", ""))
		assert.Error(t, err)
	})
}
