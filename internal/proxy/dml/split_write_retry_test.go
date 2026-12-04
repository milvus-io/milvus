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

package dml

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestSplitWriteRetriesOnlyRejectedPhysicalTransactions(t *testing.T) {
	var msgs []message.MutableMessage
	for _, ch := range []string{"s", "s", "u"} {
		msgs = append(msgs, message.NewInsertMessageBuilderV2().WithHeader(&message.InsertMessageHeaderV2{}).WithBody(&messagespb.InsertMessageBody{}).WithVChannel(ch).MustBuildMutable())
	}
	r := &splitWriteRows{}
	require.True(t, r.include("s", 0))
	require.True(t, r.include("u", 1))
	require.True(t, r.include("s", 2))
	for _, failure := range []error{status.NewRoutingStale("tag"), status.NewShardFenced("source")} {
		resp := types.AppendResponses{Responses: []types.AppendResponse{{Error: failure}, {Error: failure}, {}}}
		rejected, err := splitRejections(msgs, resp)
		require.NoError(t, err)
		require.Equal(t, map[string]bool{"s": true}, rejected)
	}
	r.retry(map[string]bool{"s": true})
	require.True(t, r.include("t1", 0))
	require.False(t, r.include("u", 1))
	require.True(t, r.include("t2", 2))
	r.retry(map[string]bool{"t2": true})
	require.False(t, r.include("child-of-t1", 0))
	require.True(t, r.include("child-of-t2", 2))
	require.True(t, ((*splitWriteRows)(nil)).include("other", 1))
	ambiguous := errors.New("transport disconnected")
	for _, test := range []struct {
		response []types.AppendResponse
		want     error
	}{
		{[]types.AppendResponse{{Error: status.NewShardFenced("source")}, {Error: status.NewShardFenced("source")}, {Error: ambiguous}}, ambiguous},
		{[]types.AppendResponse{{Error: status.NewRoutingStale("source")}, {}, {}}, merr.ErrServiceWriteOutcomeUnknown},
	} {
		rejected, err := splitRejections(msgs, types.AppendResponses{Responses: test.response})
		require.Empty(t, rejected)
		require.ErrorIs(t, err, test.want)
	}
	_, err := splitRejections(msgs, types.AppendResponses{})
	require.Error(t, err)
	rejected, err := splitRejections(msgs, types.NewAppendResponseN(3))
	require.NoError(t, err)
	require.Empty(t, rejected)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = refreshSplitRoute(ctx, nil, 9, 20)
	require.ErrorIs(t, err, context.Canceled)
	cache := NewMockCache(t)
	info := &collectionInfo{CollID: 9, VChannels: []string{"t1", "t2"}}
	cache.EXPECT().RemoveCollectionsByID(mock.Anything, int64(9)).Return(nil).Once()
	cache.EXPECT().GetCollectionInfo(mock.Anything, "", "", int64(9)).Return(info, nil).Once()
	got, err := refreshSplitRoute(t.Context(), cache, 9, 0)
	require.NoError(t, err)
	require.Same(t, info, got)
}
