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

package streaming

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/mock_client"
	coordclient "github.com/milvus-io/milvus/internal/streamingcoord/client"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestBroadcastAckReturnsCoordinatorErrorToCaller(t *testing.T) {
	service := &mock_client.MockBroadcastService{}
	client := &mock_client.MockClient{}
	p := mockey.Mock((*mock_client.MockClient).Broadcast).Return(coordclient.BroadcastService(service)).Build()
	defer p.UnPatch()
	calls := 0
	ack := mockey.Mock((*mock_client.MockBroadcastService).Ack).To(func(context.Context, message.ImmutableMessage) error {
		calls++
		if calls == 1 {
			return merr.WrapErrServiceNotReadyMsg("CChannel order pending")
		}
		return nil
	}).Build()
	defer ack.UnPatch()
	b := broadcast{&walAccesserImpl{lifetime: typeutil.NewLifetime(), streamingCoordClient: client}}
	require.ErrorIs(t, b.Ack(t.Context(), nil), merr.ErrServiceNotReady)
	require.Equal(t, 1, calls)
	require.NoError(t, b.Ack(t.Context(), nil))
	require.Equal(t, 2, calls)
	b.lifetime.SetState(typeutil.LifetimeStateStopped)
	require.ErrorIs(t, b.Ack(t.Context(), nil), ErrWALAccesserClosed)
	require.Equal(t, 2, calls)
}
