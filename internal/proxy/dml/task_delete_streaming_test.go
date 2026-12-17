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
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func testDeleteMutableMsg(vchannel string) message.MutableMessage {
	return message.NewDeleteMessageBuilderV1().
		WithVChannel(vchannel).
		WithHeader(&message.DeleteMessageHeader{CollectionId: 1, Rows: 1}).
		WithBody(&msgpb.DeleteRequest{}).
		MustBuildMutable()
}

func TestUnwrapStreamingDeleteError(t *testing.T) {
	msgs := []message.MutableMessage{testDeleteMutableMsg("v0"), testDeleteMutableMsg("v1")}

	t.Run("all vchannels ignored returns nil and MaxTimeTick is 0", func(t *testing.T) {
		ignored := errors.Mark(status.NewIgnoreOperation("no matching pks"), errors.New("ignored sentinel"))
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: ignored},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		require.NoError(t, unwrapStreamingDeleteError(resp, msgs))
		assert.Equal(t, uint64(0), resp.MaxTimeTick())
	})

	t.Run("mixed success and ignored returns nil and keeps MaxTimeTick", func(t *testing.T) {
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{AppendResult: &types.AppendResult{TimeTick: 200}},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		require.NoError(t, unwrapStreamingDeleteError(resp, msgs))
		assert.Equal(t, uint64(200), resp.MaxTimeTick())
	})

	t.Run("mixed ignored and unknown outcome preserves exact vchannel index", func(t *testing.T) {
		unknownErr := status.MarkAppendOutcomeUnknown(errors.New("timeout"))
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: status.NewIgnoreOperation("no matching pks")},
				{Error: unknownErr},
			},
		}
		err := unwrapStreamingDeleteError(resp, msgs)
		require.Error(t, err)
		assert.ErrorIs(t, err, merr.ErrServiceWriteOutcomeUnknown)
		assert.Contains(t, err.Error(), "vchannel=v1")
	})

	t.Run("mixed unrecoverable error and ignored surfaces unrecoverable error", func(t *testing.T) {
		unrec := status.NewUnrecoverableError("txn single-partition delete unsupported")
		resp := streaming.AppendResponses{
			Responses: []streaming.AppendResponse{
				{Error: unrec},
				{Error: status.NewIgnoreOperation("no matching pks")},
			},
		}
		err := unwrapStreamingDeleteError(resp, msgs)
		require.Error(t, err)
		assert.True(t, status.AsStreamingError(err).IsUnrecoverable())
	})
}
