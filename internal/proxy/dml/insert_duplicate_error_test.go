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
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestTranslateInsertAppendError(t *testing.T) {
	assert.NoError(t, translateInsertAppendError(nil))

	// Already-translated merr (e.g. ErrServiceWriteOutcomeUnknown) must never be remapped.
	unknownErr := merr.Wrapf(merr.ErrServiceWriteOutcomeUnknown, "vchannel=v1")
	assert.Same(t, unknownErr, translateInsertAppendError(unknownErr))

	// PrimaryKeyDuplicate -> ErrDuplicatePrimaryKey (113, InputError, non-retriable).
	dupErr := translateInsertAppendError(status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel v1: 1 conflicting row(s), first at batch offset 0"))
	require.ErrorIs(t, dupErr, merr.ErrDuplicatePrimaryKey)
	assert.Equal(t, int32(113), merr.Code(dupErr))
	assert.Equal(t, merr.InputError, merr.GetErrorType(dupErr))
	assert.False(t, merr.IsRetryableErr(dupErr))
	assert.Contains(t, dupErr.Error(), "vchannel v1")

	// InvalidArgument -> ErrParameterInvalid.
	invErr := translateInsertAppendError(status.NewInvalidArgument("invalid argument"))
	require.ErrorIs(t, invErr, merr.ErrParameterInvalid)
	assert.Equal(t, merr.InputError, merr.GetErrorType(invErr))
	assert.Contains(t, invErr.Error(), "invalid argument")

	// SchemaVersionMismatch -> ErrCollectionSchemaMismatch.
	schemaErr := translateInsertAppendError(status.NewSchemaVersionMismatch("mismatch"))
	require.ErrorIs(t, schemaErr, merr.ErrCollectionSchemaMismatch)
}

func TestInsertTaskExecuteMultiShardDuplicatePrecedence(t *testing.T) {
	runInsert := func(t *testing.T, shardErrs []error) *commonpb.Status {
		t.Helper()
		fakeWAL := newPartialUpdateCASTestWAL(t, 1)
		fakeWAL.appendHook = func(_ context.Context, msgs ...message.MutableMessage) streaming.AppendResponses {
			require.Len(t, msgs, len(shardErrs))
			resp := streaming.AppendResponses{}
			for i := range msgs {
				resp.Responses = append(resp.Responses, streaming.AppendResponse{Error: shardErrs[i]})
			}
			return resp
		}
		oldWAL := streaming.WAL()
		streaming.SetWALForTest(fakeWAL)
		t.Cleanup(func() { streaming.SetWALForTest(oldWAL) })

		patch := mockey.Mock(packInsertOrUpsertMessages).Return(newStreamingErrorTestMessages("insert-v1", "insert-v2"), nil).Build()
		defer patch.UnPatch()

		task := &InsertTask{
			ctx:       context.Background(),
			vChannels: []string{"insert-v1", "insert-v2"},
			insertMsg: &msgstream.InsertMsg{InsertRequest: &msgpb.InsertRequest{Base: &commonpb.MsgBase{}}},
			result:    &milvuspb.MutationResult{},
			schema:    &schemapb.CollectionSchema{},
		}
		require.NoError(t, task.Execute(context.Background()))
		return task.result.Status
	}

	t.Run("ErrServiceWriteOutcomeUnknown strictly beats PrimaryKeyDuplicate across shards", func(t *testing.T) {
		dupErr := status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel insert-v2: 1 conflicting row(s), first at batch offset 0")
		unknownFromLostAck := status.MarkAppendOutcomeUnknown(status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel insert-v1: 1 conflicting row(s), first at batch offset 0"))
		st := runInsert(t, []error{unknownFromLostAck, dupErr})
		require.ErrorIs(t, merr.Error(st), merr.ErrServiceWriteOutcomeUnknown)
		assert.Equal(t, merr.Code(merr.ErrServiceWriteOutcomeUnknown), st.GetCode())
		assert.False(t, st.GetRetriable())
	})

	t.Run("partial commit preserves ErrDuplicatePrimaryKey because it does not trigger client replay", func(t *testing.T) {
		dupErr := status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel insert-v2: 1 conflicting row(s), first at batch offset 0")
		st := runInsert(t, []error{nil, dupErr})
		require.ErrorIs(t, merr.Error(st), merr.ErrDuplicatePrimaryKey)
		assert.Equal(t, int32(113), st.GetCode())
		assert.Equal(t, "true", st.GetExtraInfo()[merr.InputErrorFlagKey])
		assert.False(t, st.GetRetriable())
	})

	t.Run("InvalidArgument translates to ErrParameterInvalid", func(t *testing.T) {
		invErr := status.NewInvalidArgument("invalid argument on vchannel insert-v1")
		st := runInsert(t, []error{invErr, invErr})
		require.ErrorIs(t, merr.Error(st), merr.ErrParameterInvalid)
		assert.Equal(t, "true", st.GetExtraInfo()[merr.InputErrorFlagKey])
		assert.False(t, st.GetRetriable())
	})
}
