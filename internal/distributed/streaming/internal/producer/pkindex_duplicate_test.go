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

package producer

import (
	"io"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/distributed/streaming/internal/errs"
	"github.com/milvus-io/milvus/internal/mocks/streamingnode/client/handler/mock_producer"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func producerPlainInsertV2() message.MutableMessage {
	return message.NewInsertMessageBuilderV2().
		WithVChannel("test-v").
		WithHeader(&message.InsertMessageHeaderV2{CollectionId: 1}).
		WithBody(&message.InsertMessageBody{Rows: &message.InsertRows{}}).
		MustBuildMutable()
}

func TestInsertPrimaryKeyDuplicateFirstAttemptStopsWithoutUnknown(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	dupErr := status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel test-v: 1 conflicting row(s), first at batch offset 0")
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, dupErr).Once()

	_, err := casTestProducer(t, p).produceInternal(t.Context(), producerPlainInsertV2())
	require.True(t, errors.Is(err, errs.ErrUnrecoverable))
	require.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	require.False(t, status.IsAppendOutcomeUnknown(err), "attempt-1 duplicate is a definite rejection, not an unknown outcome")
}

func TestInsertPrimaryKeyDuplicateAfterUncertainAttemptPromotesToUnknown(t *testing.T) {
	for _, firstErr := range []error{
		io.ErrUnexpectedEOF,
		status.NewInner("stream broken after send"),
		status.NewUnknownError("ack lost"),
	} {
		t.Run(firstErr.Error(), func(t *testing.T) {
			p := mock_producer.NewMockProducer(t)
			dupErr := status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel test-v: 1 conflicting row(s), first at batch offset 0")
			first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, firstErr).Once()
			p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, dupErr).Once().NotBefore(first)

			_, err := casTestProducer(t, p).produceInternal(t.Context(), producerPlainInsertV2())
			require.True(t, errors.Is(err, errs.ErrUnrecoverable))
			require.True(t, status.IsAppendOutcomeUnknown(err),
				"PRIMARY_KEY_DUPLICATE after an uncertain attempt must promote to AppendOutcomeUnknown")
			require.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
		})
	}
}

func TestInsertPrimaryKeyDuplicateAfterNotSubmittedAttemptPreservesDuplicate(t *testing.T) {
	p := mock_producer.NewMockProducer(t)
	notSubmitted := status.MarkAppendNotSubmitted(status.NewChannelNotExist("test"))
	dupErr := status.NewPrimaryKeyDuplicate("duplicate primary key on vchannel test-v: 1 conflicting row(s), first at batch offset 0")
	first := p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, notSubmitted).Once()
	p.EXPECT().Append(mock.Anything, mock.Anything).Return(nil, dupErr).Once().NotBefore(first)

	_, err := casTestProducer(t, p).produceInternal(t.Context(), producerPlainInsertV2())
	require.True(t, errors.Is(err, errs.ErrUnrecoverable))
	require.True(t, status.AsStreamingError(err).IsPrimaryKeyDuplicate())
	require.False(t, status.IsAppendOutcomeUnknown(err),
		"attempt-1 was definitively not submitted, so attempt-2 duplicate must stay definite")
}
