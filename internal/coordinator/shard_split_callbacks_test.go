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

package coordinator

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/datacoord"
	"github.com/milvus-io/milvus/internal/rootcoord"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestMixCoordPrepareShardSplitAckCallback(t *testing.T) {
	ctx := t.Context()
	rc := &rootcoord.Core{}
	dc := &datacoord.Server{}
	mc := &mixCoordImpl{
		rootcoordServer: rc,
		datacoordServer: dc,
	}

	raw := message.NewPrepareShardSplitMessageBuilderV2().
		WithHeader(&message.PrepareShardSplitMessageHeader{
			CollectionId:         42,
			SplitTaskId:          7,
			SourceVchannel:       "p0_42v0",
			TargetVchannels:      []string{"p1_42v1", "p2_42v2"},
			ShardModulus:         2,
			FirstTargetResidues:  []uint32{0},
			SecondTargetResidues: []uint32{1},
		}).
		WithBody(&message.PrepareShardSplitMessageBody{}).
		WithBroadcast([]string{"p0_42v0", "p1_42v1", "p2_42v2"}).
		MustBuildBroadcast()
	results := map[string]*message.AppendResult{
		"p0_42v0": {TimeTick: 100},
		"p1_42v1": {TimeTick: 101},
		"p2_42v2": {TimeTick: 102},
	}

	var order []string
	var rcErr, dcErr error
	rcPatch := mockey.Mock((*rootcoord.Core).PrepareShardSplitV2AckCallback).To(func(_ *rootcoord.Core, _ context.Context, _ message.BroadcastResultPrepareShardSplitMessageV2) error {
		order = append(order, "rootcoord")
		return rcErr
	}).Build()
	defer rcPatch.UnPatch()

	dcPatch := mockey.Mock((*datacoord.Server).ObserveShardSplitAck).To(func(_ *datacoord.Server, _ context.Context, _ message.BroadcastResultPrepareShardSplitMessageV2) error {
		order = append(order, "datacoord")
		return dcErr
	}).Build()
	defer dcPatch.UnPatch()

	registry.ResetRegistration()
	t.Cleanup(registry.ResetRegistration)
	RegisterWALCallbacks(mc)

	// Happy path invokes RootCoord then DataCoord in order.
	require.NoError(t, registry.CallMessageAckCallback(ctx, raw, results))
	require.Equal(t, []string{"rootcoord", "datacoord"}, order)

	// RootCoord error short-circuits before DataCoord.
	order = nil
	rcErr = errors.New("rootcoord failed")
	require.ErrorIs(t, registry.CallMessageAckCallback(ctx, raw, results), rcErr)
	require.Equal(t, []string{"rootcoord"}, order)

	// DataCoord error surfaces for broadcaster retry.
	order = nil
	rcErr = nil
	dcErr = errors.New("datacoord failed")
	require.ErrorIs(t, registry.CallMessageAckCallback(ctx, raw, results), dcErr)
	require.Equal(t, []string{"rootcoord", "datacoord"}, order)
}
