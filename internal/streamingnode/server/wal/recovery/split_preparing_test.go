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

package recovery

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestValidateRecoveredViewMetaAllowsPreparingSplitStates(t *testing.T) {
	schema := &streamingpb.CollectionSchemaOfVChannel{
		Schema:             &schemapb.CollectionSchema{Name: "split"},
		State:              streamingpb.VChannelSchemaState_VCHANNEL_SCHEMA_STATE_NORMAL,
		CheckpointTimeTick: 10,
	}
	for _, state := range []streamingpb.VChannelState{
		streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_SOURCE_PREPARING,
		streamingpb.VChannelState_VCHANNEL_STATE_SPLIT_TARGET_PREPARING,
	} {
		metas := map[string]*streamingpb.VChannelMeta{
			"p0_10v0": {
				Vchannel:           "p0_10v0",
				State:              state,
				CheckpointTimeTick: 20,
				CollectionInfo: &streamingpb.CollectionInfoOfVChannel{
					CollectionId: 10,
					Schemas:      []*streamingpb.CollectionSchemaOfVChannel{schema},
					Partitions: []*streamingpb.PartitionInfoOfVChannel{
						{PartitionId: 1, State: streamingpb.PartitionState_PARTITION_STATE_NORMAL},
					},
				},
				Split: &streamingpb.VChannelSplitState{
					SplitTaskId:          7,
					SourceVchannel:       "p0_10v0",
					TargetVchannels:      []string{"p1_10v1", "p2_10v2"},
					ShardModulus:         2,
					FirstTargetResidues:  []uint32{0},
					SecondTargetResidues: []uint32{1},
				},
			},
		}
		require.NoError(t, validateRecoveredViewMeta(metas, nil, false), state.String())
	}
}
