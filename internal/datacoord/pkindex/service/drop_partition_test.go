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

package service

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestCommitFlushDroppedPartitionsValidation(t *testing.T) {
	s, p, _ := newService()
	ctx := context.Background()
	p.AssignPChannel(pch, 1)

	// Seed an initial SST so a subsequent empty-SST drop flush keeps a live manifest with SSTs.
	resp, err := s.CommitFlush(ctx, flushReq(vch, 1, 10, 50))
	require.NoError(t, merr.CheckRPCCall(resp, err))

	// Valid empty-add_ssts flush carrying add_dropped_partitions succeeds.
	idleDropReq := &pkindexpb.CommitFlushRequest{
		CollectionId:       1,
		IndexId:            2,
		Vchannel:           vch,
		PchannelTerm:       1,
		CheckpointTimeTick: 100,
		AddDroppedPartitions: []*pkindexpb.DroppedPartition{
			{PartitionId: 20, DropTimeTick: 100},
		},
	}
	resp, err = s.CommitFlush(ctx, idleDropReq)
	require.NoError(t, merr.CheckRPCCall(resp, err))
	require.Len(t, resp.GetManifest().GetDroppedPartitions(), 1)
	assert.EqualValues(t, 20, resp.GetManifest().GetDroppedPartitions()[0].GetPartitionId())
	assert.EqualValues(t, 100, resp.GetManifest().GetDroppedPartitions()[0].GetDropTimeTick())

	// Invalid add_dropped_partitions return ErrServiceInternal (SystemError, not ErrParameterInvalid).
	badCases := []struct {
		name string
		dp   *pkindexpb.DroppedPartition
	}{
		{"zero partition id", &pkindexpb.DroppedPartition{PartitionId: 0, DropTimeTick: 100}},
		{"negative partition id", &pkindexpb.DroppedPartition{PartitionId: -5, DropTimeTick: 100}},
		{"all partitions sentinel", &pkindexpb.DroppedPartition{PartitionId: common.AllPartitionsID, DropTimeTick: 100}},
		{"zero drop_time_tick", &pkindexpb.DroppedPartition{PartitionId: 30, DropTimeTick: 0}},
		{"drop_time_tick exceeds checkpoint", &pkindexpb.DroppedPartition{PartitionId: 30, DropTimeTick: 121}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			bad := &pkindexpb.CommitFlushRequest{
				CollectionId:         1,
				IndexId:              2,
				Vchannel:             vch,
				PchannelTerm:         1,
				CheckpointTimeTick:   120,
				AddDroppedPartitions: []*pkindexpb.DroppedPartition{tc.dp},
			}
			got, err := s.CommitFlush(ctx, bad)
			require.NoError(t, err)
			assertCode(t, got.GetStatus(), merr.Code(merr.ErrServiceInternal), false)
		})
	}
}
