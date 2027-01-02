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

package compaction

import (
	"context"
	"testing"
	"time"

	cerrors "github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
)

func TestDropPartitionAndTTLPurgeOperatorsMerge(t *testing.T) {
	dir := t.TempDir()
	tomb := string(codec.EncodeTombstone())
	eKeep := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 10}))
	eDrop := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 20}))
	eExpired := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 1000}))
	eExpiredNeg := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: -500}))
	eExpiredZero := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 0}))
	eFuture := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 10, HasExpireAt: true, ExpireAtUs: 1001}))
	eBoth := string(codec.EncodePKEntry(codec.PKEntry{PartitionID: 20, HasExpireAt: true, ExpireAtUs: 500}))

	// Newer SST overwrites older SST entries; deeper older live entries exist
	// for keys that newer SST dropped/expired.
	newest := writeTable(t, dir, 2,
		"k1_keep", eKeep,
		"k2_drop", eDrop,
		"k3_exp", eExpired,
		"k4_exp_neg", eExpiredNeg,
		"k5_exp_zero", eExpiredZero,
		"k6_future", eFuture,
		"k7_both", eBoth,
		"k8_tomb", tomb,
	)
	older := writeTable(t, dir, 1,
		"k2_drop", eKeep,
		"k3_exp", eKeep,
		"k9_old_drop", eDrop,
	)

	ops := []Operator{
		newDropPartitionOperator([]int64{20}),
		newTTLPurgeOperator(1000),
	}

	t.Run("non-bottommost emits 0x00 tombstones without resurrecting older live entries", func(t *testing.T) {
		out := &memOutput{}
		_, err := Merge(context.Background(), []Source{newest, older}, ops, false, out, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]string{
			{"k1_keep", eKeep},
			{"k2_drop", tomb},
			{"k3_exp", tomb},
			{"k4_exp_neg", tomb},
			{"k5_exp_zero", tomb},
			{"k6_future", eFuture},
			{"k7_both", tomb},
			{"k8_tomb", tomb},
			{"k9_old_drop", tomb},
		}, out.kv)
	})

	t.Run("bottommost physically drops dropped, expired, and tombstone entries", func(t *testing.T) {
		out := &memOutput{}
		_, err := Merge(context.Background(), []Source{newest, older}, ops, true, out, nil)
		require.NoError(t, err)
		require.Equal(t, [][2]string{
			{"k1_keep", eKeep},
			{"k6_future", eFuture},
		}, out.kv)
	})

	t.Run("bottommost all-dropped produces empty output", func(t *testing.T) {
		onlyDropped := writeTable(t, dir, 3, "a", eDrop, "b", eExpired)
		out := &memOutput{}
		stats, err := Merge(context.Background(), []Source{onlyDropped}, ops, true, out, nil)
		require.NoError(t, err)
		assert.Empty(t, out.kv)
		assert.Equal(t, int64(2), stats.Dropped)
		assert.Equal(t, int64(0), stats.Written)
	})

	t.Run("corrupt entry fails with ErrCorrupted and is non-retriable", func(t *testing.T) {
		bad := writeTable(t, dir, 4, "k", "bad")
		_, err := Merge(context.Background(), []Source{bad}, []Operator{newDropPartitionOperator([]int64{20})}, false, &memOutput{}, nil)
		require.True(t, cerrors.Is(err, pkindex.ErrCorrupted), "got %v", err)
		assert.False(t, retriable(err))

		_, err = Merge(context.Background(), []Source{bad}, []Operator{newTTLPurgeOperator(1000)}, false, &memOutput{}, nil)
		require.True(t, cerrors.Is(err, pkindex.ErrCorrupted), "got %v", err)
		assert.False(t, retriable(err))
	})
}

func TestExecutorCreateValidatesDropAndTTLFields(t *testing.T) {
	exec, err := New(context.Background(), Config{
		LocalRoot:       t.TempDir(),
		Parallelism:     1,
		TaskSlot:        1,
		TerminalTaskTTL: time.Minute,
	}, nil)
	require.NoError(t, err)
	defer exec.Close()

	baseReq := func() *pkindexpb.CompactionRequest {
		return &pkindexpb.CompactionRequest{
			TaskId:         1,
			SstBasePath:    "base",
			Inputs:         []*pkindexpb.SSTRef{{Id: 1, Size: 100}},
			OutputIdBegin:  10,
			OutputIdEnd:    20,
			TargetFileSize: 1024,
		}
	}

	for _, badPID := range []int64{0, -5, common.AllPartitionsID} {
		req := baseReq()
		req.DroppedPartitionIds = []int64{badPID}
		err := exec.Create(context.Background(), "c1", req, 1, taskcommon.Resource{})
		require.ErrorIs(t, err, errInvalidRequest)
	}

	req := baseReq()
	req.ExpireBeforeUs = -1
	err = exec.Create(context.Background(), "c1", req, 1, taskcommon.Resource{})
	require.ErrorIs(t, err, errInvalidRequest)
}
