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

package streamingnode

import (
	"context"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/kv/streamingcoord"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// checkpointBytesOf serializes a checkpoint the way SaveRecoverySnapshot
// persists it.
func checkpointBytesOf(t *testing.T, cp *streamingpb.WALCheckpoint) string {
	t.Helper()
	data, err := proto.Marshal(cp)
	require.NoError(t, err)
	return string(data)
}

func claimWriter(t *testing.T, c metastore.StreamingNodeCataLog, channel string, term int64) metastore.StreamingNodeCataLog {
	t.Helper()
	writer, err := c.ClaimRecoveryWriter(t.Context(), channel, term)
	require.NoError(t, err)
	return writer
}

// Unit tests of individual write paths inject an already granted handle.
func mockWriter(store kv.MetaKv) metastore.StreamingNodeCataLog {
	return &catalog{metaKV: kv.NewReliableWriteMetaKv(store), writer: &recoveryWriter{channel: "p1", key: recoveryWriterKey("p1"), value: "1"}}
}

func TestRecoveryWriterGrant(t *testing.T) {
	a := newTestEtcdCatalog(t, t.Name())
	cp := &streamingpb.WALCheckpoint{Term: 1, TimeTick: 42}
	snapshot := &metastore.WALRecoverySnapshot{ConsumeCheckpoint: cp, CreateOnly: true}
	require.NoError(t, a.SaveRecoverySnapshot(t.Context(), "p1", snapshot))
	require.True(t, errors.Is(a.SaveRecoverySnapshot(t.Context(), "p1", snapshot), predicates.ErrNotMet))
	b := claimWriter(t, a, "p1", 2)
	b = claimWriter(t, b, "p1", 2)
	stored, err := b.GetConsumeCheckpoint(t.Context(), "p1")
	require.NoError(t, err)
	require.True(t, proto.Equal(cp, stored))
	_, err = a.ClaimRecoveryWriter(t.Context(), "p1", 1)
	require.ErrorIs(t, err, metastore.ErrRecoveryWriterFenced)
	require.ErrorIs(t, a.SaveRecoverySnapshot(t.Context(), "p1", snapshot), metastore.ErrRecoveryWriterFenced)
	require.ErrorIs(t, a.SaveRecoverySnapshot(t.Context(), "p1", snapshot), metastore.ErrRecoveryWriterFenced)
	require.ErrorIs(t, b.SaveRecoverySnapshot(t.Context(), "other", snapshot), metastore.ErrRecoveryWriterFenced)
	snapshot.CreateOnly = false
	snapshot.ConsumeCheckpoint = &streamingpb.WALCheckpoint{Term: 2, TimeTick: 43}
	require.NoError(t, b.SaveRecoverySnapshot(t.Context(), "p1", snapshot))
}

func TestRecoveryWriterClaimErrors(t *testing.T) {
	ctx := t.Context()
	store := &mocks.MetaKv{}
	c := NewCataLog(store)
	load := mockey.Mock(mockey.GetMethod(store, "Load")).Return("", context.DeadlineExceeded).Build()
	_, err := c.ClaimRecoveryWriter(ctx, "p1", 7)
	load.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	load = mockey.Mock(mockey.GetMethod(store, "Load")).Return("broken", nil).Build()
	_, err = c.ClaimRecoveryWriter(ctx, "p1", 7)
	load.UnPatch()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	load = mockey.Mock(mockey.GetMethod(store, "Load")).Return("6", nil).Build()
	defer load.UnPatch()
	write := mockey.Mock(mockey.GetMethod(store, "MultiSaveAndRemove")).Return(predicates.ErrNotMet).Build()
	defer write.UnPatch()
	_, err = c.ClaimRecoveryWriter(ctx, "p1", 7)
	require.ErrorIs(t, err, predicates.ErrNotMet)
}

func TestRecoveryWriterFencesDelayedTransactions(t *testing.T) {
	ctx := t.Context()
	c := newTestEtcdCatalog(t, t.Name()).(*catalog)
	batch, err := c.writable("p1")
	require.NoError(t, err)
	key := buildSegmentAssignmentKey("p1", 1)
	require.NoError(t, batch.MultiSave(ctx, map[string]string{key: "keep"}))
	claimWriter(t, c, "p1", 8)
	require.ErrorIs(t, batch.MultiSaveAndRemoveWithPrefix(ctx, nil, []string{key}), metastore.ErrRecoveryWriterFenced)
	// A batch constructed before a sibling detected the fence now stops locally.
	require.ErrorIs(t, batch.MultiSave(ctx, map[string]string{key: "stale"}), metastore.ErrRecoveryWriterFenced)
	v, err := c.metaKV.Load(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "keep", v)
}

func TestQueryViewPublicationFencedDuringHandoff(t *testing.T) {
	ctx := t.Context()
	old := newTestEtcdCatalog(t, t.Name()).(*catalog)
	topology := &streamingpb.WALReplicaTopology{Pchannel: "p1", WriterTerm: 1, Revision: 1}
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(old.metaKV).Save(ctx, nil, topology))
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{State: viewpb.QueryViewState_QueryViewStateUp, CollectionId: 1, Vchannel: "p1_1v0", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}}}
	require.NoError(t, old.CommitReplicaQueryView(ctx, topology, view))
	next := proto.CloneOf(topology)
	next.WriterTerm++
	next.Revision++
	require.ErrorIs(t, old.CommitReplicaQueryView(ctx, next, view), metastore.ErrRecoveryWriterFenced)
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(old.metaKV).Save(ctx, topology, next))
	// Membership may change before the new writer claims the term.
	require.True(t, errors.Is(old.CommitReplicaQueryView(ctx, topology, view), predicates.ErrNotMet))
	successor := claimWriter(t, old, "p1", 2).(*catalog)
	require.NoError(t, successor.CommitReplicaQueryView(ctx, next, view))
	view.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	require.ErrorIs(t, old.SaveQueryViews(ctx, "p1", []*viewpb.QueryViewOfShard{view}), metastore.ErrRecoveryWriterFenced)
	require.ErrorIs(t, old.CommitReplicaQueryView(ctx, topology, view), metastore.ErrRecoveryWriterFenced)
	stored, err := successor.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.NoError(t, successor.CommitReplicaQueryView(ctx, next, view))
	stored, err = successor.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Empty(t, stored)
}
