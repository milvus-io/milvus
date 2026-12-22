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

// Lose the response after etcd committed the claim, then exercise takeover
// while an old request is paused immediately before its backend transaction.
func TestRecoveryWriterLostReplyAndInFlightTakeover(t *testing.T) {
	ctx := t.Context()
	first := newTestEtcdCatalog(t, t.Name()).(*catalog)
	var original func(*kv.ReliableWriteMetaKv, context.Context, map[string]string, []string, ...predicates.Predicate) error
	lost := mockey.Mock((*kv.ReliableWriteMetaKv).MultiSaveAndRemove).Origin(&original).To(
		func(k *kv.ReliableWriteMetaKv, ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
			if err := original(k, ctx, saves, removes, guards...); err != nil {
				return err
			}
			return context.DeadlineExceeded
		}).Build()
	_, err := first.ClaimRecoveryWriter(ctx, "p1", 2)
	lost.UnPatch()
	require.ErrorIs(t, err, context.DeadlineExceeded)
	old := claimWriter(t, first, "p1", 2)
	// Two delete batches precede the checkpoint. Suspend the second delete.
	store := first.metaKV.(*kv.ReliableWriteMetaKv).MetaKv
	defer mockey.Mock(mockey.GetMethod(store, "MaxTxnOps")).Return(1).Build().UnPatch()
	entered, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	delayedKey := buildSegmentAssignmentKey("p1", 2)
	put := func(w metastore.StreamingNodeCataLog, id int64) error {
		return w.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
			SegmentAssignments: map[int64]*streamingpb.SegmentAssignmentMeta{id: {SegmentId: id}},
		})
	}
	require.NoError(t, put(old, 1))
	require.NoError(t, put(old, 2))
	block := mockey.Mock((*kv.ReliableWriteMetaKv).MultiSaveAndRemove).Origin(&original).To(
		func(k *kv.ReliableWriteMetaKv, ctx context.Context, saves map[string]string, removes []string, guards ...predicates.Predicate) error {
			if len(removes) == 1 && removes[0] == delayedKey {
				close(entered)
				select {
				case <-release:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return original(k, ctx, saves, removes, guards...)
		}).Build()
	defer block.UnPatch()
	done := make(chan error, 1)
	go func() {
		done <- old.SaveRecoverySnapshot(ctx, "p1", &metastore.WALRecoverySnapshot{
			RemovedSegmentIDs: []int64{1, 2}, ConsumeCheckpoint: &streamingpb.WALCheckpoint{Term: 2},
		})
	}()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("snapshot finished before second batch: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("second batch did not reach the backend")
	}
	next := claimWriter(t, first, "p1", 3)
	require.NoError(t, put(next, 3))
	close(release)
	require.ErrorIs(t, <-done, metastore.ErrRecoveryWriterFenced)
	require.ErrorIs(t, put(old, 4), metastore.ErrRecoveryWriterFenced)
	segments, err := next.ListSegmentAssignment(ctx, "p1")
	require.NoError(t, err)
	var ids []int64
	for _, segment := range segments {
		ids = append(ids, segment.GetSegmentId())
	}
	require.ElementsMatch(t, []int64{2, 3}, ids)
	cp, err := next.GetConsumeCheckpoint(ctx, "p1")
	require.NoError(t, err)
	require.Nil(t, cp)
}

func TestQueryViewPublicationFencedDuringHandoff(t *testing.T) {
	ctx := t.Context()
	old := newTestEtcdCatalog(t, t.Name()).(*catalog)
	topology := &streamingpb.WALReplicaTopology{Pchannel: "p1", WriterTerm: 1, Revision: 1}
	require.NoError(t, streamingcoord.NewReplicaTopologyCatalog(old.metaKV).Save(ctx, nil, topology))
	view := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{State: viewpb.QueryViewState_QueryViewStateUp, CollectionId: 1, Vchannel: "p1_1v0", Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{}}}}
	require.Error(t, old.CommitReplicaQueryView(ctx, &streamingpb.WALReplicaTopology{Pchannel: "\xff"}, view))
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

	// Atomic multi-view CommitReplicaQueryView saves V2 (Up) and removes superseded V1 (Down) in one txn.
	v1 := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{
		State: viewpb.QueryViewState_QueryViewStateUp, CollectionId: 1, Vchannel: "p1_1v0",
		LoadInfoVersion: 1, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: 1},
	}}
	require.NoError(t, successor.CommitReplicaQueryView(ctx, next, v1))
	v2 := &viewpb.QueryViewOfShard{Meta: &viewpb.QueryViewMeta{
		State: viewpb.QueryViewState_QueryViewStateUp, CollectionId: 1, Vchannel: "p1_1v0",
		LoadInfoVersion: 2, Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 2}, QueryVersion: 1},
	}}
	v1Down := proto.CloneOf(v1)
	v1Down.Meta.State = viewpb.QueryViewState_QueryViewStateDown

	// Negative CAS check: stale writer term or stale topology revision must reject
	// the entire multi-view txn so neither V2 is written nor V1 is deleted.
	require.ErrorIs(t, old.CommitReplicaQueryView(ctx, topology, v2, v1Down), metastore.ErrRecoveryWriterFenced)
	staleRev := proto.CloneOf(next)
	staleRev.Revision--
	require.True(t, errors.Is(successor.CommitReplicaQueryView(ctx, staleRev, v2, v1Down), predicates.ErrNotMet))
	stored, err = successor.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, stored, 1, "rejected multi-view CAS must not delete V1 or write V2")
	require.EqualValues(t, 1, stored[0].GetMeta().GetLoadInfoVersion())

	// Valid multi-view CAS atomically saves V2 and removes V1.
	require.NoError(t, successor.CommitReplicaQueryView(ctx, next, v2, v1Down))
	stored, err = successor.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.EqualValues(t, 2, stored[0].GetMeta().GetLoadInfoVersion())

	// Duplicate delete keys in a single batch must be deduplicated cleanly for etcd.
	v2Down := proto.CloneOf(v2)
	v2Down.Meta.State = viewpb.QueryViewState_QueryViewStateDown
	require.NoError(t, successor.CommitReplicaQueryView(ctx, next, v2Down, v2Down, v1Down, v1Down))
	stored, err = successor.ListQueryViews(ctx, "p1")
	require.NoError(t, err)
	require.Empty(t, stored)
}
