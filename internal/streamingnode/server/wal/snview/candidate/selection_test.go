package candidate_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/snview/candidate"
	"github.com/milvus-io/milvus/internal/views/qviews"
	"github.com/milvus-io/milvus/internal/views/viewerror"
	"github.com/milvus-io/milvus/internal/views/worknode/handler"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

const channel = "p_1v0"

// Drive the real store synchronously. Tests decide when each resource becomes
// ready after ApplyViews has returned and released the shard lock.
type resources map[qviews.QueryViewKey]snview.AcquireResource

func (r resources) Acquire(req snview.AcquireResource) { r[req.Key] = req }
func (r resources) Release(req snview.ReleaseResource) {
	delete(r, req.Key)
	go req.OnDropped()
}

type fixture struct {
	*snview.SNQueryViewHandler
	resources resources
	route     candidate.RouteRequest
}

func view(replica, version int64, state viewpb.QueryViewState) *viewpb.QueryViewOfShard {
	return &viewpb.QueryViewOfShard{
		Meta: &viewpb.QueryViewMeta{
			CollectionId: 1, ReplicaId: replica, Vchannel: channel, State: state,
			SchemaVersion: 7, LoadInfoVersion: 3,
			Version: &viewpb.QueryViewVersion{DataVersion: &viewpb.DataVersion{StreamingVersion: 1}, QueryVersion: version},
		},
		StreamingNode: &viewpb.QueryViewOfStreamingNode{},
	}
}

func newFixture(t *testing.T, recovering ...*viewpb.QueryViewOfShard) *fixture {
	r := make(resources)
	h := snview.RecoverPChannelSNQueryViewHandler(t.Context(), "p", nil, r, recovering)
	schema := int32(7)
	return &fixture{h, r, candidate.RouteRequest{VChannel: channel, SchemaVersion: &schema}}
}

func (f *fixture) prepare(replica, version int64) func() {
	v := view(replica, version, viewpb.QueryViewState_QueryViewStatePreparing)
	preparing := qviews.NewQueryViewAtWorkNodeFromProto(v)
	f.ApplyViews([]handler.ApplyView{{View: preparing}})
	return func() {
		f.resources[preparing.QueryViewKey()].OnReady()
		f.ApplyViews([]handler.ApplyView{{View: qviews.NewQueryViewAtWorkNodeFromProto(view(replica, version, viewpb.QueryViewState_QueryViewStateUp))}})
	}
}

func (f *fixture) publish(replica, version int64) {
	ready := f.prepare(replica, version)
	ready()
}

func TestCommittedFenceAcrossReplicas(t *testing.T) {
	paramtable.Init()
	for _, mode := range []string{"load", "truncate", "flush", "targetOnly", "schema", "failed", "excluded"} {
		t.Run(mode, func(t *testing.T) {
			v := view(2, 1, viewpb.QueryViewState_QueryViewStateUp)
			v.Meta.Version.DataVersion.StreamingVersion = 2
			switch mode {
			case "load", "excluded":
				v.Meta.LoadInfoVersion++
			case "schema":
				v.Meta.SchemaVersion++
			case "flush", "targetOnly":
				v.Meta.MinimumHandoffDataVersion = &viewpb.DataVersion{StreamingVersion: 1}
			}
			f := newFixture(t, v)
			f.publish(1, 10)
			if mode == "excluded" {
				f.route.Exclusions = qviews.NewQueryRoutingExclusions(channel, &viewpb.QueryRoutingConstraints{ExcludedReplicaIds: []int64{2}})
			}
			if mode == "failed" {
				f.resources[qviews.NewQueryViewAtWorkNodeFromProto(v).QueryViewKey()].OnUnrecoverable()
			}
			f.route.TargetOnly = mode == "targetOnly"
			snap, err := candidate.Scan(t.Context(), f, f.route, true)
			require.NoError(t, err)
			if mode == "flush" || mode == "schema" {
				require.Len(t, snap.Replicas, 1)
			} else {
				require.Empty(t, snap.Replicas)
			}
			if mode == "schema" {
				f.route.SchemaVersion = nil
				snap, err = candidate.Scan(t.Context(), f, f.route, false)
				require.NoError(t, err)
				require.Empty(t, snap.Replicas)
			}
			if mode == "flush" {
				return
			}
			expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
			defer cancel()
			err = snap.Wait(t.Context(), t.Context(), expired, f.route)
			if mode == "failed" {
				require.True(t, viewerror.AsViewError(err).IsViewNotFound())
			} else {
				require.ErrorIs(t, err, context.DeadlineExceeded)
			}
		})
	}
}

func TestScanNotificationsAndRotation(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	snap, err := candidate.Scan(t.Context(), f, f.route, true)
	require.NoError(t, err)
	require.False(t, snap.Changed())
	f.publish(2, 1)
	require.True(t, snap.Changed())
	first, err := candidate.Scan(t.Context(), f, f.route, true)
	require.NoError(t, err)
	next, err := candidate.Scan(t.Context(), f, f.route, true)
	require.NoError(t, err)
	require.NotEqual(t, first.Replicas[0].ShardID, next.Replicas[0].ShardID)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = candidate.Scan(ctx, f, f.route, false)
	require.ErrorIs(t, err, context.Canceled)
	f.StopQueryAcquisition()
	_, err = candidate.Scan(t.Context(), f, f.route, false)
	require.True(t, viewerror.AsViewError(err).IsOnShutdown())
}

func TestConcurrentScanRotatesOnce(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	for id := int64(1); id <= 5; id++ {
		f.publish(id, 1)
	}
	var counts [5]atomic.Int32
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			snap, err := candidate.Scan(t.Context(), f, f.route, true)
			if !assert.NoError(t, err) || !assert.Len(t, snap.Replicas, 5) {
				return
			}
			counts[snap.Replicas[0].ShardID.ReplicaID-1].Add(1)
			_, err = candidate.Scan(t.Context(), f, f.route, false)
			assert.NoError(t, err)
		})
	}
	wg.Wait()
	for i := range counts {
		require.EqualValues(t, 20, counts[i].Load())
	}
}

func TestSchemaZeroAndWaitPrecedence(t *testing.T) {
	paramtable.Init()
	f := newFixture(t)
	f.publish(1, 1)
	*f.route.SchemaVersion = 0
	snap, err := candidate.Scan(t.Context(), f, f.route, false)
	require.NoError(t, err)
	require.Empty(t, snap.Replicas)
	require.True(t, viewerror.AsViewError(snap.Wait(t.Context(), t.Context(), t.Context(), f.route)).IsSchemaMismatch())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, snap.Wait(ctx, ctx, ctx, f.route), context.Canceled)
	f.route.SchemaVersion = nil
	snap, err = candidate.Scan(t.Context(), f, f.route, false)
	require.NoError(t, err)
	require.EqualValues(t, 7, snap.Generation.SchemaVersion)
	require.Len(t, snap.Replicas, 1)
}
