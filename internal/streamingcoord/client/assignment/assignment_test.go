package assignment

import (
	"context"
	"io"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/mocks/util/streamingutil/service/mock_lazygrpc"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/resolver"
	"github.com/milvus-io/milvus/internal/util/streamingutil/status"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mocks/proto/mock_streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/replicateutil"
	"github.com/milvus-io/milvus/pkg/v3/util/syncutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestAssignmentService(t *testing.T) {
	paramtable.Init()

	s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordAssignmentServiceClient](t)
	c := mock_streamingpb.NewMockStreamingCoordAssignmentServiceClient(t)
	s.EXPECT().GetService(mock.Anything).Return(c, nil)
	cc := mock_streamingpb.NewMockStreamingCoordAssignmentService_AssignmentDiscoverClient(t)
	c.EXPECT().AssignmentDiscover(mock.Anything).Return(cc, nil)
	c.EXPECT().UpdateWALBalancePolicy(mock.Anything, mock.Anything).Return(&streamingpb.UpdateWALBalancePolicyResponse{}, nil)
	k := 0
	closeCh := make(chan struct{})
	cc.EXPECT().Send(mock.Anything).Return(nil)
	cc.EXPECT().CloseSend().Return(nil)
	cc.EXPECT().Recv().RunAndReturn(func() (*streamingpb.AssignmentDiscoverResponse, error) {
		resps := []*streamingpb.AssignmentDiscoverResponse{
			{
				Response: &streamingpb.AssignmentDiscoverResponse_FullAssignment{
					FullAssignment: &streamingpb.FullStreamingNodeAssignmentWithVersion{
						Version: &streamingpb.VersionPair{Global: 1, Local: 2},
						Assignments: []*streamingpb.StreamingNodeAssignment{
							{
								Node:     &streamingpb.StreamingNodeInfo{ServerId: 1},
								Channels: []*streamingpb.PChannelInfo{{Name: "c1", Term: 1}, {Name: "c2", Term: 2}},
							},
						},
						VersionByRevision: &streamingpb.VersionPair{Global: 1, Local: 2},
					},
				},
			},
			{
				Response: &streamingpb.AssignmentDiscoverResponse_FullAssignment{
					FullAssignment: &streamingpb.FullStreamingNodeAssignmentWithVersion{
						Version: &streamingpb.VersionPair{Global: 2, Local: 3},
						Assignments: []*streamingpb.StreamingNodeAssignment{
							{
								Node: &streamingpb.StreamingNodeInfo{ServerId: 1},
								Channels: []*streamingpb.PChannelInfo{
									{Name: "c1", Term: 1},
									{Name: "c2", Term: 2},
									{Name: "c1", Term: 3, AccessMode: streamingpb.PChannelAccessMode_PCHANNEL_ACCESS_READONLY},
									{Name: "c1-ro", Term: 3, AccessMode: streamingpb.PChannelAccessMode_PCHANNEL_ACCESS_READONLY},
								},
							},
							{
								Node:     &streamingpb.StreamingNodeInfo{ServerId: 2},
								Channels: []*streamingpb.PChannelInfo{{Name: "c3", Term: 1}, {Name: "c4", Term: 2}},
							},
						},
						VersionByRevision: &streamingpb.VersionPair{Global: 2, Local: 3},
					},
				},
			},
			nil,
		}
		errs := []error{
			nil,
			nil,
			io.ErrUnexpectedEOF,
		}
		if k > len(resps) {
			return nil, io.EOF
		} else if k == len(resps) {
			<-closeCh
			k++
			return &streamingpb.AssignmentDiscoverResponse{
				Response: &streamingpb.AssignmentDiscoverResponse_Close{},
			}, nil
		}
		time.Sleep(25 * time.Millisecond)
		k++
		return resps[k-1], errs[k-1]
	})

	assignmentService := newAssignmentService(s)

	assignmentService.watcher.updateSessions(map[int64]*sessionutil.SessionRaw{1: {Address: "one"}, 2: {Address: "two"}})
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	var finalAssignments *types.VersionedStreamingNodeAssignments
	err := assignmentService.AssignmentDiscover(ctx, func(vsna *types.VersionedStreamingNodeAssignments) error {
		finalAssignments = vsna
		return nil
	})
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Len(t, finalAssignments.Assignments[2].Channels, 2)

	assign, err := assignmentService.GetLatestAssignments(ctx)
	assert.NoError(t, err)
	assert.Equal(t, finalAssignments.Version, assign.Version)
	assert.Len(t, assign.Assignments[1].Channels, 2)
	assert.Equal(t, types.PChannelInfo{Name: "c1", Term: 1, AccessMode: types.AccessModeRW}, assign.Assignments[1].Channels["c1"])
	assert.NotContains(t, assign.Assignments[1].Channels, "c1-ro")

	resp, err := assignmentService.UpdateWALBalancePolicy(ctx, &streamingpb.UpdateWALBalancePolicyRequest{})
	assert.NoError(t, err)
	assert.NotNil(t, resp)

	assignmentService.ReportAssignmentError(ctx, types.PChannelInfo{Name: "c1", Term: 1}, errors.New("test"))

	// Repeated report error at the same term should be ignored.
	assignmentService.ReportAssignmentError(ctx, types.PChannelInfo{Name: "c1", Term: 1}, errors.New("test"))
	assignmentService.ReportAssignmentError(ctx, types.PChannelInfo{Name: "c1", Term: 1}, errors.New("test"))

	// test close
	go close(closeCh)
	time.Sleep(10 * time.Millisecond)
	assignmentService.Close()

	// running assignment service should be closed too.
	err = assignmentService.AssignmentDiscover(ctx, func(vsna *types.VersionedStreamingNodeAssignments) error {
		return nil
	})
	se := status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, se.Code)

	err = assignmentService.ReportAssignmentError(ctx, types.PChannelInfo{Name: "c1", Term: 1}, errors.New("test"))
	se = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, se.Code)

	assignmentService.GetLatestAssignments(ctx)
	se = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, se.Code)

	assignmentService.UpdateWALBalancePolicy(ctx, &streamingpb.UpdateWALBalancePolicyRequest{})
	se = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, se.Code)

	// GetReplicateConfiguration should also return shutdown error
	_, err = assignmentService.GetReplicateConfiguration(ctx)
	se = status.AsStreamingError(err)
	assert.Equal(t, streamingpb.StreamingCode_STREAMING_CODE_ON_SHUTDOWN, se.Code)
}

func TestGetReplicateConfiguration_FreshRead(t *testing.T) {
	paramtable.Init()
	clusterID := paramtable.Get().CommonCfg.ClusterPrefix.GetValue()

	// newServiceWithoutResumeLoop creates an AssignmentServiceImpl without starting the background resumeLoop,
	// allowing tests to control the discover client lifecycle precisely.
	newServiceWithoutResumeLoop := func(s *mock_lazygrpc.MockService[streamingpb.StreamingCoordAssignmentServiceClient]) *AssignmentServiceImpl {
		ctx, cancel := context.WithCancel(context.Background())
		svc := &AssignmentServiceImpl{
			ctx:        ctx,
			cancel:     cancel,
			lifetime:   typeutil.NewLifetime(),
			watcher:    newWatcher(),
			service:    s,
			cond:       syncutil.NewContextCond(&sync.Mutex{}),
			discoverer: nil,
			logger:     mlog.With(),
		}
		return svc
	}

	t.Run("fresh_read_returns_config_from_new_discover_client", func(t *testing.T) {
		s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordAssignmentServiceClient](t)
		c := mock_streamingpb.NewMockStreamingCoordAssignmentServiceClient(t)
		s.EXPECT().GetService(mock.Anything).Return(c, nil)

		expectedConfig := &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: clusterID, Pchannels: []string{"ch1"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
				{ClusterId: "secondary", Pchannels: []string{"ch2"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://secondary:19530"}},
			},
			CrossClusterTopology: []*commonpb.CrossClusterTopology{
				{SourceClusterId: clusterID, TargetClusterId: "secondary"},
			},
		}

		freshCC := mock_streamingpb.NewMockStreamingCoordAssignmentService_AssignmentDiscoverClient(t)
		freshCC.EXPECT().Send(mock.Anything).Return(nil).Maybe()
		freshCC.EXPECT().CloseSend().Return(nil).Maybe()
		freshCC.EXPECT().Recv().Return(&streamingpb.AssignmentDiscoverResponse{
			Response: &streamingpb.AssignmentDiscoverResponse_FullAssignment{
				FullAssignment: &streamingpb.FullStreamingNodeAssignmentWithVersion{
					Version:                &streamingpb.VersionPair{Global: 10, Local: 10},
					VersionByRevision:      &streamingpb.VersionPair{Global: 10, Local: 10},
					ReplicateConfiguration: expectedConfig,
				},
			},
		}, nil).Once()
		freshCC.EXPECT().Recv().Return(&streamingpb.AssignmentDiscoverResponse{
			Response: &streamingpb.AssignmentDiscoverResponse_Close{},
		}, nil).Once()
		freshCC.EXPECT().Recv().Return(nil, io.EOF).Maybe()

		c.EXPECT().AssignmentDiscover(mock.Anything).Return(freshCC, nil)

		svc := newServiceWithoutResumeLoop(s)
		defer svc.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		config, err := svc.GetReplicateConfiguration(ctx, WithFreshRead())
		assert.NoError(t, err)
		assert.NotNil(t, config)
		assert.Equal(t, clusterID, config.GetCurrentCluster().ClusterId)
	})

	t.Run("fresh_read_returns_error_on_service_unavailable", func(t *testing.T) {
		s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordAssignmentServiceClient](t)
		c := mock_streamingpb.NewMockStreamingCoordAssignmentServiceClient(t)
		s.EXPECT().GetService(mock.Anything).Return(c, nil)

		c.EXPECT().AssignmentDiscover(mock.Anything).Return(nil, errors.New("connection failed"))

		svc := newServiceWithoutResumeLoop(s)
		defer svc.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		_, err := svc.GetReplicateConfiguration(ctx, WithFreshRead())
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "connection failed")
	})

	t.Run("fresh_read_discover_client_closes_before_response", func(t *testing.T) {
		s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordAssignmentServiceClient](t)
		c := mock_streamingpb.NewMockStreamingCoordAssignmentServiceClient(t)
		s.EXPECT().GetService(mock.Anything).Return(c, nil)

		freshCC := mock_streamingpb.NewMockStreamingCoordAssignmentService_AssignmentDiscoverClient(t)
		freshCC.EXPECT().Send(mock.Anything).Return(nil).Maybe()
		freshCC.EXPECT().CloseSend().Return(nil).Maybe()
		freshCC.EXPECT().Recv().Return(nil, io.ErrUnexpectedEOF)

		c.EXPECT().AssignmentDiscover(mock.Anything).Return(freshCC, nil)

		svc := newServiceWithoutResumeLoop(s)
		defer svc.Close()

		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()

		_, err := svc.GetReplicateConfiguration(ctx, WithFreshRead())
		assert.Error(t, err)
	})

	t.Run("cached_read_uses_watcher", func(t *testing.T) {
		s := mock_lazygrpc.NewMockService[streamingpb.StreamingCoordAssignmentServiceClient](t)
		c := mock_streamingpb.NewMockStreamingCoordAssignmentServiceClient(t)
		s.EXPECT().GetService(mock.Anything).Return(c, nil)

		expectedConfig := &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: clusterID, Pchannels: []string{"ch1"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
			},
		}

		bgDoneCh := make(chan struct{})
		bgCC := mock_streamingpb.NewMockStreamingCoordAssignmentService_AssignmentDiscoverClient(t)
		bgCC.EXPECT().Send(mock.Anything).Return(nil).Maybe()
		bgCC.EXPECT().CloseSend().Return(nil).Maybe()
		bgRecvCount := 0
		bgCC.EXPECT().Recv().RunAndReturn(func() (*streamingpb.AssignmentDiscoverResponse, error) {
			bgRecvCount++
			if bgRecvCount == 1 {
				return &streamingpb.AssignmentDiscoverResponse{
					Response: &streamingpb.AssignmentDiscoverResponse_FullAssignment{
						FullAssignment: &streamingpb.FullStreamingNodeAssignmentWithVersion{
							Version:                &streamingpb.VersionPair{Global: 1, Local: 1},
							VersionByRevision:      &streamingpb.VersionPair{Global: 1, Local: 1},
							ReplicateConfiguration: expectedConfig,
						},
					},
				}, nil
			}
			<-bgDoneCh
			return nil, io.EOF
		}).Maybe()

		c.EXPECT().AssignmentDiscover(mock.Anything).Return(bgCC, nil)

		assignmentService := newAssignmentService(s)
		defer func() {
			close(bgDoneCh)
			assignmentService.Close()
		}()

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Without WithFreshRead, should use the watcher (cached read)
		config, err := assignmentService.GetReplicateConfiguration(ctx)
		assert.NoError(t, err)
		assert.NotNil(t, config)
		assert.Equal(t, clusterID, config.GetCurrentCluster().ClusterId)
	})
}

func TestWatcher_GetLatestReplicateConfiguration(t *testing.T) {
	t.Run("returns_config_when_available", func(t *testing.T) {
		w := newWatcher()

		expectedConfig := replicateutil.MustNewConfigHelper("primary", &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: "primary", Pchannels: []string{"ch1"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
				{ClusterId: "secondary", Pchannels: []string{"ch2"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://secondary:19530"}},
			},
			CrossClusterTopology: []*commonpb.CrossClusterTopology{
				{SourceClusterId: "primary", TargetClusterId: "secondary"},
			},
		})

		// Update watcher with valid version and config
		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 1, Local: 1},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: expectedConfig,
		})

		config, err := w.GetLatestReplicateConfiguration(context.Background())
		assert.NoError(t, err)
		assert.NotNil(t, config)
		assert.Equal(t, expectedConfig, config)
	})

	t.Run("blocks_until_config_available", func(t *testing.T) {
		w := newWatcher()

		resultCh := make(chan *replicateutil.ConfigHelper, 1)
		errCh := make(chan error, 1)

		go func() {
			config, err := w.GetLatestReplicateConfiguration(context.Background())
			resultCh <- config
			errCh <- err
		}()

		// Verify it's blocking (no result yet)
		select {
		case <-resultCh:
			t.Fatal("GetLatestReplicateConfiguration should be blocking")
		case <-time.After(50 * time.Millisecond):
		}

		expectedConfig := replicateutil.MustNewConfigHelper("primary", &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: "primary", Pchannels: []string{"ch1"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
			},
		})

		// Now provide the config
		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 1, Local: 1},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: expectedConfig,
		})

		select {
		case config := <-resultCh:
			assert.NotNil(t, config)
			assert.Equal(t, expectedConfig, config)
		case <-time.After(time.Second):
			t.Fatal("GetLatestReplicateConfiguration should have returned")
		}
		assert.NoError(t, <-errCh)
	})

	t.Run("returns_nil_when_version_set_but_config_nil", func(t *testing.T) {
		// A cluster that has never been given a replicate configuration reports a
		// nil config in its assignment. That is an answer, not a missing update:
		// the call must return promptly with a nil helper instead of blocking
		// until the deadline.
		w := newWatcher()

		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 1, Local: 1},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: nil,
		})

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		config, err := w.GetLatestReplicateConfiguration(ctx)
		assert.NoError(t, err)
		assert.Nil(t, config)
		// The nil helper stays usable for the read accessors.
		assert.Nil(t, config.GetReplicateConfiguration())
		assert.Nil(t, config.GetCluster("any"))
	})

	t.Run("blocks_until_first_assignment_arrives", func(t *testing.T) {
		// With no assignment received at all the call still blocks: that is a
		// genuine "not known yet", unlike a received-but-nil configuration.
		w := newWatcher()

		resultCh := make(chan error, 1)
		go func() {
			_, err := w.GetLatestReplicateConfiguration(context.Background())
			resultCh <- err
		}()

		select {
		case <-resultCh:
			t.Fatal("GetLatestReplicateConfiguration should block before the first assignment")
		case <-time.After(50 * time.Millisecond):
		}

		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 1, Local: 1},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: nil,
		})

		select {
		case err := <-resultCh:
			assert.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("GetLatestReplicateConfiguration should have returned")
		}
	})

	t.Run("returns_error_on_context_cancel", func(t *testing.T) {
		w := newWatcher()

		ctx, cancel := context.WithCancel(context.Background())
		cancel() // cancel immediately

		_, err := w.GetLatestReplicateConfiguration(ctx)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("returns_latest_config_after_multiple_updates", func(t *testing.T) {
		w := newWatcher()

		config1 := replicateutil.MustNewConfigHelper("primary", &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: "primary", Pchannels: []string{"ch1"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
			},
		})
		config2 := replicateutil.MustNewConfigHelper("primary", &commonpb.ReplicateConfiguration{
			Clusters: []*commonpb.MilvusCluster{
				{ClusterId: "primary", Pchannels: []string{"ch1", "ch2"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://primary:19530"}},
				{ClusterId: "secondary", Pchannels: []string{"ch3", "ch4"}, ConnectionParam: &commonpb.ConnectionParam{Uri: "http://secondary:19530"}},
			},
			CrossClusterTopology: []*commonpb.CrossClusterTopology{
				{SourceClusterId: "primary", TargetClusterId: "secondary"},
			},
		})

		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 1, Local: 1},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: config1,
		})
		w.Update(types.VersionedStreamingNodeAssignments{
			Version:               typeutil.VersionInt64Pair{Global: 2, Local: 2},
			Assignments:           map[int64]types.StreamingNodeAssignment{},
			ReplicateConfigHelper: config2,
		})

		config, err := w.GetLatestReplicateConfiguration(context.Background())
		assert.NoError(t, err)
		assert.Equal(t, config2, config)
	})
}

func TestSessionWriterTermsAndLegacyFallback(t *testing.T) {
	w := newWatcher()
	w.Update(types.VersionedStreamingNodeAssignments{
		Version: typeutil.VersionInt64Pair{Global: 1},
		Assignments: map[int64]types.StreamingNodeAssignment{
			1: {Channels: map[string]types.PChannelInfo{"p": {Name: "p", Term: 3}}},
			2: {Channels: map[string]types.PChannelInfo{"q": {Name: "q", Term: 8}}},
		},
	})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := w.GetLatestDiscover(ctx)
	require.ErrorIs(t, err, context.Canceled)
	sessions := map[int64]*sessionutil.SessionRaw{1: {Address: "old"}, 2: {Address: "new", WAL: &sessionutil.WALRoutes{}}}
	check := func(owner, term int64) {
		t.Helper()
		w.updateSessions(sessions)
		snapshot, err := w.GetLatestDiscover(t.Context())
		require.NoError(t, err)
		var found int
		for id, node := range snapshot.Assignments {
			require.NotContains(t, node.Channels, "q", "a capable session must not inherit stale coordinator routes")
			if ch, ok := node.Channels["p"]; ok {
				found++
				require.Equal(t, owner, id)
				require.Equal(t, term, ch.Term)
			}
		}
		if owner == 0 {
			require.Zero(t, found)
		} else {
			require.Equal(t, 1, found)
		}
	}
	check(1, 3)
	sessions[2].WAL.WriterTerms = map[string]int64{"p": 4, "": 7, "bad": -1}
	check(2, 4)
	sessions[3] = &sessionutil.SessionRaw{Address: "duplicate", WAL: &sessionutil.WALRoutes{WriterTerms: map[string]int64{"p": 4}}}
	check(0, 0)
	delete(sessions, 3)
	check(2, 4)
	sessions[2].Stopping = true
	check(0, 0)
	delete(sessions, 2)
	check(0, 0)
	sessions[3] = &sessionutil.SessionRaw{Address: "next", WAL: &sessionutil.WALRoutes{WriterTerms: map[string]int64{"p": 5}}}
	check(3, 5)
}

func TestGetLatestDiscoverBeforeCoordinatorAssignment(t *testing.T) {
	legacy := &sessionutil.SessionRaw{Address: "legacy"}
	capable := &sessionutil.SessionRaw{
		Address: "capable",
		WAL:     &sessionutil.WALRoutes{WriterTerms: map[string]int64{"q": 9}},
	}
	legacyRoute := types.StreamingNodeAssignment{
		NodeInfo: types.StreamingNodeInfo{ServerID: 1, Address: "legacy"},
		Channels: map[string]types.PChannelInfo{"p": {Name: "p", Term: 7, AccessMode: types.AccessModeRW}},
	}
	capableRoute := types.StreamingNodeAssignment{
		NodeInfo: types.StreamingNodeInfo{ServerID: 2, Address: "capable"},
		Channels: map[string]types.PChannelInfo{"q": {Name: "q", Term: 9, AccessMode: types.AccessModeRW}},
	}
	capableOnly := map[int64]*sessionutil.SessionRaw{2: capable}
	mixed := map[int64]*sessionutil.SessionRaw{1: legacy, 2: capable}
	cancelCause := errors.New("caller stopped waiting")
	tests := []struct {
		name       string
		sessions   map[int64]*sessionutil.SessionRaw
		afterWait  func(w *watcher, cancel context.CancelCauseFunc)
		wantRoutes map[int64]types.StreamingNodeAssignment
		wantErr    error
	}{
		{
			name:     "legacy waits for first coordinator assignment",
			sessions: mixed,
			afterWait: func(w *watcher, _ context.CancelCauseFunc) {
				w.Update(types.VersionedStreamingNodeAssignments{
					Version:     typeutil.VersionInt64Pair{Global: 1},
					Assignments: map[int64]types.StreamingNodeAssignment{1: legacyRoute},
				})
			},
			wantRoutes: map[int64]types.StreamingNodeAssignment{1: legacyRoute, 2: capableRoute},
		},
		{
			name:       "capable only returns advertised routes",
			sessions:   capableOnly,
			wantRoutes: map[int64]types.StreamingNodeAssignment{2: capableRoute},
		},
		{
			name:       "legacy goes offline leaving capable routes",
			sessions:   mixed,
			afterWait:  func(w *watcher, _ context.CancelCauseFunc) { w.updateSessions(capableOnly) },
			wantRoutes: map[int64]types.StreamingNodeAssignment{2: capableRoute},
		},
		{
			name:       "last legacy node goes offline",
			sessions:   map[int64]*sessionutil.SessionRaw{1: legacy},
			afterWait:  func(w *watcher, _ context.CancelCauseFunc) { w.updateSessions(map[int64]*sessionutil.SessionRaw{}) },
			wantRoutes: map[int64]types.StreamingNodeAssignment{},
		},
		{
			name:      "context canceled while waiting",
			sessions:  mixed,
			afterWait: func(_ *watcher, cancel context.CancelCauseFunc) { cancel(cancelCause) },
			wantErr:   cancelCause,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				w := newWatcher()
				w.updateSessions(tt.sessions)
				ctx, cancel := context.WithCancelCause(t.Context())
				defer cancel(nil)

				type result struct {
					snapshot *types.VersionedStreamingNodeAssignments
					err      error
				}
				done := make(chan result, 1)
				go func() {
					snapshot, err := w.GetLatestDiscover(ctx)
					done <- result{snapshot: snapshot, err: err}
				}()
				synctest.Wait()

				if tt.afterWait != nil {
					require.Empty(t, done, "discovery returned before the legacy route was resolved")
					if tt.sessions[2] != nil {
						watched := make(chan *types.VersionedStreamingNodeAssignments, 1)
						go func() {
							_ = w.AssignmentDiscover(ctx, func(snapshot *types.VersionedStreamingNodeAssignments) error {
								watched <- snapshot
								return io.EOF
							})
						}()
						synctest.Wait()
						select {
						case snapshot := <-watched:
							require.Equal(t, capableRoute, snapshot.Assignments[2])
						default:
							t.Fatal("streaming watcher did not receive the advertised route")
						}
					}
					tt.afterWait(w, cancel)
					synctest.Wait()
				}

				select {
				case got := <-done:
					if tt.wantErr != nil {
						require.ErrorIs(t, got.err, tt.wantErr)
						require.Nil(t, got.snapshot)
						return
					}
					require.NoError(t, got.err)
					require.NotNil(t, got.snapshot)
					require.Equal(t, tt.wantRoutes, got.snapshot.Assignments)
				default:
					t.Fatal("GetLatestDiscover did not return")
				}
			})
		})
	}
}

type pausedSessionWatch struct {
	resolver.Resolver
	canceled chan struct{}
	resume   chan struct{}
}

func (w *pausedSessionWatch) Watch(ctx context.Context, cb func(resolver.VersionedState) error) error {
	<-ctx.Done()
	close(w.canceled)
	<-w.resume
	return cb(resolver.VersionedState{})
}

func TestCloseWaitsForSessionWatch(t *testing.T) {
	defer mockey.Mock((*AssignmentServiceImpl).createNewAssignmentDiscoverClient).Return(nil, context.Canceled).Build().UnPatch()
	w := &pausedSessionWatch{canceled: make(chan struct{}), resume: make(chan struct{})}
	resume := sync.OnceFunc(func() { close(w.resume) })
	defer resume()
	s := NewAssignmentService(nil, w)
	done := make(chan struct{})
	go func() {
		s.Close()
		close(done)
	}()
	select {
	case <-w.canceled:
	case <-time.After(time.Second):
		t.Fatal("session watch did not receive cancellation")
	}
	select {
	case <-done:
		t.Fatal("Close returned while the session watch was still running")
	case <-time.After(20 * time.Millisecond):
	}
	resume()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close did not return after the session watch exited")
	}
}
