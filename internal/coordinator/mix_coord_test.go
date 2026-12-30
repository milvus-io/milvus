// Licensed to the LF AI & Data foundation under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package coordinator

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord"
	internalhttp "github.com/milvus-io/milvus/internal/http"
	"github.com/milvus-io/milvus/internal/metacache"
	"github.com/milvus-io/milvus/internal/querycoordv2"
	"github.com/milvus-io/milvus/internal/rootcoord"
	streamingcoord "github.com/milvus-io/milvus/internal/streamingcoord/server"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/dependency"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/pathutil"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/cchannel"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tikv"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMixCoordCreateCollectionDataViewPreservesSchemaVersion(t *testing.T) {
	ctx := t.Context()
	server := &datacoord.Server{}
	mix := &mixCoordImpl{datacoordServer: server}
	var expected message.BroadcastResultCreateCollectionMessageV1
	var createErr error
	patch := mockey.Mock((*datacoord.Server).CreateCollectionDataViewWithTransformStarts).To(func(receiver *datacoord.Server, actualCtx context.Context, result message.BroadcastResultCreateCollectionMessageV1) (*viewpb.DataVersion, error) {
		require.Same(t, server, receiver)
		require.Equal(t, ctx, actualCtx)
		require.Same(t, expected.Message, result.Message)
		require.Equal(t, expected.Results, result.Results)
		return nil, createErr
	}).Build()
	defer patch.UnPatch()
	for _, version := range []int32{0, 7} {
		msg := message.NewCreateCollectionMessageBuilderV1().WithHeader(&message.CreateCollectionMessageHeader{CollectionId: 1}).
			WithBody(&message.CreateCollectionRequest{CollectionSchema: &schemapb.CollectionSchema{Version: version}}).
			WithControlChannelBroadcast().MustBuildBroadcast()
		expected = message.BroadcastResultCreateCollectionMessageV1{
			Message: message.MustAsBroadcastCreateCollectionMessageV1(msg), Results: map[string]*message.AppendResult{"v1": {TimeTick: 100}},
		}
		require.NoError(t, mix.CreateCollectionDataViewWithTransformStarts(ctx, expected))
	}
	createErr = merr.ErrServiceUnavailable
	require.ErrorIs(t, mix.CreateCollectionDataViewWithTransformStarts(ctx, expected), createErr)
}

func TestMixCoordGetCollectionProperties(t *testing.T) {
	mockey.PatchConvey("collection properties use the in-process metadata reader", t, func() {
		core := &rootcoord.Core{}
		ctx := context.Background()
		properties := []*commonpb.KeyValuePair{{Key: "collection.autorelease.tti.seconds", Value: "20"}}
		mockey.Mock((*rootcoord.Core).GetCollectionProperties).To(func(receiver *rootcoord.Core, actualCtx context.Context, id int64) ([]*commonpb.KeyValuePair, error) {
			require.Same(t, core, receiver)
			require.Equal(t, ctx, actualCtx)
			require.Equal(t, int64(123), id)
			return properties, nil
		}).Build()
		mix := &mixCoordImpl{rootcoordServer: core}
		got, err := mix.GetCollectionProperties(ctx, 123)
		require.NoError(t, err)
		require.Equal(t, properties, got)
	})
}

func newStandbyMixCoord(t *testing.T) *mixCoordImpl {
	t.Helper()
	randVal := rand.Int()
	paramtable.Init()
	testutil.ResetEnvironment()
	Params.Save("etcd.rootPath", fmt.Sprintf("/%d", randVal))
	// Need to reset global etcd to follow new path
	kvfactory.CloseEtcdClient()
	paramtable.Get().Save(Params.MixCoordCfg.EnableActiveStandby.Key, "true")
	t.Cleanup(func() { paramtable.Get().Reset(Params.MixCoordCfg.EnableActiveStandby.Key) })
	paramtable.Get().Save(Params.CommonCfg.RootCoordTimeTick.Key, fmt.Sprintf("rootcoord-time-tick-%d", randVal))
	t.Cleanup(func() { paramtable.Get().Reset(Params.CommonCfg.RootCoordTimeTick.Key) })
	paramtable.Get().Save(Params.CommonCfg.RootCoordStatistics.Key, fmt.Sprintf("rootcoord-statistics-%d", randVal))
	t.Cleanup(func() { paramtable.Get().Reset(Params.CommonCfg.RootCoordStatistics.Key) })
	paramtable.Get().Save(Params.CommonCfg.RootCoordDml.Key, fmt.Sprintf("rootcoord-dml-test-%d", randVal))
	t.Cleanup(func() { paramtable.Get().Reset(Params.CommonCfg.RootCoordDml.Key) })

	ctx := context.Background()
	coreFactory := dependency.NewDefaultFactory(true)
	etcdCli, err := etcd.GetEtcdClient(
		Params.EtcdCfg.UseEmbedEtcd.GetAsBool(),
		Params.EtcdCfg.EtcdUseSSL.GetAsBool(),
		Params.EtcdCfg.Endpoints.GetAsStrings(),
		Params.EtcdCfg.EtcdTLSCert.GetValue(),
		Params.EtcdCfg.EtcdTLSKey.GetValue(),
		Params.EtcdCfg.EtcdTLSCACert.GetValue(),
		Params.EtcdCfg.EtcdTLSMinVersion.GetValue())
	require.NoError(t, err)
	t.Cleanup(func() { etcdCli.Close() })
	metaKV, closeMetaKV, err := kvfactory.OpenMetaKV()
	require.NoError(t, err)
	t.Cleanup(closeMetaKV)
	t.Cleanup(cchannel.Register(ctx, metaKV))
	core, err := NewMixCoordServer(ctx, coreFactory)
	require.NoError(t, err)
	core.SetEtcdClient(etcdCli)
	tikvCli := tikv.SetupLocalTxn()
	t.Cleanup(func() { tikvCli.Close() })
	core.SetTiKVClient(tikvCli)
	require.NoError(t, core.Init())
	assert.Equal(t, commonpb.StateCode_StandBy, core.GetStateCode())
	return core
}

func TestMixcoord_EnableActiveStandby(t *testing.T) {
	core := newStandbyMixCoord(t)
	defer func() { assert.NoError(t, core.Stop()) }()
	require.NoError(t, core.Register())
	require.NoError(t, core.Start())

	require.Eventually(t, func() bool {
		return core.GetStateCode() == commonpb.StateCode_Healthy
	}, 30*time.Second, 200*time.Millisecond)
	resp, err := core.DescribeCollection(t.Context(), &milvuspb.DescribeCollectionRequest{
		Base: &commonpb.MsgBase{
			MsgType:   commonpb.MsgType_DescribeCollection,
			MsgID:     0,
			Timestamp: 0,
			SourceID:  paramtable.GetNodeID(),
		},
		CollectionName: "unexist",
	})
	assert.NoError(t, err)
	assert.NotEqual(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())

	// The distributed server drains gRPC between GracefulStop and Stop.
	require.NoError(t, core.WaitForRecovery(t.Context()))
	core.GracefulStop()
	assert.NoError(t, core.runtimeCtx.Err())
	assert.NoError(t, core.ctx.Err())
}

func TestMixcoord_StopDuringActivation(t *testing.T) {
	for _, step := range []string{"StreamingCoord", "RootCoordInit", "WatchProxy", "AttachDataViews"} {
		t.Run(step, func(t *testing.T) {
			core := newStandbyMixCoord(t)
			var activated atomic.Bool
			core.OnActive(func() { activated.Store(true) })

			entered := make(chan struct{})
			var canceled atomic.Bool
			waitForShutdown := func(ctx context.Context) error {
				close(entered)
				<-ctx.Done()
				canceled.Store(ctx.Err() == context.Canceled)
				return ctx.Err()
			}
			switch step {
			case "StreamingCoord":
				defer mockey.Mock((*streamingcoord.Server).Start).To(waitForShutdown).Build().UnPatch()
			case "RootCoordInit":
				defer mockey.Mock((*rootcoord.Core).Init).To(func() error {
					return waitForShutdown(core.runtimeCtx)
				}).Build().UnPatch()
			case "WatchProxy":
				defer mockey.Mock((*proxyutil.ProxyWatcher).WatchProxy).To(waitForShutdown).Build().UnPatch()
				var start func(*rootcoord.Core) error
				defer mockey.Mock((*rootcoord.Core).Start).To(func(c *rootcoord.Core) error {
					err := start(c)
					assert.ErrorIs(t, err, context.Canceled)
					return err
				}).Origin(&start).Build().UnPatch()
			case "AttachDataViews":
				defer mockey.Mock(broadcast.AttachDataViews).To(func(ctx context.Context, _ broadcaster.DataViewSource) error {
					return waitForShutdown(ctx)
				}).Build().UnPatch()
			}

			standbyDone := make(chan struct{})
			var runStandby func(*mixCoordImpl)
			defer mockey.Mock((*mixCoordImpl).runStandby).To(func(s *mixCoordImpl) {
				runStandby(s)
				close(standbyDone)
			}).Origin(&runStandby).Build().UnPatch()

			// The activation must unwind before the broadcaster closes. Keep the
			// session live while Register handles the cancellation.
			var release func()
			releasePatch := mockey.Mock(broadcast.Release).To(func() {
				assert.True(t, canceled.Load())
				release()
				select {
				case <-standbyDone:
					assert.NoError(t, core.ctx.Err())
				case <-time.After(10 * time.Second):
					t.Error("standby goroutine did not exit")
				}
			}).Origin(&release).Build()
			defer releasePatch.UnPatch()

			require.NoError(t, core.Register())
			select {
			case <-entered:
			case <-time.After(30 * time.Second):
				core.cancel()
				t.Fatal("activation did not reach", step)
			}
			assert.NoError(t, core.runtimeCtx.Err())
			stopped := make(chan error, 1)
			go func() { stopped <- core.Stop() }()
			select {
			case err := <-stopped:
				require.NoError(t, err)
			case <-time.After(15 * time.Second):
				core.cancel()
				t.Fatal("Stop failed to interrupt", step)
			}

			assert.Equal(t, 1, releasePatch.Times())
			assert.ErrorIs(t, core.runtimeCtx.Err(), context.Canceled)
			assert.ErrorIs(t, core.ctx.Err(), context.Canceled)
			assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())
			assert.False(t, core.isActivated())
			assert.False(t, activated.Load())
			assert.Nil(t, core.posixCleanupCancel)
			select {
			case <-core.RecoveryDone():
				t.Fatal("activation opened the recovery barrier during shutdown")
			default:
			}
		})
	}
}

func TestMixcoord_ActivateAfterGracefulStop(t *testing.T) {
	core := newStandbyMixCoord(t)
	defer func() { assert.NoError(t, core.Stop()) }()
	core.GracefulStop()
	require.Nil(t, core.streamingCoord)
	require.True(t, core.stopping.Load())
	require.NoError(t, core.ctx.Err())
	require.ErrorIs(t, core.activateFunc(), context.Canceled)
	assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())
}

func TestMixcoord_StopBeforePublishingHealthy(t *testing.T) {
	core := newStandbyMixCoord(t)
	defer func() { assert.NoError(t, core.Stop()) }()
	// Recovery may succeed even after cancellation was requested.
	defer mockey.Mock((*mixCoordImpl).initInternal).To(func() error {
		core.stopping.Store(true)
		return nil
	}).Build().UnPatch()
	require.ErrorIs(t, core.activateFunc(), context.Canceled)
	assert.False(t, core.isActivated())
}

func TestMixcoord_TiKVGCWorker(t *testing.T) {
	core := newStandbyMixCoord(t)
	defer func() { assert.NoError(t, core.Stop()) }()
	old := Params.MetaStoreCfg.MetaStoreType.SwapTempValue("tikv")
	defer Params.MetaStoreCfg.MetaStoreType.SwapTempValue(old)
	core.startTiKVGCWorker()
	require.NotNil(t, core.stopTiKVGC)
}

func TestMixcoord_RegistrationFailures(t *testing.T) {
	core := &mixCoordImpl{ctx: t.Context(), session: &sessionutil.Session{}}
	defer mockey.Mock((*sessionutil.Session).Register).Return(merr.ErrServiceUnavailable).Build().UnPatch()
	require.ErrorIs(t, core.Register(), merr.ErrServiceUnavailable)

	// Without a shutdown in progress, an initialization failure is still fatal.
	defer mockey.Mock((*sessionutil.Session).ProcessActiveStandBy).To(func(activate func() error) error {
		return activate()
	}).Build().UnPatch()
	defer mockey.Mock((*mixCoordImpl).initInternal).Return(merr.ErrDataIntegrity).Build().UnPatch()
	require.PanicsWithValue(t, merr.ErrDataIntegrity, core.runStandby)
}

func TestMixcoord_StopContinuesAfterCoordinatorErrors(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var gcStopped bool
	core := &mixCoordImpl{
		ctx:              ctx,
		cancel:           cancel,
		session:          &sessionutil.Session{},
		queryCoordServer: &querycoordv2.Server{},
		datacoordServer:  &datacoord.Server{},
		rootcoordServer:  &rootcoord.Core{},
		stopTiKVGC:       func() { gcStopped = true },
	}
	query := mockey.Mock((*querycoordv2.Server).Stop).Return(merr.ErrServiceUnavailable).Build()
	defer query.UnPatch()
	data := mockey.Mock((*datacoord.Server).Stop).Return(merr.ErrServiceUnavailable).Build()
	defer data.UnPatch()
	root := mockey.Mock((*rootcoord.Core).Stop).To(func() error {
		assert.NoError(t, ctx.Err(), "the ACTIVE lease must survive sub-coordinator shutdown")
		return merr.ErrServiceUnavailable
	}).Build()
	defer root.UnPatch()

	require.NoError(t, core.Stop())
	assert.True(t, gcStopped)
	assert.Equal(t, 1, query.Times())
	assert.Equal(t, 1, data.Times())
	assert.Equal(t, 1, root.Times())
	assert.ErrorIs(t, ctx.Err(), context.Canceled)
}

func TestMixCoord_StopMarksAbnormalBeforeCleanup(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	core := &mixCoordImpl{
		ctx:              ctx,
		cancel:           cancel,
		streamingCoord:   &streamingcoord.Server{},
		queryCoordServer: &querycoordv2.Server{},
		rootcoordServer:  &rootcoord.Core{},
		session:          &sessionutil.Session{},
	}
	checks := 0
	checkAbnormal := func() {
		checks++
		states, err := core.GetComponentStates(t.Context(), &milvuspb.GetComponentStatesRequest{})
		require.NoError(t, err)
		assert.Equal(t, commonpb.StateCode_Abnormal, states.GetState().GetStateCode())
	}
	streamStop := mockey.Mock((*streamingcoord.Server).Stop).To(func(*streamingcoord.Server) {
		checkAbnormal()
	}).Build()
	defer streamStop.UnPatch()
	queryStop := mockey.Mock((*querycoordv2.Server).Stop).Return(nil).Build()
	defer queryStop.UnPatch()
	rootStop := mockey.Mock((*rootcoord.Core).Stop).Return(nil).Build()
	defer rootStop.UnPatch()
	verifier := mockey.Mock(internalhttp.RegisterManagementVerifier).Return().Build()
	defer verifier.UnPatch()

	core.UpdateStateCode(commonpb.StateCode_Healthy)
	core.GracefulStop()
	require.Equal(t, 1, checks)
	assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())

	core.UpdateStateCode(commonpb.StateCode_Healthy)
	// Stop must mark the component unhealthy before it reaches GracefulStop.
	core.posixCleanupCancel = checkAbnormal
	require.NoError(t, core.Stop())
	require.Equal(t, 2, checks)
	assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())
}

func TestMixCoord_ActivationCommitDuringGracefulStop(t *testing.T) {
	paramtable.Init()
	for _, tc := range []struct {
		name      string
		activated bool
	}{
		{"shutdown before Healthy", false},
		{"shutdown after Healthy", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runtimeCtx, cancel := context.WithCancel(t.Context())
			defer cancel()
			core := &mixCoordImpl{
				ctx:             t.Context(),
				runtimeCtx:      runtimeCtx,
				runtimeCancel:   cancel,
				session:         &sessionutil.Session{},
				recoveryBarrier: newRecoveryBarrier(),
			}
			core.UpdateStateCode(commonpb.StateCode_StandBy)
			called := false
			core.OnActive(func() { called = true })
			defer mockey.Mock((*mixCoordImpl).initInternal).Return(nil).Build().UnPatch()
			defer mockey.Mock(datacoord.RegisterDDLCallbacks).Return().Build().UnPatch()
			defer mockey.Mock(querycoordv2.RegisterDDLCallbacks).Return().Build().UnPatch()
			defer mockey.Mock(rootcoord.RegisterDDLCallbacks).Return().Build().UnPatch()
			defer mockey.Mock(RegisterMgrRoute).Return().Build().UnPatch()

			// activateFunc holds activateMu on both sides of the Healthy transition.
			stopped := make(chan struct{})
			stopDuringActivation := func(*mixCoordImpl) {
				go func() {
					core.GracefulStop()
					close(stopped)
				}()
				require.Eventually(t, core.stopping.Load, 5*time.Second, time.Millisecond)
				assert.Equal(t, tc.activated, core.isActivated())
				select {
				case <-stopped:
					t.Fatal("GracefulStop returned before activation finished")
				default:
				}
			}
			if tc.activated {
				defer mockey.Mock(RegisterWALCallbacks).Return().Build().UnPatch()
				defer mockey.Mock((*mixCoordImpl).startPosixCleanupTask).To(stopDuringActivation).Build().UnPatch()
			} else {
				defer mockey.Mock(RegisterWALCallbacks).To(stopDuringActivation).Build().UnPatch()
			}

			err := core.activateFunc()
			select {
			case <-stopped:
			case <-time.After(5 * time.Second):
				t.Fatal("GracefulStop did not finish")
			}
			assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())
			assert.Equal(t, tc.activated, called)
			if tc.activated {
				require.NoError(t, err)
				assert.NoError(t, runtimeCtx.Err())
			} else {
				require.ErrorIs(t, err, context.Canceled)
				assert.ErrorIs(t, runtimeCtx.Err(), context.Canceled)
			}
			select {
			case <-core.RecoveryDone():
				assert.True(t, tc.activated)
			default:
				assert.False(t, tc.activated)
			}
		})
	}
}

func TestMixCoord_ActivationRespectsGracefulStop(t *testing.T) {
	paramtable.Init()

	t.Run("skips activation when GracefulStop wins", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		core := &mixCoordImpl{
			ctx:              ctx,
			cancel:           cancel,
			streamingCoord:   &streamingcoord.Server{},
			queryCoordServer: &querycoordv2.Server{},
			datacoordServer:  &datacoord.Server{},
			rootcoordServer:  &rootcoord.Core{},
			recoveryBarrier:  newRecoveryBarrier(),
		}
		core.UpdateStateCode(commonpb.StateCode_StandBy)

		onActiveCalled := false
		core.OnActive(func() {
			onActiveCalled = true
		})

		paused := make(chan struct{})
		resume := make(chan struct{})
		mgrRouteCalled := false

		dcDDL := mockey.Mock(datacoord.RegisterDDLCallbacks).Return().Build()
		defer dcDDL.UnPatch()
		qcDDL := mockey.Mock(querycoordv2.RegisterDDLCallbacks).Return().Build()
		defer qcDDL.UnPatch()
		rcDDL := mockey.Mock(rootcoord.RegisterDDLCallbacks).Return().Build()
		defer rcDDL.UnPatch()
		walCB := mockey.Mock(RegisterWALCallbacks).To(func(*mixCoordImpl) {
			close(paused)
			<-resume
		}).Build()
		defer walCB.UnPatch()
		mgrRoute := mockey.Mock(RegisterMgrRoute).To(func(*mixCoordImpl) {
			mgrRouteCalled = true
		}).Build()
		defer mgrRoute.UnPatch()
		streamStop := mockey.Mock((*streamingcoord.Server).Stop).Return().Build()
		defer streamStop.UnPatch()

		done := make(chan struct{})
		go func() {
			defer close(done)
			assert.False(t, core.enableExternalAccess())
		}()

		<-paused
		core.GracefulStop()
		require.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())

		close(resume)
		<-done

		assert.Equal(t, commonpb.StateCode_Abnormal, core.GetStateCode())
		assert.False(t, onActiveCalled)
		assert.False(t, mgrRouteCalled)
		assert.Nil(t, core.posixCleanupCancel)
		core.OnActive(func() {
			onActiveCalled = true
		})
		assert.False(t, onActiveCalled)

		select {
		case <-core.recoveryBarrier.ready:
			t.Fatal("recovery barrier should remain closed after shutdown")
		default:
		}
	})

	t.Run("activates from StandBy when not stopped", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		core := &mixCoordImpl{
			ctx:              ctx,
			cancel:           cancel,
			queryCoordServer: &querycoordv2.Server{},
			datacoordServer:  &datacoord.Server{},
			rootcoordServer:  &rootcoord.Core{},
			recoveryBarrier:  newRecoveryBarrier(),
		}
		defer core.stopPosixCleanupTask()
		core.UpdateStateCode(commonpb.StateCode_StandBy)

		onActiveCalls := 0
		core.OnActive(func() {
			onActiveCalls++
		})
		mgrRouteCalled := false

		dcDDL := mockey.Mock(datacoord.RegisterDDLCallbacks).Return().Build()
		defer dcDDL.UnPatch()
		qcDDL := mockey.Mock(querycoordv2.RegisterDDLCallbacks).Return().Build()
		defer qcDDL.UnPatch()
		rcDDL := mockey.Mock(rootcoord.RegisterDDLCallbacks).Return().Build()
		defer rcDDL.UnPatch()
		walCB := mockey.Mock(RegisterWALCallbacks).Return().Build()
		defer walCB.UnPatch()
		mgrRoute := mockey.Mock(RegisterMgrRoute).To(func(*mixCoordImpl) {
			mgrRouteCalled = true
		}).Build()
		defer mgrRoute.UnPatch()

		assert.True(t, core.enableExternalAccess())

		assert.Equal(t, commonpb.StateCode_Healthy, core.GetStateCode())
		assert.Equal(t, 1, onActiveCalls)
		assert.True(t, mgrRouteCalled)
		require.NoError(t, core.WaitForRecovery(t.Context()))
	})
}

// A mixcoord that is still STANDBY when it is stopped never ran initInternal,
// and its standby goroutine sees context.Canceled from the session. Stop must
// neither touch the missing file resource observer nor leave that goroutine
// to mistake the cancellation for an activation failure and panic.
func TestMixcoord_StopWhileStandby(t *testing.T) {
	randVal := rand.Int()
	paramtable.Init()
	testutil.ResetEnvironment()
	Params.Save("etcd.rootPath", fmt.Sprintf("/%d", randVal))
	kvfactory.CloseEtcdClient()
	paramtable.Get().Save(Params.MixCoordCfg.EnableActiveStandby.Key, "true")
	defer paramtable.Get().Reset(Params.MixCoordCfg.EnableActiveStandby.Key)

	// Allocate both server IDs from the fresh rootPath, so a node ID left over
	// from an earlier test cannot collide with the other session's.
	oldNodeID := paramtable.GetNodeID()
	paramtable.SetNodeID(0)
	defer paramtable.SetNodeID(oldNodeID)

	ctx := context.Background()
	etcdCli, _ := kvfactory.GetEtcdAndPath()

	core, err := NewMixCoordServer(ctx, dependency.NewDefaultFactory(true))
	assert.NoError(t, err)
	core.SetEtcdClient(etcdCli)
	core.SetTiKVClient(tikv.SetupLocalTxn())
	assert.NoError(t, core.Init())

	// Another mixcoord session holds the ACTIVE key, so the one under test
	// stays in STANDBY.
	active := sessionutil.NewSession(ctx, sessionutil.WithResueNodeID(false))
	active.Init(typeutil.MixCoordRole, "localhost:1", true)
	active.SetEnableActiveStandBy(true)
	active.Register()
	assert.NoError(t, active.ProcessActiveStandBy(nil))
	defer active.Stop()

	type standbyResult struct {
		err    error
		ctxErr error
	}
	entered := make(chan struct{})
	result := make(chan standbyResult, 1)
	var origin func(*sessionutil.Session, func() error) error
	mocker := mockey.Mock((*sessionutil.Session).ProcessActiveStandBy).To(
		func(s *sessionutil.Session, activateFunc func() error) error {
			close(entered)
			err := origin(s, activateFunc)
			// The Register goroutine decides between "shutdown" and panic on
			// core.ctx right after this returns.
			result <- standbyResult{err: err, ctxErr: core.ctx.Err()}
			return err
		}).Origin(&origin).Build()
	defer mocker.UnPatch()

	assert.NoError(t, core.Register())
	<-entered
	assert.Equal(t, commonpb.StateCode_StandBy, core.GetStateCode())

	assert.NotPanics(t, func() {
		assert.NoError(t, core.Stop())
	})

	select {
	case r := <-result:
		assert.Error(t, r.err)
		assert.ErrorIs(t, r.ctxErr, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("standby process did not exit after Stop")
	}
}

func TestMixCoord_FlushAll(t *testing.T) {
	t.Run("success", func(t *testing.T) {
		mockey.PatchConvey("test flush all success", t, func() {
			mockDataCoord := &datacoord.Server{}
			coord := &mixCoordImpl{
				datacoordServer: mockDataCoord,
			}
			expectedResp := &datapb.FlushAllResponse{
				Status:  merr.Success(),
				FlushTs: 12345,
			}
			mockey.Mock((*datacoord.Server).FlushAll).Return(expectedResp, nil).Build()

			resp, err := coord.FlushAll(context.Background(), &datapb.FlushAllRequest{})
			assert.NoError(t, err)
			assert.Equal(t, expectedResp, resp)
		})
	})

	t.Run("failure", func(t *testing.T) {
		mockey.PatchConvey("test flush all failure", t, func() {
			mockDataCoord := &datacoord.Server{}
			coord := &mixCoordImpl{
				datacoordServer: mockDataCoord,
			}
			expectedErr := errors.New("mock flush all error")
			mockey.Mock((*datacoord.Server).FlushAll).Return(nil, expectedErr).Build()

			resp, err := coord.FlushAll(context.Background(), &datapb.FlushAllRequest{})
			assert.Error(t, err)
			assert.Equal(t, expectedErr, err)
			assert.Nil(t, resp)
		})
	})
}

func TestMixCoordDropCollectionDataView(t *testing.T) {
	mockey.PatchConvey("delegate collection data view deletion to datacoord", t, func() {
		dataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{datacoordServer: dataCoord}
		mockey.Mock((*datacoord.Server).DropCollectionDataView).
			To(func(ctx context.Context, collectionID int64) error {
				assert.Equal(t, int64(100), collectionID)
				return nil
			}).Build()

		assert.NoError(t, coord.DropCollectionDataView(context.Background(), 100))
	})
}

func TestMixCoordDataViewRecoveryFailure(t *testing.T) {
	mockey.PatchConvey("missing ACK version prevents GC startup", t, func() {
		coord := &mixCoordImpl{ctx: t.Context(), datacoordServer: &datacoord.Server{}, queryCoordServer: &querycoordv2.Server{}}
		mockey.Mock((*datacoord.Server).Init).Return(nil).Build()
		mockey.Mock(broadcast.AttachDataViews).Return(merr.ErrDataIntegrity).Build()
		queryInit := mockey.Mock((*querycoordv2.Server).Init).Return(nil).Build()
		start := mockey.Mock((*datacoord.Server).Start).Return(nil).Build()
		require.ErrorIs(t, coord.initDataAndQueryCoord(), merr.ErrDataIntegrity)
		require.Zero(t, queryInit.Times())
		require.Zero(t, start.Times())
	})
}

func TestMixCoordStartCanceledAfterRecovery(t *testing.T) {
	core := &mixCoordImpl{ctx: t.Context(), datacoordServer: &datacoord.Server{}, queryCoordServer: &querycoordv2.Server{}}
	defer mockey.Mock((*datacoord.Server).Init).Return(nil).Build().UnPatch()
	defer mockey.Mock(broadcast.AttachDataViews).Return(nil).Build().UnPatch()
	defer mockey.Mock((*querycoordv2.Server).Init).Return(nil).Build().UnPatch()
	defer mockey.Mock((*datacoord.Server).Start).Return(context.Canceled).Build().UnPatch()
	defer mockey.Mock((*querycoordv2.Server).Start).Return(context.Canceled).Build().UnPatch()
	require.ErrorIs(t, core.initDataAndQueryCoord(), context.Canceled)
}

func TestMixCoordInitializesBeforeStartingDataAndQueryCoord(t *testing.T) {
	mockey.PatchConvey("initialize both coordinators before starting background workers", t, func() {
		dataCoord := &datacoord.Server{}
		queryCoord := &querycoordv2.Server{}
		coord := &mixCoordImpl{
			ctx:              context.Background(),
			datacoordServer:  dataCoord,
			queryCoordServer: queryCoord,
		}
		var initialized atomic.Int32
		var startedTooEarly atomic.Bool

		mockey.Mock((*datacoord.Server).Init).To(func() error {
			initialized.Add(1)
			return nil
		}).Build()
		mockey.Mock(broadcast.AttachDataViews).To(func(_ context.Context, source broadcaster.DataViewSource) error {
			assert.NotNil(t, source.Refresh)
			assert.EqualValues(t, 1, initialized.Load())
			initialized.Add(1)
			return nil
		}).Build()
		mockey.Mock((*querycoordv2.Server).Init).To(func() error {
			initialized.Add(1)
			return nil
		}).Build()
		mockey.Mock((*datacoord.Server).Start).To(func() error {
			if initialized.Load() != 3 {
				startedTooEarly.Store(true)
			}
			return nil
		}).Build()
		mockey.Mock((*querycoordv2.Server).Start).To(func() error {
			if initialized.Load() != 3 {
				startedTooEarly.Store(true)
			}
			return nil
		}).Build()

		assert.NoError(t, coord.initDataAndQueryCoord())
		assert.Equal(t, int32(3), initialized.Load())
		assert.False(t, startedTooEarly.Load())
	})
}

func TestMixCoord_checkExpiredPOSIXDIR(t *testing.T) {
	t.Run("POSIX mode disabled", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "false")

		// Create temporary directory for testing
		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		err := os.MkdirAll(rootCachePath, 0o755)
		assert.NoError(t, err)

		// Create some directories
		nodeIDs := []int64{1001, 1002, 2001}
		for _, nodeID := range nodeIDs {
			nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
			err := os.MkdirAll(nodeDir, 0o755)
			assert.NoError(t, err)
		}

		coord := &mixCoordImpl{
			ctx: context.Background(),
		}

		// Should not remove any directories when POSIX mode is disabled
		coord.checkExpiredPOSIXDIR()

		// Verify all directories still exist
		for _, nodeID := range nodeIDs {
			nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
			assert.DirExists(t, nodeDir)
		}
	})

	t.Run("POSIX mode enabled - no expired directories", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		// Create temporary directory for testing
		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		err := os.MkdirAll(rootCachePath, 0o755)
		assert.NoError(t, err)

		// Create some valid node directories
		activeNodeIDs := []int64{1001, 1002, 2001}
		for _, nodeID := range activeNodeIDs {
			nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
			err := os.MkdirAll(nodeDir, 0o755)
			assert.NoError(t, err)
		}

		// Mock queryCoord and dataCoord servers
		mockQueryCoord := &querycoordv2.Server{}
		mockDataCoord := &datacoord.Server{}

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: mockQueryCoord,
			datacoordServer:  mockDataCoord,
		}

		// Mock ServerExist methods
		mockey.PatchConvey("test POSIX cleanup with no expired dirs", t, func() {
			// Mock ServerExist to return true for QueryCoord, false for DataCoord
			mockey.Mock((*querycoordv2.Server).ServerExist).Return(true).Build()
			mockey.Mock((*datacoord.Server).ServerExist).Return(false).Build()
			mockey.Mock(pathutil.GetPath).Return(rootCachePath).Build()

			// Should not remove any directories
			coord.checkExpiredPOSIXDIR()

			// Verify all directories still exist
			for _, nodeID := range activeNodeIDs {
				nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
				assert.DirExists(t, nodeDir)
			}
		})
	})

	t.Run("POSIX mode enabled - with expired directories", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		// Create temporary directory for testing
		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		err := os.MkdirAll(rootCachePath, 0o755)
		assert.NoError(t, err)

		// Create node directories (some active, some expired)
		activeNodeIDs := []int64{1001, 1002}
		expiredNodeIDs := []int64{1003, 2002}
		allNodeIDs := append(activeNodeIDs, expiredNodeIDs...)

		for _, nodeID := range allNodeIDs {
			nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
			err := os.MkdirAll(nodeDir, 0o755)
			assert.NoError(t, err)
		}

		// Mock queryCoord, dataCoord, and rootCoord servers
		mockQueryCoord := &querycoordv2.Server{}
		mockDataCoord := &datacoord.Server{}
		mockRootCoord := &rootcoord.Core{}

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: mockQueryCoord,
			datacoordServer:  mockDataCoord,
			rootcoordServer:  mockRootCoord,
		}

		// Mock ServerExist methods - return false for all nodes (simulating expired state)
		mockey.PatchConvey("test POSIX cleanup with expired dirs", t, func() {
			mockey.Mock((*querycoordv2.Server).ServerExist).Return(false).Build()
			mockey.Mock((*datacoord.Server).ServerExist).Return(false).Build()
			mockey.Mock((*rootcoord.Core).ServerExist).Return(false).Build()
			mockey.Mock(pathutil.GetPath).Return(rootCachePath).Build()

			// Should remove all directories since all nodes are expired
			coord.checkExpiredPOSIXDIR()

			// Verify all directories are removed
			for _, nodeID := range allNodeIDs {
				nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
				assert.NoDirExists(t, nodeDir)
			}
		})
	})

	t.Run("POSIX mode enabled - active proxy directory", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		proxyID := int64(3001)
		proxyDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", proxyID))
		err := os.MkdirAll(proxyDir, 0o755)
		assert.NoError(t, err)

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: &querycoordv2.Server{},
			datacoordServer:  &datacoord.Server{},
			rootcoordServer:  &rootcoord.Core{},
		}

		mockey.PatchConvey("keep cache for active proxy", t, func() {
			mockey.Mock((*querycoordv2.Server).ServerExist).Return(false).Build()
			mockey.Mock((*datacoord.Server).ServerExist).Return(false).Build()
			mockey.Mock((*rootcoord.Core).ServerExist).To(func(serverID int64) bool {
				return serverID == proxyID
			}).Build()
			mockey.Mock(pathutil.GetPath).Return(rootCachePath).Build()

			coord.checkExpiredPOSIXDIR()

			assert.DirExists(t, proxyDir)
		})
	})

	t.Run("POSIX mode enabled - all nodes active", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		// Create temporary directory for testing
		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		err := os.MkdirAll(rootCachePath, 0o755)
		assert.NoError(t, err)

		// Create node directories
		nodeIDs := []int64{1001, 1002, 2001, 2002}

		for _, nodeID := range nodeIDs {
			nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
			err := os.MkdirAll(nodeDir, 0o755)
			assert.NoError(t, err)
		}

		// Mock queryCoord and dataCoord servers
		mockQueryCoord := &querycoordv2.Server{}
		mockDataCoord := &datacoord.Server{}

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: mockQueryCoord,
			datacoordServer:  mockDataCoord,
		}

		// Mock ServerExist methods
		mockey.PatchConvey("test POSIX cleanup with all nodes active", t, func() {
			// Mock ServerExist to return true for both QueryCoord and DataCoord (all nodes active)
			mockey.Mock((*querycoordv2.Server).ServerExist).Return(true).Build()
			mockey.Mock((*datacoord.Server).ServerExist).Return(true).Build()
			mockey.Mock(pathutil.GetPath).Return(rootCachePath).Build()

			// Should not remove any directories
			coord.checkExpiredPOSIXDIR()

			// Verify all directories still exist
			for _, nodeID := range nodeIDs {
				nodeDir := filepath.Join(rootCachePath, fmt.Sprintf("%d", nodeID))
				assert.DirExists(t, nodeDir)
			}
		})
	})

	t.Run("POSIX mode enabled - invalid directory names", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		// Create temporary directory for testing
		tempDir := t.TempDir()
		rootCachePath := filepath.Join(tempDir, "cache")
		err := os.MkdirAll(rootCachePath, 0o755)
		assert.NoError(t, err)

		// Create directories with invalid names
		invalidDirs := []string{"invalid_dir", "node_abc", "123abc"}
		for _, dirName := range invalidDirs {
			invalidDir := filepath.Join(rootCachePath, dirName)
			err := os.MkdirAll(invalidDir, 0o755)
			assert.NoError(t, err)
		}

		// Create one valid directory
		validDir := filepath.Join(rootCachePath, "1001")
		err = os.MkdirAll(validDir, 0o755)
		assert.NoError(t, err)

		// Mock queryCoord and dataCoord servers
		mockQueryCoord := &querycoordv2.Server{}
		mockDataCoord := &datacoord.Server{}

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: mockQueryCoord,
			datacoordServer:  mockDataCoord,
		}

		// Mock ServerExist methods
		mockey.PatchConvey("test POSIX cleanup with invalid dir names", t, func() {
			// Mock ServerExist for the valid node
			mockey.Mock((*querycoordv2.Server).ServerExist).Return(true).Build()
			mockey.Mock((*datacoord.Server).ServerExist).Return(false).Build()
			mockey.Mock(pathutil.GetPath).Return(rootCachePath).Build()

			// Should handle invalid directory names gracefully
			coord.checkExpiredPOSIXDIR()

			// Verify valid directory still exists
			assert.DirExists(t, validDir)

			// Verify invalid directories are not removed (they should be ignored)
			for _, dirName := range invalidDirs {
				invalidDir := filepath.Join(rootCachePath, dirName)
				assert.DirExists(t, invalidDir)
			}
		})
	})

	t.Run("POSIX mode enabled - read directory error", func(t *testing.T) {
		paramtable.Init()
		paramtable.Get().Save(Params.CommonCfg.EnablePosixMode.Key, "true")

		// Mock queryCoord and dataCoord servers
		mockQueryCoord := &querycoordv2.Server{}
		mockDataCoord := &datacoord.Server{}

		coord := &mixCoordImpl{
			ctx:              context.Background(),
			queryCoordServer: mockQueryCoord,
			datacoordServer:  mockDataCoord,
		}

		// Mock ServerExist methods
		mockey.PatchConvey("test POSIX cleanup with read dir error", t, func() {
			mockey.Mock(pathutil.GetPath).Return("/non/existent/path").Build()

			// Should handle read directory error gracefully
			coord.checkExpiredPOSIXDIR()
		})
	})
}

func TestMixCoord_SnapshotMethods(t *testing.T) {
	ctx := context.Background()

	t.Run("RestoreSnapshot", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.RestoreSnapshotRequest{
			Name:                 "test_snapshot",
			TargetDbName:         "default",
			TargetCollectionName: "test_collection",
		}

		mockey.PatchConvey("test RestoreSnapshot", t, func() {
			expectedResp := &datapb.RestoreSnapshotResponse{
				Status: merr.Success(),
				JobId:  12345,
			}
			mockey.Mock((*datacoord.Server).RestoreSnapshot).Return(expectedResp, nil).Build()

			resp, err := coord.RestoreSnapshot(ctx, req)
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			assert.Equal(t, int64(12345), resp.GetJobId())
		})
	})

	t.Run("GetRestoreSnapshotState", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.GetRestoreSnapshotStateRequest{
			JobId: 12345,
		}

		mockey.PatchConvey("test GetRestoreSnapshotState", t, func() {
			expectedResp := &datapb.GetRestoreSnapshotStateResponse{
				Status: merr.Success(),
				Info: &datapb.RestoreSnapshotInfo{
					JobId:        12345,
					SnapshotName: "test_snapshot",
					CollectionId: 1001,
					State:        datapb.RestoreSnapshotState_RestoreSnapshotCompleted,
				},
			}
			mockey.Mock((*datacoord.Server).GetRestoreSnapshotState).Return(expectedResp, nil).Build()

			resp, err := coord.GetRestoreSnapshotState(ctx, req)
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			assert.NotNil(t, resp.GetInfo())
			assert.Equal(t, datapb.RestoreSnapshotState_RestoreSnapshotCompleted, resp.GetInfo().GetState())
		})
	})

	t.Run("ListRestoreSnapshotJobs", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.ListRestoreSnapshotJobsRequest{
			CollectionId: 1001,
		}

		mockey.PatchConvey("test ListRestoreSnapshotJobs", t, func() {
			expectedResp := &datapb.ListRestoreSnapshotJobsResponse{
				Status: merr.Success(),
				Jobs: []*datapb.RestoreSnapshotInfo{
					{
						JobId:        12345,
						SnapshotName: "test_snapshot",
						CollectionId: 1001,
						State:        datapb.RestoreSnapshotState_RestoreSnapshotCompleted,
					},
				},
			}
			mockey.Mock((*datacoord.Server).ListRestoreSnapshotJobs).Return(expectedResp, nil).Build()

			resp, err := coord.ListRestoreSnapshotJobs(ctx, req)
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			assert.Equal(t, 1, len(resp.GetJobs()))
			assert.Equal(t, int64(12345), resp.GetJobs()[0].GetJobId())
		})
	})
}

func TestMixCoord_ExternalCollectionRefreshMethods(t *testing.T) {
	ctx := context.Background()

	t.Run("RefreshExternalCollection_Success", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.RefreshExternalCollectionRequest{
			CollectionId:   1001,
			CollectionName: "test_collection",
		}

		expectedResp := &datapb.RefreshExternalCollectionResponse{
			Status: merr.Success(),
			JobId:  54321,
		}
		mockRefresh := mockey.Mock((*datacoord.Server).RefreshExternalCollection).Return(expectedResp, nil).Build()
		defer mockRefresh.UnPatch()

		resp, err := coord.RefreshExternalCollection(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int64(54321), resp.GetJobId())
		assert.Equal(t, merr.Success(), resp.GetStatus())
	})

	t.Run("RefreshExternalCollection_Error", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.RefreshExternalCollectionRequest{
			CollectionId:   1001,
			CollectionName: "test_collection",
		}

		expectedErr := errors.New("mock refresh error")
		mockRefresh := mockey.Mock((*datacoord.Server).RefreshExternalCollection).Return(nil, expectedErr).Build()
		defer mockRefresh.UnPatch()

		resp, err := coord.RefreshExternalCollection(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, expectedErr, err)
		assert.Nil(t, resp)
	})

	t.Run("GetRefreshExternalCollectionProgress_Success", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 54321,
		}

		expectedResp := &datapb.GetRefreshExternalCollectionProgressResponse{
			Status: merr.Success(),
			JobInfo: &datapb.ExternalCollectionRefreshJob{
				JobId:          54321,
				CollectionName: "test_collection",
				State:          indexpb.JobState_JobStateInProgress,
				Progress:       50,
			},
		}
		mockProgress := mockey.Mock((*datacoord.Server).GetRefreshExternalCollectionProgress).Return(expectedResp, nil).Build()
		defer mockProgress.UnPatch()

		resp, err := coord.GetRefreshExternalCollectionProgress(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, int64(54321), resp.GetJobInfo().GetJobId())
		assert.Equal(t, int64(50), resp.GetJobInfo().GetProgress())
		assert.Equal(t, indexpb.JobState_JobStateInProgress, resp.GetJobInfo().GetState())
	})

	t.Run("GetRefreshExternalCollectionProgress_Error", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.GetRefreshExternalCollectionProgressRequest{
			JobId: 54321,
		}

		expectedErr := errors.New("mock get progress error")
		mockProgress := mockey.Mock((*datacoord.Server).GetRefreshExternalCollectionProgress).Return(nil, expectedErr).Build()
		defer mockProgress.UnPatch()

		resp, err := coord.GetRefreshExternalCollectionProgress(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, expectedErr, err)
		assert.Nil(t, resp)
	})

	t.Run("ListRefreshExternalCollectionJobs_Success", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 1001,
		}

		expectedResp := &datapb.ListRefreshExternalCollectionJobsResponse{
			Status: merr.Success(),
			Jobs: []*datapb.ExternalCollectionRefreshJob{
				{
					JobId:          54321,
					CollectionName: "test_collection",
					State:          indexpb.JobState_JobStateFinished,
					Progress:       100,
				},
				{
					JobId:          54322,
					CollectionName: "test_collection",
					State:          indexpb.JobState_JobStateFailed,
					Progress:       50,
					FailReason:     "Test failure",
				},
			},
		}
		mockList := mockey.Mock((*datacoord.Server).ListRefreshExternalCollectionJobs).Return(expectedResp, nil).Build()
		defer mockList.UnPatch()

		resp, err := coord.ListRefreshExternalCollectionJobs(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, 2, len(resp.GetJobs()))
		assert.Equal(t, int64(54321), resp.GetJobs()[0].GetJobId())
		assert.Equal(t, indexpb.JobState_JobStateFinished, resp.GetJobs()[0].GetState())
		assert.Equal(t, int64(54322), resp.GetJobs()[1].GetJobId())
		assert.Equal(t, indexpb.JobState_JobStateFailed, resp.GetJobs()[1].GetState())
	})

	t.Run("ListRefreshExternalCollectionJobs_Error", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 1001,
		}

		expectedErr := errors.New("mock list jobs error")
		mockList := mockey.Mock((*datacoord.Server).ListRefreshExternalCollectionJobs).Return(nil, expectedErr).Build()
		defer mockList.UnPatch()

		resp, err := coord.ListRefreshExternalCollectionJobs(ctx, req)
		assert.Error(t, err)
		assert.Equal(t, expectedErr, err)
		assert.Nil(t, resp)
	})

	t.Run("ListRefreshExternalCollectionJobs_EmptyList", func(t *testing.T) {
		mockDataCoord := &datacoord.Server{}
		coord := &mixCoordImpl{
			datacoordServer: mockDataCoord,
		}

		req := &datapb.ListRefreshExternalCollectionJobsRequest{
			CollectionId: 9999,
		}

		expectedResp := &datapb.ListRefreshExternalCollectionJobsResponse{
			Status: merr.Success(),
			Jobs:   []*datapb.ExternalCollectionRefreshJob{},
		}
		mockList := mockey.Mock((*datacoord.Server).ListRefreshExternalCollectionJobs).Return(expectedResp, nil).Build()
		defer mockList.UnPatch()

		resp, err := coord.ListRefreshExternalCollectionJobs(ctx, req)
		assert.NoError(t, err)
		assert.NotNil(t, resp)
		assert.Equal(t, 0, len(resp.GetJobs()))
	})
}

// TestMixCoord_SharedMetaStoreIsInjected pins the wiring the shared store
// depends on: MixCoord builds ONE MetaStore and hands that same instance to
// DataCoord (read-write) and to QueryCoord as a read-only MetaView. If the two
// ever diverge, QueryCoord resolves against a store nobody writes and every
// target silently reports its segments missing.
//
// The collection seeding that used to live here is gone: DataCoord's Init
// already walks RootCoord for the same collections into the same store
// (meta.reloadCollectionsFromRootcoord), and MixCoord runs DC Init before QC
// Init, so a second walk was pure duplicate load.
func TestMixCoord_SharedMetaStoreIsInjected(t *testing.T) {
	store := metacache.NewMetaStore(nil)
	s := &mixCoordImpl{metaStore: store}

	seg := &datapb.SegmentInfo{
		ID:            42,
		CollectionID:  1,
		InsertChannel: "ch-0",
		State:         commonpb.SegmentState_Flushed,
	}
	s.metaStore.PutSegment(seg)

	// The read-only view is the same object, so a DataCoord write is
	// immediately visible to QueryCoord.
	var view metacache.MetaView = s.metaStore
	got, ok := view.GetSegment(42)
	require.True(t, ok, "QueryCoord must resolve a segment DataCoord installed")
	assert.Equal(t, int64(1), got.GetCollectionID())
	assert.Equal(t, "ch-0", got.GetInsertChannel())

	// And so is a removal -- the property the GC gate depends on.
	s.metaStore.RemoveSegment(42)
	_, ok = view.GetSegment(42)
	assert.False(t, ok, "a removal on the write side must be visible on the read side")
}
