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

package rootcoord

import (
	"context"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	metamocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/internal/mocks/mock_storage"
	"github.com/milvus-io/milvus/internal/mocks/streamingcoord/server/mock_broadcaster"
	mockrootcoord "github.com/milvus-io/milvus/internal/rootcoord/mocks"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/registry"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type admissionFileReader struct{ *strings.Reader }

func (r *admissionFileReader) Close() error         { return nil }
func (r *admissionFileReader) Size() (int64, error) { return r.Reader.Size(), nil }

func mockFileResourceBroadcast(t *testing.T, core *Core) *mock_broadcaster.MockBroadcastAPI {
	t.Helper()
	if Params.CommonCfg.FileResourceAllowedPath.GetValue() == "" {
		previous := Params.CommonCfg.FileResourceAllowedPath.SwapTempValue("dict")
		t.Cleanup(func() { Params.CommonCfg.FileResourceAllowedPath.SwapTempValue(previous) })
	}
	if cm, ok := core.storage.(interface {
		On(string, ...interface{}) *mock.Call
	}); ok {
		cm.On("Size", mock.Anything, mock.Anything).Return(int64(1), nil).Maybe()
	}
	if cm, ok := core.storage.(*mock_storage.MockChunkManager); ok {
		cm.EXPECT().Reader(mock.Anything, mock.Anything).RunAndReturn(func(context.Context, string) (storage.FileReader, error) {
			return &admissionFileReader{strings.NewReader("x")}, nil
		}).Maybe()
	}
	if core.meta == nil {
		core.meta = mockrootcoord.NewIMetaTable(t)
	}
	if meta, ok := core.meta.(*mockrootcoord.IMetaTable); ok {
		meta.EXPECT().FindFileResource(mock.Anything, mock.Anything).Return(nil).Maybe()
		meta.EXPECT().PrepareRemoveFileResource(mock.Anything, mock.Anything).
			RunAndReturn(func(_ context.Context, name string) (*internalpb.FileResourceInfo, error) {
				return &internalpb.FileResourceInfo{Id: 100, Name: name}, nil
			}).Maybe()
	}
	if observer, ok := core.fileResourceObserver.(*MockFileResourceObserver); ok {
		observer.EXPECT().Sync().Return(nil).Maybe()
		observer.EXPECT().Notify().Return().Maybe()
	}
	registry.ResetRegistration()
	RegisterDDLCallbacks(core)
	api := mock_broadcaster.NewMockBroadcastAPI(t)
	api.EXPECT().Close().Return().Maybe()
	api.EXPECT().Broadcast(mock.Anything, mock.Anything).
		RunAndReturn(func(ctx context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			require.Empty(t, msg.BroadcastHeader().VChannels)
			require.False(t, msg.IsUnreplicable())
			return &types.BroadcastAppendResult{}, registry.CallMessageAckCallback(ctx, msg, nil)
		}).Maybe()
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).
		To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			require.Equal(t, []message.ResourceKey{message.NewExclusiveClusterResourceKey()}, keys)
			return api, nil
		}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	return api
}

func fileResourceTestMeta(t *testing.T) (*MetaTable, *metamocks.RootCoordCatalog) {
	t.Helper()
	catalog := metamocks.NewRootCoordCatalog(t)
	return &MetaTable{
		catalog:               catalog,
		fileResourceName2Meta: make(map[string]*internalpb.FileResourceInfo),
		fileResourceID2Meta:   make(map[int64]*internalpb.FileResourceInfo),
		fileResourceRefCnt:    make(map[int64]int),
	}, catalog
}

func addFileResourceTestResult(resource *internalpb.FileResourceInfo) message.BroadcastResultAddFileResourceMessageV2 {
	msg := message.NewAddFileResourceMessageBuilderV2().
		WithHeader(&message.AddFileResourceMessageHeader{}).
		WithBody(&message.AddFileResourceMessageBody{Resource: resource}).
		WithControlChannelBroadcast().MustBuildBroadcast()
	return message.BroadcastResultAddFileResourceMessageV2{Message: message.MustAsBroadcastAddFileResourceMessageV2(msg)}
}

func removeFileResourceTestResult(id int64, name string) message.BroadcastResultRemoveFileResourceMessageV2 {
	msg := message.NewRemoveFileResourceMessageBuilderV2().
		WithHeader(&message.RemoveFileResourceMessageHeader{}).
		WithBody(&message.RemoveFileResourceMessageBody{ResourceId: id, Name: name}).
		WithControlChannelBroadcast().MustBuildBroadcast()
	return message.BroadcastResultRemoveFileResourceMessageV2{Message: message.MustAsBroadcastRemoveFileResourceMessageV2(msg)}
}

func TestFileResourceCallbacksNotifyAfterReplay(t *testing.T) {
	ctx := context.Background()
	meta, catalog := fileResourceTestMeta(t)
	resource := &internalpb.FileResourceInfo{Id: 123, Name: "dictionary", Path: "dict/custom.txt"}
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(nil).Once()
	catalog.EXPECT().RemoveFileResource(mock.Anything, resource.Id, uint64(2)).Return(nil).Once()
	core := newTestCore(withMeta(meta))
	observer := NewMockFileResourceObserver(t)
	observer.EXPECT().Notify().Return().Times(4)
	core.SetFileResourceObserver(observer)
	callback := &DDLCallback{Core: core}
	for i := 0; i < 2; i++ {
		require.NoError(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(resource)))
		require.Equal(t, uint64(1), meta.fileResourceVersion)
	}
	for i := 0; i < 2; i++ {
		require.NoError(t, callback.removeFileResourceV2AckCallback(ctx, removeFileResourceTestResult(resource.Id, resource.Name)))
		require.Equal(t, uint64(2), meta.fileResourceVersion)
	}
	require.Empty(t, meta.fileResourceID2Meta)
}

func TestFileResourceCallbacksPreserveIdentity(t *testing.T) {
	ctx := context.Background()
	meta, catalog := fileResourceTestMeta(t)
	callback := &DDLCallback{Core: newTestCore(withMeta(meta))}
	resource := &internalpb.FileResourceInfo{Id: 123, Name: "dictionary", Path: "dict/custom.txt"}
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(nil).Once()
	require.NoError(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(resource)))
	require.NoError(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(resource)))
	require.True(t, proto.Equal(resource, meta.fileResourceID2Meta[123]))

	conflict := &internalpb.FileResourceInfo{Id: 456, Name: resource.Name, Path: resource.Path}
	require.ErrorIs(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(conflict)), merr.ErrServiceInternal)
	conflict = &internalpb.FileResourceInfo{Id: 123, Name: "other", Path: resource.Path}
	require.ErrorIs(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(conflict)), merr.ErrServiceInternal)

	// A delayed remove for an earlier registration cannot delete the current ID.
	require.NoError(t, callback.removeFileResourceV2AckCallback(ctx, removeFileResourceTestResult(122, resource.Name)))
	require.True(t, proto.Equal(resource, meta.fileResourceName2Meta[resource.Name]))
	require.Equal(t, uint64(1), meta.fileResourceVersion)
}

func TestFileResourceCallbackCatalogFailure(t *testing.T) {
	ctx := context.Background()
	meta, catalog := fileResourceTestMeta(t)
	callback := &DDLCallback{Core: newTestCore(withMeta(meta))}
	resource := &internalpb.FileResourceInfo{Id: 123, Name: "dictionary", Path: "dict/custom.txt"}
	failure := merr.Wrap(merr.ErrIoTooManyRequests, "etcd unavailable")
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(failure).Once()
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(nil).Once()
	require.ErrorIs(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(resource)), failure)
	require.Empty(t, meta.fileResourceID2Meta)
	require.Zero(t, meta.fileResourceVersion)
	require.NoError(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(resource)))
	catalog.EXPECT().RemoveFileResource(mock.Anything, resource.Id, uint64(2)).Return(failure).Once()
	catalog.EXPECT().RemoveFileResource(mock.Anything, resource.Id, uint64(2)).Return(nil).Once()
	require.ErrorIs(t, callback.removeFileResourceV2AckCallback(ctx, removeFileResourceTestResult(resource.Id, resource.Name)), failure)
	require.Contains(t, meta.fileResourceID2Meta, resource.Id)
	require.Equal(t, uint64(1), meta.fileResourceVersion)
	require.NoError(t, callback.removeFileResourceV2AckCallback(ctx, removeFileResourceTestResult(resource.Id, resource.Name)))
}

func TestFileResourceSyncFailureAfterBroadcast(t *testing.T) {
	ctx := context.Background()
	meta, catalog := fileResourceTestMeta(t)
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(nil).Once()
	catalog.EXPECT().RemoveFileResource(mock.Anything, int64(123), uint64(2)).Return(nil).Once()
	storage := mock_storage.NewMockChunkManager(t)
	tso := newMockTsoAllocator()
	tso.GenerateTSOF = func(uint32) (uint64, error) { return 123, nil }
	core := newTestCore(withHealthyCode(), withMeta(meta), withStorage(storage), withTsoAllocator(tso))
	observer := NewMockFileResourceObserver(t)
	failure := merr.WrapErrServiceUnavailableMsg("node unavailable")
	observer.EXPECT().Notify().Return().Times(4)
	observer.EXPECT().Sync().Return(failure).Twice()
	core.SetFileResourceObserver(observer)
	mockFileResourceBroadcast(t, core)
	status, err := core.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{Name: "dictionary", Path: "dict/custom.txt"})
	require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrServiceUnavailable)
	require.Contains(t, meta.fileResourceID2Meta, int64(123))
	status, err = core.RemoveFileResource(ctx, &milvuspb.RemoveFileResourceRequest{Name: "dictionary"})
	require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrServiceUnavailable)
	require.Empty(t, meta.fileResourceID2Meta)
}

func TestFileResourceRemoveChecksReferencesBeforeBroadcast(t *testing.T) {
	meta, _ := fileResourceTestMeta(t)
	resource := &internalpb.FileResourceInfo{Id: 123, Name: "dictionary", Path: "dict/custom.txt"}
	meta.fileResourceName2Meta[resource.Name] = resource
	meta.fileResourceID2Meta[resource.Id] = resource
	meta.fileResourceRefCnt[resource.Id] = 1
	core := newTestCore(withHealthyCode(), withMeta(meta))
	api := mockFileResourceBroadcast(t, core)
	status, err := core.RemoveFileResource(context.Background(), &milvuspb.RemoveFileResourceRequest{Name: resource.Name})
	require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrParameterInvalid)
	api.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	removeErr, removed := meta.RemoveFileResource(context.Background(), resource.Name, resource.Id)
	require.ErrorIs(t, removeErr, merr.ErrServiceUnavailable)
	require.False(t, removed)
}

func TestFileResourceAddKeepsMetadataUnchangedBeforeBroadcast(t *testing.T) {
	// An ordinary registration succeeds at the largest configurable read limit.
	previous := Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue("9223372036854775807")
	t.Cleanup(func() { Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue(previous) })
	meta, _ := fileResourceTestMeta(t)
	storage := mock_storage.NewMockChunkManager(t)
	tso := newMockTsoAllocator()
	tso.GenerateTSOF = func(uint32) (uint64, error) { return 123, nil }
	core := newTestCore(withHealthyCode(), withMeta(meta), withStorage(storage), withTsoAllocator(tso))
	api := mockFileResourceBroadcast(t, core)
	api.ExpectedCalls = nil
	api.EXPECT().Close().Return().Twice()
	api.EXPECT().Broadcast(mock.Anything, mock.Anything).RunAndReturn(func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		require.Empty(t, meta.fileResourceID2Meta)
		body := message.MustAsBroadcastAddFileResourceMessageV2(msg).MustBody()
		require.Equal(t, int64(123), body.GetResource().GetId())
		return nil, broadcaster.ErrBroadcastTaskNotCreated
	}).Once()
	status, err := core.AddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{Name: "dictionary", Path: "dict/custom.txt"})
	require.Error(t, merr.CheckRPCCall(status, err))
	require.Empty(t, meta.fileResourceID2Meta)
}

func TestFileResourceRejectsMalformedMetadata(t *testing.T) {
	ctx := context.Background()
	core := newTestCore(withHealthyCode())
	status, err := core.AddFileResource(ctx, &milvuspb.AddFileResourceRequest{Name: "dictionary"})
	require.ErrorIs(t, merr.CheckRPCCall(status, err), merr.ErrParameterMissing)
	callback := &DDLCallback{Core: core}
	require.ErrorIs(t, callback.addFileResourceV2AckCallback(ctx, addFileResourceTestResult(nil)), merr.ErrServiceInternal)
}

func TestFileResourceSizeAdmissionReleasesGuardAndRechecksIdentity(t *testing.T) {
	oldRoot := Params.CommonCfg.FileResourceAllowedPath.SwapTempValue("dict")
	t.Cleanup(func() { Params.CommonCfg.FileResourceAllowedPath.SwapTempValue(oldRoot) })
	Params.Save(Params.CommonCfg.FileResourceMaxFileSize.Key, "100")
	t.Cleanup(func() { Params.Reset(Params.CommonCfg.FileResourceMaxFileSize.Key) })
	meta, catalog := fileResourceTestMeta(t)
	resource := &internalpb.FileResourceInfo{Id: 789, Name: "dictionary", Path: "dict/custom.txt"}
	catalog.EXPECT().SaveFileResource(mock.Anything, resource, uint64(1)).Return(nil).Once()
	guardHeld := false
	storage := mock_storage.NewMockChunkManager(t)
	storage.EXPECT().Size(mock.Anything, resource.Path).
		RunAndReturn(func(ctx context.Context, _ string) (int64, error) {
			require.False(t, guardHeld, "storage I/O must not hold the cluster DDL guard")
			// Another request registers the resource while size admission is in flight.
			require.NoError(t, meta.AddFileResource(ctx, resource))
			return 1000, nil
		}).Once()
	tso := newMockTsoAllocator()
	tso.GenerateTSOF = func(uint32) (uint64, error) {
		t.Fatal("a concurrent registration must retain its resource ID")
		return 0, nil
	}
	core := newTestCore(withMeta(meta), withStorage(storage), withTsoAllocator(tso))
	api := mock_broadcaster.NewMockBroadcastAPI(t)
	api.EXPECT().Close().Run(func() {
		require.True(t, guardHeld, "each guard must be released exactly once")
		guardHeld = false
	}).Return().Twice()
	api.EXPECT().Broadcast(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			require.True(t, guardHeld)
			got := message.MustAsBroadcastAddFileResourceMessageV2(msg).MustBody().GetResource()
			require.True(t, proto.Equal(resource, got))
			return &types.BroadcastAppendResult{}, nil
		}).Once()
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).
		To(func(_ context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			require.False(t, guardHeld)
			require.Equal(t, []message.ResourceKey{message.NewExclusiveClusterResourceKey()}, keys)
			guardHeld = true
			return api, nil
		}).Build()
	t.Cleanup(func() { patch.UnPatch() })
	require.NoError(t, core.broadcastAddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
		Name: resource.Name,
		Path: resource.Path,
	}))
	require.False(t, guardHeld)
}

func TestFileResourceAdmissionChecksActualBytes(t *testing.T) {
	old := Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue("4")
	t.Cleanup(func() { Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue(old) })
	cm := mock_storage.NewMockChunkManager(t)
	var readCtx context.Context
	cm.EXPECT().Size(mock.Anything, "dict/slow.txt").RunAndReturn(func(ctx context.Context, _ string) (int64, error) {
		_, bounded := ctx.Deadline()
		require.True(t, bounded)
		<-ctx.Done()
		return 0, ctx.Err()
	}).Once()
	cm.EXPECT().Size(mock.Anything, "dict/large.txt").Run(func(ctx context.Context, _ string) {
		_, hasDeadline := ctx.Deadline()
		require.True(t, hasDeadline)
		readCtx = ctx
	}).Return(int64(1), nil)
	cm.EXPECT().Reader(mock.Anything, "dict/large.txt").Run(func(ctx context.Context, _ string) {
		require.Same(t, readCtx, ctx)
		Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue("8")
	}).Return(&admissionFileReader{strings.NewReader("SECRET_MARKER")}, nil).Once()
	core := newTestCore(withStorage(cm))
	api := mockFileResourceBroadcast(t, core)
	err := core.broadcastAddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{Name: "large", Path: "dict/large.txt"})
	require.ErrorIs(t, err, merr.ErrParameterTooLarge)
	require.ErrorIs(t, readCtx.Err(), context.Canceled)
	require.NotContains(t, err.Error(), "SECRET_MARKER")
	api.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
	synctest.Test(t, func(t *testing.T) {
		_, err := core.fileResourceAdmissionSize(t.Context(), "dict/slow.txt", 4)
		require.ErrorIs(t, err, context.DeadlineExceeded)
	})
}

func TestFileResourceBuiltinRegistration(t *testing.T) {
	root := &Params.CommonCfg.FileResourceAllowedPath
	maxSize := &Params.CommonCfg.FileResourceMaxFileSize
	defer root.SwapTempValue(root.SwapTempValue("dict"))
	defer maxSize.SwapTempValue(maxSize.SwapTempValue("128m"))
	ctx := context.Background()
	meta, catalog := fileResourceTestMeta(t)
	catalog.EXPECT().SaveFileResource(mock.Anything, mock.Anything, uint64(1)).Return(nil).Once()
	cm := mock_storage.NewMockChunkManager(t)
	tso := newMockTsoAllocator()
	tso.GenerateTSOF = func(uint32) (uint64, error) {
		require.Empty(t, meta.fileResourceID2Meta, "refresh should retain the existing ID")
		return 123, nil
	}
	core := newTestCore(withHealthyCode(), withMeta(meta), withStorage(cm), withTsoAllocator(tso))
	api := mockFileResourceBroadcast(t, core)
	const uri = "builtin://sudachi/20261015"
	req := &milvuspb.AddFileResourceRequest{Name: "dictionary", Path: uri}
	preparations := 0
	patch := mockey.Mock((*fileresource.BuiltinSource).Prepare).
		To(func(source *fileresource.BuiltinSource, _ context.Context, limit int64) error {
			// Each completed request releases two guards. This one must
			// release its first guard before preparing the source.
			api.AssertNumberOfCalls(t, "Close", 2*preparations+1)
			preparations++
			require.Equal(t, "dict/builtin/sudachidict_core-20261015-py3-none-any.whl", source.Path())
			require.Equal(t, int64(128<<20), limit)
			return nil
		}).Build()
	defer patch.UnPatch()

	for _, selector := range []string{uri, "sudachi:20261015"} {
		req.Path = selector
		require.NoError(t, merr.CheckRPCCall(core.AddFileResource(ctx, req)))
		require.Equal(t, selector, req.GetPath())
		resource := meta.FindFileResource(ctx, req.GetName())
		require.Equal(t, int64(123), resource.GetId())
		require.Equal(t, "dict/builtin/sudachidict_core-20261015-py3-none-any.whl", resource.GetPath())
	}
	err := core.broadcastAddFileResource(ctx, &milvuspb.AddFileResourceRequest{Name: req.GetName(), Path: "builtin://kiwi/0.26.0"})
	require.ErrorContains(t, err, "already exists")
	err = core.broadcastAddFileResource(ctx, &milvuspb.AddFileResourceRequest{Name: "other", Path: "builtin://sudachi/latest"})
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Equal(t, 2, preparations)

	// Exercise the real size check, which rejects this refresh before I/O.
	patch.UnPatch()
	maxSize.SwapTempValue("1")
	require.ErrorIs(t, core.broadcastAddFileResource(ctx, req), merr.ErrParameterTooLarge)
	require.Equal(t, int64(123), meta.FindFileResource(ctx, req.GetName()).GetId())
	api.AssertNumberOfCalls(t, "Broadcast", 2)
	require.Empty(t, cm.Calls)
}

func TestFileResourceBuiltinPreparationRechecksName(t *testing.T) {
	root := &Params.CommonCfg.FileResourceAllowedPath
	defer root.SwapTempValue(root.SwapTempValue("dict"))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	meta, catalog := fileResourceTestMeta(t)
	other := &internalpb.FileResourceInfo{Id: 789, Name: "model", Path: "dict/other.txt"}
	catalog.EXPECT().SaveFileResource(mock.Anything, other, uint64(1)).Return(nil).Once()
	core := newTestCore(withMeta(meta), withStorage(mock_storage.NewMockChunkManager(t)))
	api := mockFileResourceBroadcast(t, core)
	req := &milvuspb.AddFileResourceRequest{Name: other.Name, Path: "builtin://kiwi/0.26.0"}
	patch := mockey.Mock((*fileresource.BuiltinSource).Prepare).
		To(func(source *fileresource.BuiltinSource, downloadCtx context.Context, _ int64) error {
			require.Equal(t, "dict/builtin/kiwi_model_v0.26.0_base.tgz", source.Path())
			if ctx.Err() == nil {
				cancel()
				return downloadCtx.Err()
			}
			// A different registration wins the name while the lock is released.
			return meta.AddFileResource(downloadCtx, other)
		}).Build()
	defer patch.UnPatch()
	require.ErrorIs(t, core.broadcastAddFileResource(ctx, req), context.Canceled)
	require.Empty(t, meta.fileResourceID2Meta)
	require.ErrorContains(t, core.broadcastAddFileResource(context.Background(), req), "already exists")
	require.True(t, proto.Equal(other, meta.FindFileResource(context.Background(), other.Name)))
	api.AssertNotCalled(t, "Broadcast", mock.Anything, mock.Anything)
}

func TestFileResourceExistingRegistrationSurvivesPolicyChange(t *testing.T) {
	oldRoot := Params.CommonCfg.FileResourceAllowedPath.SwapTempValue("new-root")
	oldLimit := Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue("1")
	t.Cleanup(func() {
		Params.CommonCfg.FileResourceAllowedPath.SwapTempValue(oldRoot)
		Params.CommonCfg.FileResourceMaxFileSize.SwapTempValue(oldLimit)
	})
	meta, _ := fileResourceTestMeta(t)
	resource := &internalpb.FileResourceInfo{Id: 123, Name: "dictionary", Path: "old-root/custom.txt"}
	meta.fileResourceName2Meta[resource.Name] = resource
	meta.fileResourceID2Meta[resource.Id] = resource
	storage := mock_storage.NewMockChunkManager(t)
	core := newTestCore(withHealthyCode(), withMeta(meta), withStorage(storage))
	api := mockFileResourceBroadcast(t, core)
	api.ExpectedCalls = nil
	api.EXPECT().Close().Return().Times(3)
	api.EXPECT().Broadcast(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			require.True(t, proto.Equal(resource, message.MustAsBroadcastAddFileResourceMessageV2(msg).MustBody().GetResource()))
			return &types.BroadcastAppendResult{}, nil
		}).Once()
	require.NoError(t, core.broadcastAddFileResource(context.Background(), &milvuspb.AddFileResourceRequest{
		Name: resource.Name, Path: resource.Path,
	}))
	for _, req := range []*milvuspb.AddFileResourceRequest{
		{Name: "new-dictionary", Path: resource.Path},
		{Name: resource.Name, Path: "old-root/other.txt"},
	} {
		require.ErrorContains(t, core.broadcastAddFileResource(context.Background(), req), "outside the configured directory")
	}
	require.Empty(t, storage.Calls, "existing registrations and rejected paths must not probe storage")
}
