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

package datanode

import (
	"bytes"
	"context"
	"encoding/base64"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/errors"
	"github.com/minio/minio-go/v7"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus/internal/datanode/importv2"
	"github.com/milvus-io/milvus/internal/datanode/importv3"
	pkcompaction "github.com/milvus-io/milvus/internal/datanode/pkindex/compaction"
	"github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/objstore"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/workerpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// failStore fails every download with a permanent error once gate is closed
// or, when gate is nil, at once.
type failStore struct{ gate chan struct{} }

func (s failStore) UploadFile(context.Context, string, string) error { return nil }

func (s failStore) DownloadFile(ctx context.Context, _, _ string) error {
	if s.gate != nil {
		select {
		case <-s.gate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return errors.Mark(errors.New("absent"), pkindex.ErrCorrupted)
}

func newPKIndexTestNode(t *testing.T, store pkcompaction.Store) *DataNode {
	paramtable.Init()
	ctx := context.Background()
	node := NewDataNode(ctx)
	node.importScheduler = importv2.NewScheduler(importv2.NewTaskManager())
	node.importV3Scheduler = importv3.NewScheduler(node.ctx, nodeTaskCapacity, importv3.NewMetrics(node.GetNodeID()))
	t.Cleanup(node.importV3Scheduler.Close)
	exec, err := pkcompaction.New(ctx, pkcompaction.Config{
		LocalRoot:       filepath.Join(t.TempDir(), "pkc"),
		TerminalTaskTTL: time.Hour,
		TaskSlot:        4,
		Parallelism:     1,
	}, func(context.Context, *indexpb.StorageConfig) (pkcompaction.Store, error) { return store, nil })
	require.NoError(t, err)
	exec.Start()
	node.pkindexCompaction = exec
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	t.Cleanup(func() {
		exec.Close()
		node.cancel()
	})
	return node
}

func pkindexProps(taskID int64) map[string]string {
	p := taskcommon.NewProperties(nil)
	p.AppendClusterID("by-dev")
	p.AppendTaskID(taskID)
	p.AppendType(taskcommon.PKIndexCompaction)
	p.AppendTaskSlot(4)
	p.AppendTaskResource(taskcommon.Resource{CPU: 3, Memory: 99 << 20})
	return p
}

func pkindexCreate(t *testing.T, node *DataNode, req *pkindexpb.CompactionRequest) *commonpb.Status {
	if req.StorageConfig == nil {
		req.StorageConfig = &indexpb.StorageConfig{StorageType: "local"}
	}
	payload, err := proto.Marshal(req)
	require.NoError(t, err)
	status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{
		Properties: pkindexProps(req.GetTaskId()),
		Payload:    payload,
	})
	require.NoError(t, err)
	return status
}

func pkindexQuery(t *testing.T, node *DataNode, taskID int64) (taskcommon.State, string, *pkindexpb.CompactionResult, *commonpb.Status) {
	resp, err := node.QueryTask(context.Background(), &workerpb.QueryTaskRequest{Properties: pkindexProps(taskID)})
	require.NoError(t, err)
	if !merr.Ok(resp.GetStatus()) {
		return taskcommon.None, "", nil, resp.GetStatus()
	}
	props := taskcommon.NewProperties(resp.GetProperties())
	state, err := props.GetTaskState()
	require.NoError(t, err)
	reason := props.GetTaskReason()
	result := &pkindexpb.CompactionResult{}
	require.NoError(t, proto.Unmarshal(resp.GetPayload(), result))
	return state, reason, result, resp.GetStatus()
}

func validPKIndexRequest(taskID int64) *pkindexpb.CompactionRequest {
	return &pkindexpb.CompactionRequest{
		TaskId:         taskID,
		SstBasePath:    "b",
		Inputs:         []*pkindexpb.SSTRef{{Id: 1, Size: 1}},
		OutputIdBegin:  10,
		OutputIdEnd:    12,
		TargetFileSize: 1,
	}
}

func TestPKIndexCompactionTasks(t *testing.T) {
	node := newPKIndexTestNode(t, failStore{})

	assert.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))

	assert.Eventually(t, func() bool {
		state, _, _, _ := pkindexQuery(t, node, 1)
		return state == taskcommon.Failed
	}, 10*time.Second, 10*time.Millisecond)
	state, reason, result, status := pkindexQuery(t, node, 1)
	assert.Equal(t, taskcommon.Failed, state)
	assert.NotEmpty(t, reason)
	assert.False(t, result.GetRetriable())
	assert.True(t, merr.Ok(status))

	state, _, _, status = pkindexQuery(t, node, 2)
	assert.Equal(t, taskcommon.None, state)
	assert.True(t, merr.Ok(status))

	dropStatus, err := node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: pkindexProps(1)})
	require.NoError(t, err)
	assert.True(t, merr.Ok(dropStatus))
	state, _, _, _ = pkindexQuery(t, node, 1)
	assert.Equal(t, taskcommon.None, state)
}

func TestPKIndexCompactionMalformedRequest(t *testing.T) {
	node := newPKIndexTestNode(t, failStore{})
	status := pkindexCreate(t, node, &pkindexpb.CompactionRequest{TaskId: 3, SstBasePath: "b"})
	assert.False(t, merr.Ok(status))
	assert.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
}

func TestPKIndexCompactionCorruptPayload(t *testing.T) {
	node := newPKIndexTestNode(t, failStore{})
	status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{
		Properties: pkindexProps(4),
		Payload:    []byte{0xff},
	})
	require.NoError(t, err)
	assert.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
}

func TestPKIndexCompactionEmptyAddressDefersToStorageFactory(t *testing.T) {
	for _, provider := range []string{"gcp", "gcpnative", "azure", "aws"} {
		t.Run(provider, func(t *testing.T) {
			calls := 0
			cfg := &indexpb.StorageConfig{StorageType: "remote", CloudProvider: provider}
			factory := pkindexStorageFactoryFunc(func(_ context.Context, config *indexpb.StorageConfig) (storage.ChunkManager, error) {
				calls++
				require.True(t, proto.Equal(cfg, config))
				return nil, errors.New("storage factory reached")
			})
			node := newPKIndexFactoryNode(t, factory)
			require.Zero(t, calls, "initialization belongs to task execution")
			req := validPKIndexRequest(1)
			req.StorageConfig = cfg
			require.True(t, merr.Ok(pkindexCreate(t, node, req)))
			require.Eventually(t, func() bool {
				state, _, _, _ := pkindexQuery(t, node, 1)
				return state == taskcommon.Failed
			}, 5*time.Second, time.Millisecond)
			_, reason, result, _ := pkindexQuery(t, node, 1)
			require.Contains(t, reason, "storage factory reached")
			require.True(t, result.GetRetriable())
			require.Equal(t, 1, calls)
		})
	}
}

func TestPKIndexCompactionNotInitialized(t *testing.T) {
	node := newPKIndexTestNode(t, failStore{})
	node.pkindexCompaction = nil
	assert.Equal(t, int64(0), node.pkindexCompactionSlots())
	assert.False(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))
	_, _, _, status := pkindexQuery(t, node, 1)
	assert.False(t, merr.Ok(status))
	dropStatus, err := node.DropTask(context.Background(), &workerpb.DropTaskRequest{Properties: pkindexProps(1)})
	require.NoError(t, err)
	assert.False(t, merr.Ok(dropStatus))
}

func TestPKIndexCompactionQuerySlot(t *testing.T) {
	gate := make(chan struct{})
	node := newPKIndexTestNode(t, failStore{gate: gate})
	ctx := context.Background()

	idle, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
	require.NoError(t, err)
	require.True(t, merr.Ok(idle.GetStatus()))
	require.GreaterOrEqual(t, idle.GetAvailableSlots(), int64(4))

	require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))
	busy, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
	require.NoError(t, err)
	assert.Equal(t, idle.GetAvailableSlots()-4, busy.GetAvailableSlots())
	assert.Equal(t, idle.GetAvailableCpu()-3, busy.GetAvailableCpu())
	assert.Equal(t, max(idle.GetAvailableMemory()-(99<<20), 0), busy.GetAvailableMemory())
	assert.True(t, idle.GetIdle())
	assert.False(t, busy.GetIdle())
	// A second accepted task waits for Parallelism=1 but is already booked.
	require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(2))))
	queued, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
	require.NoError(t, err)
	assert.Equal(t, idle.GetAvailableCpu()-6, queued.GetAvailableCpu())
	assert.Equal(t, max(idle.GetAvailableMemory()-(198<<20), 0), queued.GetAvailableMemory())
	assert.False(t, queued.GetIdle())

	close(gate)
	assert.Eventually(t, func() bool {
		resp, err := node.QuerySlot(ctx, &datapb.QuerySlotRequest{})
		return err == nil && resp.GetAvailableSlots() == idle.GetAvailableSlots() &&
			resp.GetAvailableCpu() == idle.GetAvailableCpu() && resp.GetAvailableMemory() == idle.GetAvailableMemory() && resp.GetIdle()
	}, 10*time.Second, 10*time.Millisecond)
}

type fakeStorageFactory struct {
	calls int
	fn    func() (storage.ChunkManager, error)
}

type cancelStorageFactory struct {
	entered chan struct{}
	exited  chan struct{}
}

func (f *cancelStorageFactory) NewChunkManager(ctx context.Context, _ *indexpb.StorageConfig) (storage.ChunkManager, error) {
	close(f.entered)
	<-ctx.Done()
	close(f.exited)
	return nil, ctx.Err()
}

func TestPKIndexCompactionDropDuringStoreInitialization(t *testing.T) {
	factory := &cancelStorageFactory{make(chan struct{}), make(chan struct{})}
	node := newPKIndexFactoryNode(t, factory)
	require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))
	<-factory.entered
	dropped := make(chan struct{})
	go func() { node.pkindexCompaction.Drop("by-dev", 1); close(dropped) }()
	var blocked bool
	select {
	case <-dropped:
	case <-time.After(time.Second):
		blocked = true
	}
	// Unblock the old implementation too, before test cleanup.
	node.cancel()
	<-factory.exited
	<-dropped
	require.False(t, blocked, "task cancellation must interrupt waiting for task initialization")
}

func (f *fakeStorageFactory) NewChunkManager(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error) {
	f.calls++
	return f.fn()
}

func newPKIndexFactoryNode(t *testing.T, factory StorageFactory) *DataNode {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.LocalStorageCfg.Path.Key, t.TempDir())
	t.Cleanup(func() { pt.Reset(pt.LocalStorageCfg.Path.Key) })

	node := NewDataNode(context.Background())
	node.storageFactory = factory
	node.UpdateStateCode(commonpb.StateCode_Healthy)
	require.NoError(t, node.initPKIndexCompaction())
	require.NotNil(t, node.pkindexCompaction)
	node.pkindexCompaction.Start()
	t.Cleanup(func() {
		node.closePKIndexCompaction()
		node.cancel()
	})
	return node
}

func TestPKIndexCompactionLazyStoreCreationFails(t *testing.T) {
	factory := &fakeStorageFactory{fn: func() (storage.ChunkManager, error) {
		return nil, errors.New("storage unreachable")
	}}
	node := newPKIndexFactoryNode(t, factory)
	require.Zero(t, factory.calls, "Init must not create the chunk manager")

	require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))
	require.Eventually(t, func() bool {
		state, _, _, _ := pkindexQuery(t, node, 1)
		return state == taskcommon.Failed
	}, 10*time.Second, 10*time.Millisecond)
	_, reason, result, status := pkindexQuery(t, node, 1)
	assert.NotEmpty(t, reason)
	assert.True(t, result.GetRetriable())
	assert.True(t, merr.Ok(status))
}

func TestPKIndexCompactionLazyStoreCompacts(t *testing.T) {
	root := t.TempDir()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
	factory := &fakeStorageFactory{fn: func() (storage.ChunkManager, error) { return cm, nil }}
	node := newPKIndexFactoryNode(t, factory)
	require.Zero(t, factory.calls)

	ctx := context.Background()
	// The local chunk manager takes the key as the path.
	base := root + "/sst/1/v"
	var refs []*pkindexpb.SSTRef
	for id, kv := range map[int64][]string{1: {"a", "old", "c", "c"}, 2: {"a", "new", "b", "b"}} {
		dir := t.TempDir()
		w, err := sst.NewWriter(dir, sst.ID(id))
		require.NoError(t, err)
		for i := 0; i+1 < len(kv); i += 2 {
			require.NoError(t, w.Add([]byte(kv[i]), []byte(kv[i+1])))
		}
		info, err := w.Close()
		require.NoError(t, err)
		content, err := os.ReadFile(dir + "/" + sst.FileName(sst.ID(id)))
		require.NoError(t, err)
		require.NoError(t, cm.Write(ctx, pkindex.SSTKey(base, id), content))
		refs = append(refs, &pkindexpb.SSTRef{Id: id, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey, NumEntries: info.NumEntries, TableFormat: uint32(info.TableFormat)})
	}
	// Newer table first.
	if refs[0].GetId() == 1 {
		refs[0], refs[1] = refs[1], refs[0]
	}

	require.True(t, merr.Ok(pkindexCreate(t, node, &pkindexpb.CompactionRequest{
		TaskId: 7, CollectionId: 1, Vchannel: "v", SstBasePath: base, Inputs: refs,
		SortedRunId: 9, OutputIdBegin: 100, OutputIdEnd: 110, TargetFileSize: 1 << 20,
	})))
	require.Eventually(t, func() bool {
		state, _, _, _ := pkindexQuery(t, node, 7)
		return state == taskcommon.Finished
	}, 10*time.Second, 10*time.Millisecond)
	_, _, result, _ := pkindexQuery(t, node, 7)
	require.Len(t, result.GetOutputs(), 1)
	assert.EqualValues(t, 3, result.GetOutputs()[0].GetNumEntries())
	assert.Equal(t, 1, factory.calls)
}

func TestPKIndexCompactionCloseDuringStoreInitialization(t *testing.T) {
	factory := &cancelStorageFactory{make(chan struct{}), make(chan struct{})}
	node := newPKIndexFactoryNode(t, factory)
	require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(1))))
	<-factory.entered
	closed := make(chan struct{})
	go func() { node.closePKIndexCompaction(); close(closed) }()
	select {
	case <-closed:
	case <-time.After(time.Second):
		node.cancel()
		<-closed
		t.Fatal("shutdown did not cancel store initialization")
	}
	<-factory.exited
}

func TestPKIndexStoreInitializationTimeoutAndRecovery(t *testing.T) {
	var stall atomic.Bool
	stall.Store(true)
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if stall.Load() {
			once.Do(func() { close(entered) })
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	defer close(release)
	// Test-only credentials: exercise the real Azure constructor's bucket
	// check, including its retry loop, without accessing a cloud account.
	t.Setenv("AZURE_STORAGE_CONNECTION_STRING", "DefaultEndpointsProtocol=http;AccountName=test;AccountKey=dGVzdA==;BlobEndpoint="+server.URL+";")
	ctx, cancel := context.WithCancel(context.Background())
	var clientCtx context.Context
	calls := 0
	defer cancel()
	timeout := 100 * time.Millisecond
	create := func(ctx context.Context) (storage.ChunkManager, error) {
		calls++
		clientCtx = ctx
		return storage.NewRemoteChunkManager(ctx, &objectstorage.Config{
			CloudProvider: objectstorage.CloudProviderAzure, BucketName: "bucket",
		})
	}
	result := make(chan error, 1)
	go func() { _, err := initializePKIndexStore(ctx, timeout, create); result <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		cancel()
		<-result
		t.Fatal("initialization did not reach the bucket check")
	}
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.True(t, errors.Is(err, pkindex.ErrUnavailable))
	case <-time.After(time.Second):
		cancel()
		<-result
		t.Fatal("stalled initialization did not time out")
	}
	require.Equal(t, 1, calls)
	require.ErrorIs(t, context.Cause(clientCtx), context.DeadlineExceeded)
	stall.Store(false)
	store, err := initializePKIndexStore(ctx, timeout, create)
	require.NoError(t, err)
	require.NotNil(t, store)
	require.Equal(t, 2, calls, "a later task must start a fresh initialization attempt")
	// Credential providers can retain this context. It must remain usable
	// beyond the initialization budget and be canceled when the task ends.
	select {
	case <-clientCtx.Done():
		t.Fatal("successful client's context expired after initialization")
	case <-time.After(2 * timeout):
	}
	cancel()
	require.ErrorIs(t, clientCtx.Err(), context.Canceled)
}

func TestPKIndexStoreRejectsClientReturnedAfterInitializationTimeout(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	calls := 0
	defer cancel()
	timeout := 20 * time.Millisecond
	create := func(ctx context.Context) (storage.ChunkManager, error) {
		calls++
		if calls == 1 {
			<-ctx.Done()
		}
		return cm, nil // a constructor may finish concurrently with cancellation
	}
	store, err := initializePKIndexStore(ctx, timeout, create)
	require.Nil(t, store)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	store, err = initializePKIndexStore(ctx, timeout, create)
	require.NoError(t, err)
	require.NotNil(t, store)
	require.Equal(t, 2, calls)
}

func TestPKIndexCompactionPermanentStoreError(t *testing.T) {
	factory := &fakeStorageFactory{fn: func() (storage.ChunkManager, error) {
		return nil, minio.ErrorResponse{Code: "AccessDenied", Message: "denied"}
	}}
	node := newPKIndexFactoryNode(t, factory)
	for _, id := range []int64{1, 2} {
		require.True(t, merr.Ok(pkindexCreate(t, node, validPKIndexRequest(id))))
		require.Eventually(t, func() bool {
			state, _, _, _ := pkindexQuery(t, node, id)
			return state == taskcommon.Failed
		}, time.Second, time.Millisecond)
		_, reason, result, _ := pkindexQuery(t, node, id)
		require.Contains(t, reason, "denied")
		require.False(t, result.GetRetriable())
	}
	require.Equal(t, 2, factory.calls, "failed initialization must not be cached")
}

func TestPKIndexCompactionQuerySlotUsesPerTaskSlot(t *testing.T) {
	gate := make(chan struct{})
	defer close(gate)
	node := newPKIndexTestNode(t, failStore{gate: gate}) // local cfg.TaskSlot == 4

	createWithSlot := func(cluster string, taskID, slot int64) {
		req := validPKIndexRequest(taskID)
		req.StorageConfig = &indexpb.StorageConfig{StorageType: "local"}
		payload, err := proto.Marshal(req)
		require.NoError(t, err)
		props := taskcommon.NewProperties(nil)
		props.AppendClusterID(cluster)
		props.AppendTaskID(taskID)
		props.AppendType(taskcommon.PKIndexCompaction)
		props.AppendTaskSlot(slot)
		props.AppendTaskResource(taskcommon.Resource{CPU: 1, Memory: 16 << 20})
		status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{
			Properties: props,
			Payload:    payload,
		})
		require.NoError(t, err)
		require.True(t, merr.Ok(status), "%v", status)
	}

	createWithSlot("cluster-a", 1, 2)
	createWithSlot("cluster-b", 2, 7)
	require.EqualValues(t, 9, node.pkindexCompactionSlots())

	// Malformed task_slot property is rejected as an internal protocol error.
	badProps := taskcommon.NewProperties(nil)
	badProps.AppendClusterID("cluster-c")
	badProps.AppendTaskID(3)
	badProps.AppendType(taskcommon.PKIndexCompaction)
	badProps[taskcommon.SlotKey] = "not-a-number"
	badReq := validPKIndexRequest(3)
	badReq.StorageConfig = &indexpb.StorageConfig{StorageType: "local"}
	badPayload, err := proto.Marshal(badReq)
	require.NoError(t, err)
	status, err := node.CreateTask(context.Background(), &workerpb.CreateTaskRequest{Properties: badProps, Payload: badPayload})
	require.NoError(t, err)
	require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
}

func TestPKIndexStorePreservesPermanentErrorWhenTimeoutFires(t *testing.T) {
	ctx := context.Background()
	timeout := 20 * time.Millisecond
	create := func(ctx context.Context) (storage.ChunkManager, error) {
		<-ctx.Done()
		// Mimic retry.Do returning the preserved lastErr (AccessDenied) after the
		// 60s initialization timer cancels ctx.
		return nil, minio.ErrorResponse{Code: "AccessDenied", Message: "access denied"}
	}
	store, err := initializePKIndexStore(ctx, timeout, create)
	require.Nil(t, store)
	require.Error(t, err)
	require.True(t, errors.Is(err, merr.ErrIoPermissionDenied), "expected permanent permission error, got %v", err)
	require.False(t, errors.Is(err, pkindex.ErrUnavailable), "permanent error must not be overwritten with DeadlineExceeded/ErrUnavailable")
	require.NotErrorIs(t, err, context.DeadlineExceeded)
}

type dnTestHookCipher struct {
	mu      sync.Mutex
	ezKeys  map[int64]string
	initErr error
	nextID  int
	edekMap map[string]byte
}

func newDNTestHookCipher() *dnTestHookCipher {
	return &dnTestHookCipher{
		ezKeys:  make(map[int64]string),
		edekMap: make(map[string]byte),
	}
}

func (c *dnTestHookCipher) Init(params map[string]string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.initErr != nil {
		return c.initErr
	}
	if ezStr, ok := params[hookutil.CipherConfigCreateEZ]; ok {
		ezID, err := strconv.ParseInt(ezStr, 10, 64)
		if err != nil {
			return err
		}
		c.ezKeys[ezID] = params[hookutil.CipherConfigUnsafeEZK]
	}
	return nil
}

func (c *dnTestHookCipher) GetEncryptor(ezID, collectionID int64) (hook.Encryptor, []byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ezKeys[ezID] == "" {
		return nil, nil, errors.Newf("ez %d not registered", ezID)
	}
	c.nextID++
	edek := []byte(fmt.Sprintf("dn-edek-%d-%d-%d", ezID, collectionID, c.nextID))
	mask := 0x55 ^ byte(c.nextID)
	if mask == 0 {
		mask = 0x2a
	}
	c.edekMap[string(edek)] = mask
	return dnXORCipher{mask: mask}, edek, nil
}

func (c *dnTestHookCipher) GetDecryptor(ezID, _ int64, safeKey []byte) (hook.Decryptor, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ezKeys[ezID] == "" {
		return nil, errors.Newf("ez %d not registered", ezID)
	}
	mask, ok := c.edekMap[string(safeKey)]
	if !ok {
		return nil, errors.Newf("unknown edek %q", string(safeKey))
	}
	return dnXORCipher{mask: mask}, nil
}

func (c *dnTestHookCipher) GetUnsafeKey(ezID, _ int64) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	k := c.ezKeys[ezID]
	if k == "" {
		return nil
	}
	return []byte(k)
}

type dnXORCipher struct{ mask byte }

func (x dnXORCipher) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain))
	for i, b := range plain {
		out[i] = b ^ x.mask
	}
	return out, nil
}

func (x dnXORCipher) Decrypt(cipher []byte) ([]byte, error) {
	return x.Encrypt(cipher)
}

func TestPKIndexCompactionCMEKRegistrationAndRoundtrip(t *testing.T) {
	const (
		ezID   int64 = 77
		collID int64 = 505
	)

	t.Run("rejects encrypted request without cipher plugin or missing plugin context", func(t *testing.T) {
		restore := hookutil.SetTestCipher(nil)
		defer restore()

		node := newPKIndexTestNode(t, failStore{})

		// Missing plugin_context for positive ez_id.
		reqNoCtx := validPKIndexRequest(1)
		reqNoCtx.CollectionId = collID
		reqNoCtx.EzId = ezID
		status := pkindexCreate(t, node, reqNoCtx)
		require.ErrorIs(t, merr.Error(status), merr.ErrServiceUnavailable)

		// Present plugin_context but cipher plugin is nil.
		reqWithCtx := validPKIndexRequest(2)
		reqWithCtx.CollectionId = collID
		reqWithCtx.EzId = ezID
		reqWithCtx.PluginContext = []*commonpb.KeyValuePair{{
			Key:   hookutil.CipherConfigUnsafeEZK,
			Value: fmt.Sprintf("%d:%s", ezID, base64.StdEncoding.EncodeToString([]byte("raw-ezk"))),
		}}
		status = pkindexCreate(t, node, reqWithCtx)
		require.ErrorIs(t, merr.Error(status), merr.ErrServiceUnavailable)

		// Negative ez_id is rejected.
		reqNeg := validPKIndexRequest(3)
		reqNeg.EzId = -5
		status = pkindexCreate(t, node, reqNeg)
		require.ErrorIs(t, merr.Error(status), merr.ErrServiceInternal)
	})

	t.Run("rejects RPC when RegisterEZsFromPluginContext fails", func(t *testing.T) {
		cipher := newDNTestHookCipher()
		cipher.initErr = errors.New("local ez init failed")
		restore := hookutil.SetTestCipher(cipher)
		defer restore()

		node := newPKIndexTestNode(t, failStore{})
		req := validPKIndexRequest(4)
		req.CollectionId = collID
		req.EzId = ezID
		req.PluginContext = []*commonpb.KeyValuePair{{
			Key:   hookutil.CipherConfigUnsafeEZK,
			Value: fmt.Sprintf("%d:%s", ezID, base64.StdEncoding.EncodeToString([]byte("raw-ezk"))),
		}}
		status := pkindexCreate(t, node, req)
		require.False(t, merr.Ok(status))
	})

	t.Run("cold datanode registers EZ from PluginContext and compacts encrypted SSTs", func(t *testing.T) {
		root := t.TempDir()
		cm := storage.NewLocalChunkManager(objectstorage.RootPath(root))
		base := filepath.Join(root, "pk_index", "505", "sst")

		// Encrypt an input SST using an upstream cipher that knows ezID.
		upstreamCipher := newDNTestHookCipher()
		require.NoError(t, upstreamCipher.Init(map[string]string{
			hookutil.CipherConfigCreateEZ:  strconv.FormatInt(ezID, 10),
			hookutil.CipherConfigUnsafeEZK: base64.StdEncoding.EncodeToString([]byte("raw-ezk")),
		}))
		uploadStore := objstore.New(cm, objstore.WithCipher(pkindex.AdaptHookCipher(upstreamCipher))).
			ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID})

		inDir := t.TempDir()
		w, err := sst.NewWriter(inDir, 1)
		require.NoError(t, err)
		require.NoError(t, w.Add([]byte("dn-secret-pk-001"), []byte("val-1")))
		info, err := w.Close()
		require.NoError(t, err)
		require.NoError(t, uploadStore.UploadFile(context.Background(), pkindex.SSTKey(base, 1), filepath.Join(inDir, sst.FileName(1))))

		// Cold DataNode starts WITHOUT ezID registered in its cipher, sharing edekMap
		// only to unwrap the test EDEK once ezID is registered via PluginContext.
		coldCipher := newDNTestHookCipher()
		coldCipher.edekMap = upstreamCipher.edekMap
		restore := hookutil.SetTestCipher(coldCipher)
		defer restore()

		factory := pkindexStorageFactoryFunc(func(context.Context, *indexpb.StorageConfig) (storage.ChunkManager, error) {
			return cm, nil
		})
		node := newPKIndexFactoryNode(t, factory)
		req := &pkindexpb.CompactionRequest{
			TaskId:         10,
			CollectionId:   collID,
			Vchannel:       "v0",
			SstBasePath:    base,
			Inputs:         []*pkindexpb.SSTRef{{Id: 1, Size: info.Size, MinKey: info.MinKey, MaxKey: info.MaxKey, NumEntries: info.NumEntries, TableFormat: uint32(info.TableFormat)}},
			SortedRunId:    3,
			OutputIdBegin:  20,
			OutputIdEnd:    25,
			TargetFileSize: 1 << 20,
			StorageConfig:  &indexpb.StorageConfig{StorageType: "local"},
			EzId:           ezID,
			PluginContext: []*commonpb.KeyValuePair{{
				Key:   hookutil.CipherConfigUnsafeEZK,
				Value: fmt.Sprintf("%d:%s", ezID, base64.StdEncoding.EncodeToString([]byte("raw-ezk"))),
			}},
		}
		status := pkindexCreate(t, node, req)
		require.True(t, merr.Ok(status), "%v", status)

		require.Eventually(t, func() bool {
			state, _, _, _ := pkindexQuery(t, node, 10)
			return state == taskcommon.Finished
		}, 5*time.Second, 10*time.Millisecond)
		state, _, result, _ := pkindexQuery(t, node, 10)
		require.Equal(t, taskcommon.Finished, state)
		require.Len(t, result.GetOutputs(), 1)

		out := result.GetOutputs()[0]
		raw, err := cm.Read(context.Background(), pkindex.SSTKey(base, out.GetId()))
		require.NoError(t, err)
		require.True(t, bytes.HasPrefix(raw, []byte(pkindex.SSTEnvelopeMagic)))
		require.NotContains(t, string(raw), "dn-secret-pk-001")

		// Verify output decrypts cleanly back to the expected Pebble SST.
		decPath := filepath.Join(t.TempDir(), sst.FileName(sst.ID(out.GetId())))
		coldStore := objstore.New(cm, objstore.WithCipher(pkindex.AdaptHookCipher(coldCipher))).
			ForScope(pkindex.CipherScope{EzID: ezID, CollectionID: collID})
		require.NoError(t, coldStore.DownloadFile(context.Background(), pkindex.SSTKey(base, out.GetId()), decPath))
		r, err := sst.OpenReader(decPath, nil, sst.ExpectSize(out.GetSize()))
		require.NoError(t, err)
		val, found, err := r.Get([]byte("dn-secret-pk-001"))
		require.NoError(t, err)
		require.True(t, found)
		require.Equal(t, []byte("val-1"), val)
		require.NoError(t, r.Close())
	})
}
