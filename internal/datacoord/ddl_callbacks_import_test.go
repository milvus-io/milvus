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

package datacoord

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/allocator"
	"github.com/milvus-io/milvus/internal/datacoord/broker"
	"github.com/milvus-io/milvus/internal/datacoord/bulkimport"
	"github.com/milvus-io/milvus/internal/datacoord/ddl"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/distributed/streaming"
	mocks2 "github.com/milvus-io/milvus/internal/mocks"
	snapshotstorage "github.com/milvus-io/milvus/internal/snapshotio/storage"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/balance"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/balancer/channel"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster"
	"github.com/milvus-io/milvus/internal/streamingcoord/server/broadcaster/broadcast"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/types"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/lock"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/timerecord"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
)

func patchSnapshotImportWAL(t *testing.T) {
	t.Helper()
	type snapshotWAL struct{ streaming.WALAccesser }
	control := mockey.Mock((*snapshotWAL).ControlChannel).Return(funcutil.GetControlChannel("snapshot-test")).Build()
	t.Cleanup(func() { control.UnPatch() })
	wal := mockey.Mock(streaming.WAL).Return(&snapshotWAL{}).Build()
	t.Cleanup(func() { wal.UnPatch() })
}

func TestSnapshotPartitionTargetsValidation(t *testing.T) {
	ctx := context.Background()
	type mappingBroker struct{ broker.Broker }
	s := &Server{broker: &mappingBroker{}}
	opts := append(bulkimport.SnapshotImportTestOptions(), &commonpb.KeyValuePair{Key: importutilv2.PartitionMapping, Value: `{"A":"X","B":"Y"}`})
	require.NoError(t, newDDLCallbacks(s).ValidateSnapshotPartitionTargets(ctx, 1, nil, bulkimport.SnapshotImportTestOptions()))
	for _, tc := range []struct {
		name      string
		names     []string
		ids, want []int64
		readErr   error
		wantErr   error
	}{
		{"valid", []string{"Y", "X"}, []int64{100, 200}, []int64{200, 100}, nil, nil},
		{"recreated", []string{"Y", "X"}, []int64{100, 201}, []int64{200, 100}, nil, merr.ErrServiceUnavailable},
		{"dropped", []string{"Y"}, []int64{100}, []int64{200, 100}, nil, merr.ErrServiceUnavailable},
		{"bad_metadata", []string{"Y"}, nil, []int64{200, 100}, nil, merr.ErrServiceInternal},
		{"bad_count", []string{"Y", "X"}, []int64{100, 200}, []int64{200}, nil, merr.ErrServiceInternal},
		{"metadata_error", nil, nil, nil, merr.ErrServiceNotReady, merr.ErrServiceNotReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			show := mockey.Mock((*mappingBroker).ShowPartitions).Return(&milvuspb.ShowPartitionsResponse{PartitionNames: tc.names, PartitionIDs: tc.ids}, tc.readErr).Build()
			defer show.UnPatch()
			err := newDDLCallbacks(s).ValidateSnapshotPartitionTargets(ctx, 1, tc.want, opts)
			if tc.wantErr != nil {
				require.ErrorIs(t, err, tc.wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestBroadcastSnapshotImportMappedPartitions(t *testing.T) {
	patchSnapshotImportWAL(t)
	bulkimport.PatchSnapshotImportInstance(t)
	ctx := context.Background()
	snapshot := bulkimport.SnapshotImportTestData(datapb.SnapshotLayout_SnapshotLayoutReferenced)
	snapshot.Collection.Partitions = map[string]int64{"A": 10, "B": 20}
	snapshot.Segments[0].PartitionId = 20
	for _, segment := range snapshot.Segments {
		segment.ChannelName = "source"
	}
	snapshot.Segments = append(snapshot.Segments, &datapb.SegmentDescription{
		ChannelName: "source", PartitionId: common.AllPartitionsID, SegmentLevel: datapb.SegmentLevel_L0, StorageVersion: storage.StorageV1,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "root/files/delete"}}}},
	})
	validation := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
	defer validation.UnPatch()
	replication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
	defer replication.UnPatch()
	read := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(&datapb.SnapshotMetadata{
		FormatVersion: int32(snapshotstorage.SnapshotFormatVersion), SnapshotInfo: snapshot.SnapshotInfo,
		Collection: snapshot.Collection, Layout: snapshot.Layout,
	}, nil).Build()
	defer read.UnPatch()
	fileValidation := mockey.Mock(snapshotstorage.ValidateExternalSnapshotDataFiles).Return(nil).Build()
	defer fileValidation.UnPatch()
	api := meta.NewMockBroadcastAPIImpl()
	locked := false
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
		locked = true
		return api, nil
	}).Build()
	defer start.UnPatch()
	type mappingBroker struct{ broker.Broker }
	fake := &mappingBroker{}
	describe := mockey.Mock((*mappingBroker).DescribeCollectionInternal).Return(&milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "default", Schema: bulkimport.SnapshotImportTestSchema()}, nil).Build()
	defer describe.UnPatch()
	show := mockey.Mock((*mappingBroker).ShowPartitions).To(func(_ *mappingBroker, _ context.Context, _ int64) (*milvuspb.ShowPartitionsResponse, error) {
		require.True(t, locked, "target IDs must be revalidated under the broadcast lock")
		return &milvuspb.ShowPartitionsResponse{PartitionNames: []string{"X", "Y"}, PartitionIDs: []int64{200, 100}}, nil
	}).Build()
	defer show.UnPatch()
	called := false
	transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).To(func(_ *meta.MockBroadcastAPIImpl, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
		called = true
		decoded := message.MustAsBroadcastImportMessageV1(msg)
		require.Equal(t, []int64{200, 100}, decoded.MustBody().GetPartitionIDs())
		var options importutilv2.Options
		for key, value := range decoded.MustBody().GetOptions() {
			options = append(options, &commonpb.KeyValuePair{Key: key, Value: value})
		}
		files := ddl.ImportFilesFromMessage(decoded.MustBody().GetFiles(), options)
		require.NoError(t, importutilv2.ValidateImportPlan(files, options, nil))
		require.True(t, importutilv2.IsSnapshotPreparation(files))
		require.Equal(t, "s3://source/root/snapshots/1/metadata/2.json", decoded.MustBody().Options[importutilv2.SnapshotSourceURI])
		return &types.BroadcastAppendResult{}, nil
	}).Build()
	defer transport.UnPatch()
	s := &Server{broker: fake, meta: &meta.Meta{ChunkManager: storage.NewLocalChunkManager()}}
	opts := append(bulkimport.SnapshotImportTestOptions(), &commonpb.KeyValuePair{Key: importutilv2.PartitionMapping, Value: `{"A":"X","B":"Y"}`})
	_, _, err := ddlCallbacksForServer(s).BroadcastImport(ctx, 100, []int64{200, 100},
		[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}}, opts, 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
	require.NoError(t, err)
	require.True(t, called)
	require.True(t, api.CloseCalled.Load())
}

func TestBroadcastSnapshotImportMultipleTargetPartitions(t *testing.T) {
	patchSnapshotImportWAL(t)
	ctx := context.Background()
	// Exercise the real broadcast path while replacing external validation,
	// metadata I/O, and WAL transport. Source expansion does not select targets.
	validation := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
	defer validation.UnPatch()
	expansion := mockey.Mock(bulkimport.PrepareSnapshotImportFiles).Return(
		[]*internalpb.ImportFile{{Paths: []string{"root/data/manifest"}}}, bulkimport.SnapshotImportTestOptions(), nil).Build()
	defer expansion.UnPatch()
	replication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
	defer replication.UnPatch()
	api := meta.NewMockBroadcastAPIImpl()
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
	defer start.UnPatch()
	type testBroker struct{ broker.Broker }
	fakeBroker := &testBroker{}
	describe := mockey.Mock((*testBroker).DescribeCollectionInternal).Return(
		&milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "default", Schema: bulkimport.SnapshotImportTestSchema()}, nil).Build()
	defer describe.UnPatch()
	var received []int64
	transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).To(
		func(_ *meta.MockBroadcastAPIImpl, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
			decoded, err := message.AsBroadcastImportMessageV1(msg)
			require.NoError(t, err)
			received = decoded.MustBody().GetPartitionIDs()
			return &types.BroadcastAppendResult{}, nil
		}).Build()
	defer transport.UnPatch()
	server := &Server{broker: fakeBroker}
	partitionIDs := []int64{20, 10}
	_, duplicated, err := newDDLCallbacks(server).BroadcastImport(ctx, 100, partitionIDs,
		[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}},
		bulkimport.SnapshotImportTestOptions(), 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
	require.NoError(t, err)
	require.False(t, duplicated)
	require.Equal(t, partitionIDs, received)
	require.True(t, api.CloseCalled.Load())
	expansion.UnPatch()
	invalidExpansion := mockey.Mock(bulkimport.PrepareSnapshotImportFiles).Return([]*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{
		Version: 5, ManifestPath: packed.MarshalManifestPath("root/data", 1), SourceChannel: "source", SourcePartitionId: 10,
	}}}, bulkimport.SnapshotImportTestOptions(), nil).Build()
	defer invalidExpansion.UnPatch()
	received = nil
	_, _, err = newDDLCallbacks(server).BroadcastImport(ctx, 100, partitionIDs,
		[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}},
		bulkimport.SnapshotImportTestOptions(), 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
	require.ErrorContains(t, err, "lost its shared L0 inventory")
	require.Nil(t, received, "invalid source plans must fail before broadcast")
}

func TestBroadcastImportBoundaryFailures(t *testing.T) {
	patchSnapshotImportWAL(t)
	type boundaryBroker struct{ broker.Broker }
	for _, stage := range []string{"public_options", "prepare", "replication", "partition_targets", "message_size", "auto_id"} {
		t.Run(stage, func(t *testing.T) {
			cause := merr.ErrServiceNotReady
			errFor := func(name string) error {
				if stage == name {
					return cause
				}
				return nil
			}
			opts := bulkimport.SnapshotImportTestOptions()
			files := []*internalpb.ImportFile{{SnapshotSource: &internalpb.SnapshotImportSource{
				Version: 1, ManifestPath: packed.MarshalManifestPath("root/segment", 1),
			}}}
			schema := &schemapb.CollectionSchema{Name: "target", Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			}}
			if stage == "auto_id" {
				opts = nil
				files = []*internalpb.ImportFile{{Paths: []string{"rows.json"}}}
				schema.Fields[0].AutoID = true
			}
			validation := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
			defer validation.UnPatch()
			expansion := mockey.Mock(bulkimport.PrepareSnapshotImportFiles).Return(files, opts, errFor("prepare")).Build()
			defer expansion.UnPatch()
			replication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(errFor("replication")).Build()
			defer replication.UnPatch()
			partitions := mockey.Mock((*ddl.Callbacks).ValidateSnapshotPartitionTargets).Return(errFor("partition_targets")).Build()
			defer partitions.UnPatch()
			size := mockey.Mock(ddl.ValidateSnapshotImportMessageSize).Return(errFor("message_size")).Build()
			defer size.UnPatch()
			api := meta.NewMockBroadcastAPIImpl()
			start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
			defer start.UnPatch()
			describe := mockey.Mock((*boundaryBroker).DescribeCollectionInternal).Return(
				&milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "default", Schema: schema}, nil).Build()
			defer describe.UnPatch()
			transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).To(
				func(_ *meta.MockBroadcastAPIImpl, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					decoded := message.MustAsBroadcastImportMessageV1(msg)
					// The two-phase flow carries no ID range on ImportMsg.
					for _, file := range decoded.MustBody().GetFiles() {
						require.Nil(t, file.GetPreAllocatedAutoIds())
					}
					require.ElementsMatch(t, []string{"v1"}, msg.BroadcastHeader().VChannels)
					return &types.BroadcastAppendResult{}, nil
				}).Build()
			defer transport.UnPatch()
			if stage == "public_options" {
				opts = append(opts, &commonpb.KeyValuePair{Key: importutilv2.SnapshotSourceURI, Value: "s3://source/metadata"})
			}
			type boundaryAllocator struct{ allocator.Allocator }
			s := &Server{meta: &meta.Meta{}, broker: &boundaryBroker{}, allocator: &boundaryAllocator{}}
			_, _, err := ddlCallbacksForServer(s).BroadcastImport(context.Background(), 100, []int64{10}, files,
				opts, 1, []string{"v1"}, "", internalpb.ImportVersion_ImportVersionV2)
			if stage == "auto_id" {
				require.NoError(t, err)
				require.Equal(t, 1, transport.Times())
			} else {
				if stage == "public_options" {
					require.ErrorIs(t, err, merr.ErrImportFailed)
				} else {
					require.ErrorIs(t, err, cause)
				}
				require.Zero(t, transport.Times(), "rejected requests must not reach the WAL")
			}
		})
	}
}

func TestBroadcastSnapshotImportNormalizesEZK(t *testing.T) {
	patchSnapshotImportWAL(t)
	bulkimport.PatchSnapshotImportInstance(t)
	ctx := context.Background()
	validation := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
	defer validation.UnPatch()
	replication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
	defer replication.UnPatch()
	fileValidation := mockey.Mock(snapshotstorage.ValidateExternalSnapshotDataFiles).Return(nil).Build()
	defer fileValidation.UnPatch()
	api := meta.NewMockBroadcastAPIImpl()
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
	defer start.UnPatch()
	type testBroker struct{ broker.Broker }
	fakeBroker := &testBroker{}
	describe := mockey.Mock((*testBroker).DescribeCollectionInternal).Return(
		&milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "default", Schema: bulkimport.SnapshotImportTestSchema()}, nil).Build()
	defer describe.UnPatch()
	server := &Server{broker: fakeBroker, meta: &meta.Meta{ChunkManager: storage.NewLocalChunkManager()}}
	for _, encrypted := range []bool{false, true} {
		name, suppliedEZK := "plaintext", "not-base64"
		if encrypted {
			name, suppliedEZK = "encrypted", bulkimport.SnapshotImportTestEZK(10)
		}
		t.Run(name, func(t *testing.T) {
			encryptionPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(encrypted).Build()
			defer encryptionPatch.UnPatch()
			snapshot := bulkimport.SnapshotImportTestData(datapb.SnapshotLayout_SnapshotLayoutReferenced)
			if encrypted {
				snapshot.Collection.Schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "10"}}
			}
			read := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(&datapb.SnapshotMetadata{
				FormatVersion: int32(snapshotstorage.SnapshotFormatVersion), SnapshotInfo: snapshot.SnapshotInfo,
				Collection: snapshot.Collection, Layout: snapshot.Layout,
			}, nil).Build()
			defer read.UnPatch()
			var received map[string]string
			transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).To(
				func(_ *meta.MockBroadcastAPIImpl, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
					decoded, err := message.AsBroadcastImportMessageV1(msg)
					require.NoError(t, err)
					// Decode the wire body used by ACK/replay, not the original
					// request slice, to verify the durable options boundary.
					restored := &msgpb.ImportMsg{}
					require.NoError(t, proto.Unmarshal(decoded.Payload(), restored))
					received = restored.GetOptions()
					return &types.BroadcastAppendResult{}, nil
				}).Build()
			defer transport.UnPatch()
			options := append(bulkimport.SnapshotImportTestOptions(), &commonpb.KeyValuePair{Key: importutilv2.EZK, Value: suppliedEZK},
				&commonpb.KeyValuePair{Key: importutilv2.AutoCommitKey, Value: "false"})
			_, _, err := newDDLCallbacks(server).BroadcastImport(ctx, 100, []int64{10},
				[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}},
				options, 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
			require.NoError(t, err)
			require.Equal(t, "false", received[importutilv2.AutoCommitKey])
			require.Equal(t, importutilv2.SourceTypeSnapshot, received[importutilv2.SourceType])
			if encrypted {
				require.Equal(t, suppliedEZK, received[importutilv2.EZK])
			} else {
				require.NotContains(t, received, importutilv2.EZK)
			}
			ezk, err := importutilv2.GetEZK(options)
			require.NoError(t, err)
			require.Equal(t, suppliedEZK, ezk, "the original request must not be mutated")
		})
	}
}

func TestBroadcastImportClusterEncryptionGate(t *testing.T) {
	patchSnapshotImportWAL(t)
	bulkimport.PatchSnapshotImportInstance(t)
	ctx := context.Background()
	validation := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
	defer validation.UnPatch()
	replication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
	defer replication.UnPatch()
	fileValidation := mockey.Mock(snapshotstorage.ValidateExternalSnapshotDataFiles).Return(nil).Build()
	defer fileValidation.UnPatch()
	api := meta.NewMockBroadcastAPIImpl()
	start := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
	defer start.UnPatch()
	type testBroker struct{ broker.Broker }
	describe := mockey.Mock((*testBroker).DescribeCollectionInternal).Return(
		&milvuspb.DescribeCollectionResponse{Status: merr.Success(), DbName: "default", Schema: bulkimport.SnapshotImportTestSchema()}, nil).Build()
	defer describe.UnPatch()
	encryptionPatch := mockey.Mock(hookutil.IsClusterEncryptionEnabled).Return(false).Build()
	defer encryptionPatch.UnPatch()

	server := &Server{broker: &testBroker{}, meta: &meta.Meta{ChunkManager: storage.NewLocalChunkManager()}}

	t.Run("rejects encrypted backup import when cluster encryption is disabled", func(t *testing.T) {
		transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).Return(&types.BroadcastAppendResult{}, nil).Build()
		defer transport.UnPatch()
		options := []*commonpb.KeyValuePair{
			{Key: importutilv2.BackupFlag, Value: "true"},
			{Key: importutilv2.EZK, Value: bulkimport.SnapshotImportTestEZK(10)},
		}
		_, _, err := newDDLCallbacks(server).BroadcastImport(ctx, 100, []int64{10},
			[]*internalpb.ImportFile{{Paths: []string{"backup/insert_log"}}},
			options, 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
		require.False(t, merr.IsRetryableErr(err))
		require.Zero(t, transport.Times(), "rejected encrypted import must not be broadcast")
	})

	t.Run("rejects encrypted snapshot import when cluster encryption is disabled", func(t *testing.T) {
		snapshot := bulkimport.SnapshotImportTestData(datapb.SnapshotLayout_SnapshotLayoutReferenced)
		snapshot.Collection.Schema.Properties = []*commonpb.KeyValuePair{{Key: common.EncryptionEzIDKey, Value: "10"}}
		read := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(&datapb.SnapshotMetadata{
			FormatVersion: int32(snapshotstorage.SnapshotFormatVersion), SnapshotInfo: snapshot.SnapshotInfo,
			Collection: snapshot.Collection, Layout: snapshot.Layout,
		}, nil).Build()
		defer read.UnPatch()
		transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).Return(&types.BroadcastAppendResult{}, nil).Build()
		defer transport.UnPatch()

		options := append(bulkimport.SnapshotImportTestOptions(),
			&commonpb.KeyValuePair{Key: importutilv2.EZK, Value: bulkimport.SnapshotImportTestEZK(10)})
		_, _, err := newDDLCallbacks(server).BroadcastImport(ctx, 100, []int64{10},
			[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}},
			options, 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
		require.ErrorIs(t, err, merr.ErrOperationNotSupported)
		require.False(t, merr.IsRetryableErr(err))
		require.Zero(t, transport.Times(), "rejected encrypted snapshot import must not be broadcast")
	})

	t.Run("allows plaintext snapshot import with supplied ezk when cluster encryption is disabled", func(t *testing.T) {
		snapshot := bulkimport.SnapshotImportTestData(datapb.SnapshotLayout_SnapshotLayoutReferenced)
		read := mockey.Mock((*snapshotstorage.SnapshotReader).ReadMetadata).Return(&datapb.SnapshotMetadata{
			FormatVersion: int32(snapshotstorage.SnapshotFormatVersion), SnapshotInfo: snapshot.SnapshotInfo,
			Collection: snapshot.Collection, Layout: snapshot.Layout,
		}, nil).Build()
		defer read.UnPatch()
		var received map[string]string
		transport := mockey.Mock((*meta.MockBroadcastAPIImpl).Broadcast).To(
			func(_ *meta.MockBroadcastAPIImpl, _ context.Context, msg message.BroadcastMutableMessage) (*types.BroadcastAppendResult, error) {
				decoded, err := message.AsBroadcastImportMessageV1(msg)
				require.NoError(t, err)
				received = decoded.MustBody().GetOptions()
				return &types.BroadcastAppendResult{}, nil
			}).Build()
		defer transport.UnPatch()

		options := append(bulkimport.SnapshotImportTestOptions(),
			&commonpb.KeyValuePair{Key: importutilv2.EZK, Value: bulkimport.SnapshotImportTestEZK(10)})
		_, _, err := newDDLCallbacks(server).BroadcastImport(ctx, 100, []int64{10},
			[]*internalpb.ImportFile{{Paths: []string{"s3://source/root/snapshots/1/metadata/2.json"}}},
			options, 1000, []string{"target_v1"}, "", internalpb.ImportVersion_ImportVersionV2)
		require.NoError(t, err)
		require.Equal(t, 1, transport.Times())
		require.NotContains(t, received, importutilv2.EZK)
	})
}

type ImportCallbacksSuite struct {
	suite.Suite
}

func (s *ImportCallbacksSuite) SetupTest() {
	previous := streaming.WAL()
	streaming.SetupNoopWALForTest()
	s.T().Cleanup(func() { streaming.SetWALForTest(previous) })
}

func TestImportCallbacksSuite(t *testing.T) {
	suite.Run(t, new(ImportCallbacksSuite))
}

// newTestMetaWithChunkManager returns a minimal meta carrying a chunk manager,
// which ValidateImportRequest needs to resolve the storage root path when it
// checks caller-supplied import paths against Milvus's internal directories.
func newTestMetaWithChunkManager(t *testing.T) *meta.Meta {
	cm := mocks2.NewChunkManager(t)
	cm.EXPECT().RootPath().Return("files").Maybe()
	return &meta.Meta{ChunkManager: cm}
}

func (s *ImportCallbacksSuite) TestValidateImportRequest_InvalidTimeoutReturnsError() {
	ctx := context.Background()
	server := &Server{}

	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"/test/file1.json"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "invalid_timeout_format"},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, options)

	s.Error(err)
	s.Contains(err.Error(), "timeout")
}

// TestValidateImportRequest_RejectsInternalStoragePath pins the datacoord side
// of the path-confinement gate. ValidateImportFilePaths is covered on its own
// (import_util_test.go), but every path the suite passed here was benign, so
// deleting the call left this package green -- the same wiring standard the
// PreExecute and duplicate-key tests already hold the other two gates to.
func (s *ImportCallbacksSuite) TestValidateImportRequest_RejectsInternalStoragePath() {
	ctx := context.Background()

	server := &Server{
		meta: newTestMetaWithChunkManager(s.T()), // RootPath() == "files"
	}

	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"files/insert_log/1/2/3/100/4"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, options)

	s.Error(err)
	s.True(errors.Is(err, merr.ErrImportFailed))
	s.Contains(err.Error(), "is a Milvus internal storage directory")
}

func (s *ImportCallbacksSuite) TestValidateImportRequest_BalancerGetFailsReturnsError() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return nil, errors.New("balancer not available")
	}).Build()
	defer mockBalance.UnPatch()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"/test/file1.json"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, options)

	s.Error(err)
	s.Contains(err.Error(), "balancer not available")
}

func (s *ImportCallbacksSuite) TestValidateImportRequest_ReplicatingClusterReturnsError() {
	ctx := context.Background()

	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	// Mock GetLatestChannelAssignment to return replicating cluster config
	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: &commonpb.ReplicateConfiguration{
					Clusters: []*commonpb.MilvusCluster{
						{ClusterId: "cluster1"},
						{ClusterId: "cluster2"},
					},
				},
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"/test/file1.json"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, options)

	s.Error(err)
	s.True(errors.Is(err, merr.ErrOperationNotSupported))
	s.Contains(err.Error(), "replicating cluster")
}

func (s *ImportCallbacksSuite) TestValidateImportRequest_ReplicatingClusterEnabledRequiresManualCommit() {
	ctx := context.Background()

	paramtable.Get().Save(paramtable.Get().DataCoordCfg.ImportInReplicatingCluster.Key, "true")
	defer paramtable.Get().Reset(paramtable.Get().DataCoordCfg.ImportInReplicatingCluster.Key)

	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: &commonpb.ReplicateConfiguration{
					Clusters: []*commonpb.MilvusCluster{
						{ClusterId: "cluster1"},
						{ClusterId: "cluster2"},
					},
				},
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		meta:       newTestMetaWithChunkManager(s.T()),
	}
	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"/test/file1.json"}},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
	})
	s.Error(err)
	s.True(errors.Is(err, merr.ErrOperationNotSupported))
	s.Contains(err.Error(), "auto_commit=true")

	err = newDDLCallbacks(server).ValidateImportRequest(ctx, files, []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
		{Key: importutilv2.AutoCommitKey, Value: "false"},
	})
	s.NoError(err)

	// External sources are unsupported even when ordinary replicated imports
	// are enabled and the caller opts into manual commit.
	err = newDDLCallbacks(server).ValidateImportRequest(ctx,
		[]*msgpb.ImportFile{{Id: 1, Paths: []string{"data.json"}}},
		[]*commonpb.KeyValuePair{
			{Key: importutilv2.AutoCommitKey, Value: "false"},
			{Key: importutilv2.StorageEndpoint, Value: "source.example.com"},
			{Key: importutilv2.StorageBucket, Value: "source-bucket"},
			{Key: importutilv2.StorageAccessKeyID, Value: "source-key"},
			{Key: importutilv2.StorageSecretAccessKey, Value: "source-secret"},
		})
	s.ErrorIs(err, merr.ErrOperationNotSupported)
	s.Contains(err.Error(), "external source storage import")
}

func (s *ImportCallbacksSuite) TestValidateImportRequest_SuccessWithValidInput() {
	ctx := context.Background()

	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil, // No replication
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	files := []*msgpb.ImportFile{
		{Id: 1, Paths: []string{"/test/file1.json"}},
	}
	options := []*commonpb.KeyValuePair{
		{Key: "timeout", Value: "300s"},
	}

	err := newDDLCallbacks(server).ValidateImportRequest(ctx, files, options)

	s.NoError(err)
}

// A request that fails ValidateImportRequest is rejected before any broadcast wiring is
// touched -- server.broker is nil here, so reaching it would panic or block. The trigger
// is an unparsable timeout, i.e. a pure function of the request. The job-count limit is
// admission over mutable cluster state rather than a pure function of the request, but
// it runs in the same place -- ValidateImportRequest, before any resource key is taken;
// see TestImportV2_JobLimitStillRejectsANewJob.
func (s *ImportCallbacksSuite) TestBroadcastImport_ValidationFailsReturnsError() {
	ctx := context.Background()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		[]*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}},
		[]*commonpb.KeyValuePair{{Key: "timeout", Value: "not-a-duration"}},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.Error(err)
	s.Contains(err.Error(), "failed to validate import request")
}

func (s *ImportCallbacksSuite) TestBroadcastImport_DescribeCollectionFailsReturnsError() {
	ctx := context.Background()

	// Setup validation to pass
	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil,
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	// Mock the canonical metadata read before file sizing.
	mockBroker := broker.NewMockBroker(s.T())
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(nil, errors.New("collection not found"))

	server := &Server{
		importMeta: &bulkimport.Meta{},
		broker:     mockBroker,
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		[]*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}},
		[]*commonpb.KeyValuePair{{Key: "timeout", Value: "300s"}},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.Error(err)
	s.Contains(err.Error(), "failed to get collection metadata before import preparation")
}

func (s *ImportCallbacksSuite) TestBroadcastImport_StartBroadcastFailsReturnsError() {
	ctx := context.Background()

	// Setup validation to pass
	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil,
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	// Mock broker.DescribeCollectionInternal to return canonical metadata used
	// before acquiring the collection resource key.
	mockBroker := broker.NewMockBroker(s.T())
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
		Schema:         &schemapb.CollectionSchema{Name: "test_collection"},
	}, nil)

	// Mock StartBroadcastWithResourceKeys to fail
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return nil, errors.New("failed to acquire resource lock")
		}).Build()
	defer mockBroadcast.UnPatch()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		broker:     mockBroker,
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		[]*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}},
		[]*commonpb.KeyValuePair{{Key: "timeout", Value: "300s"}},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.Error(err)
	s.Contains(err.Error(), "failed to start broadcast with collection id")
}

func (s *ImportCallbacksSuite) TestBroadcastImport_SecondDescribeCollectionFailsReturnsError() {
	ctx := context.Background()

	// Setup validation to pass
	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil,
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	// Mock StartBroadcastWithResourceKeys to succeed
	mockBroadcastAPI := meta.NewMockBroadcastAPIImpl()
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return mockBroadcastAPI, nil
		}).Build()
	defer mockBroadcast.UnPatch()

	// The pre-lock canonical read succeeds; the revalidation under the
	// collection lock observes that the collection disappeared.
	mockBroker := broker.NewMockBroker(s.T())
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
		Schema:         &schemapb.CollectionSchema{Name: "test_collection"},
	}, nil).Once()
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		Status: merr.Status(merr.ErrCollectionNotFound),
	}, nil).Once()

	server := &Server{
		importMeta: &bulkimport.Meta{},
		broker:     mockBroker,
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		[]*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}},
		[]*commonpb.KeyValuePair{{Key: "timeout", Value: "300s"}},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.Error(err)
	s.True(errors.Is(err, merr.ErrCollectionNotFound))
}

func (s *ImportCallbacksSuite) TestBroadcastImport_BroadcastFailsReturnsError() {
	ctx := context.Background()

	// Setup validation to pass
	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil,
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	// Mock StartBroadcastWithResourceKeys to succeed
	mockBroadcastAPI := meta.NewMockBroadcastAPIImpl()
	mockBroadcastAPI.BroadcastErr = errors.New("broadcast failed")
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return mockBroadcastAPI, nil
		}).Build()
	defer mockBroadcast.UnPatch()

	// Mock broker: once before sizing and once under the collection lock.
	mockBroker := broker.NewMockBroker(s.T())
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
		Schema:         &schemapb.CollectionSchema{Name: "test_collection"},
	}, nil).Times(2)

	server := &Server{
		importMeta: &bulkimport.Meta{},
		broker:     mockBroker,
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		[]*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}},
		[]*commonpb.KeyValuePair{{Key: "timeout", Value: "300s"}},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.Error(err)
	s.Contains(err.Error(), "broadcast failed")
}

func (s *ImportCallbacksSuite) TestBroadcastImport_SuccessWithValidInput() {
	ctx := context.Background()

	// Setup validation to pass
	mockCount := mockey.Mock((*bulkimport.Meta).CountJobBy).To(func(_ *bulkimport.Meta, _ context.Context, _ ...bulkimport.ImportJobFilter) int {
		return 1
	}).Build()
	defer mockCount.UnPatch()

	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	defer mockBalance.UnPatch()

	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{
				ReplicateConfiguration: nil,
			}, nil
		}).Build()
	defer mockAssignment.UnPatch()

	files := []*internalpb.ImportFile{{Id: 1, Paths: []string{"/test/file.json"}}}
	// Acquiring the collection lock happens before any ID range is allocated: the
	// two-phase flow allocates exact per-file ranges after preimport.
	mockBroadcastAPI := meta.NewMockBroadcastAPIImpl()
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(ctx context.Context, keys ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			s.Nil(files[0].GetIdRange())
			return mockBroadcastAPI, nil
		}).Build()
	defer mockBroadcast.UnPatch()

	// Mock broker: once before sizing and once under the collection lock.
	mockBroker := broker.NewMockBroker(s.T())
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "canonical_collection",
		Schema: &schemapb.CollectionSchema{
			Name:    "canonical_collection",
			Version: 2,
			Fields: []*schemapb.FieldSchema{
				{FieldID: int64(common.RowIDField), Name: common.RowIDFieldName},
				{
					FieldID:      common.StartOfUserFieldID,
					Name:         "id",
					DataType:     schemapb.DataType_Int64,
					IsPrimaryKey: true,
					AutoID:       true,
				},
			},
		},
	}, nil).Times(2)

	server := &Server{
		importMeta: &bulkimport.Meta{},
		broker:     mockBroker,
		meta:       newTestMetaWithChunkManager(s.T()),
	}

	_, _, err := newDDLCallbacks(server).BroadcastImport(
		ctx,
		100,
		[]int64{1},
		files,
		[]*commonpb.KeyValuePair{
			{Key: "timeout", Value: "300s"},
		},
		1000,
		[]string{"v1"},
		"",
		internalpb.ImportVersion_ImportVersionV2,
	)

	s.NoError(err)
	s.ElementsMatch([]string{"v1"}, mockBroadcastAPI.CapturedMsg.BroadcastHeader().VChannels)
	msg, err := message.AsBroadcastImportMessageV1(mockBroadcastAPI.CapturedMsg)
	s.NoError(err)
	body, err := msg.Body()
	s.NoError(err)
	s.Equal("canonical_collection", body.GetCollectionName())
	s.Equal(int32(2), body.GetSchema().GetVersion())
	s.Require().Len(body.GetSchema().GetFields(), 1)
	s.Equal(int64(common.StartOfUserFieldID), body.GetSchema().GetFields()[0].GetFieldID())
}

func (s *ImportCallbacksSuite) TestRegisterDDLCallbacks_DoesNotPanic() {
	server := &Server{}

	s.NotPanics(func() {
		RegisterDDLCallbacks(server)
	})
}

// mockBalancerImpl is a mock implementation for balancer.Balancer interface
type mockBalancerImpl struct {
	balancer.Balancer
}

func (m *mockBalancerImpl) GetLatestChannelAssignment() (*channel.WatchChannelAssignmentsCallbackParam, error) {
	// Ensure the function body is long enough for mockey to patch
	result := &channel.WatchChannelAssignmentsCallbackParam{}
	return result, nil
}

func buildRollbackImportBroadcastResult(jobID int64) message.BroadcastResultRollbackImportMessageV2 {
	broadcastMsg := message.NewRollbackImportMessageBuilderV2().
		WithHeader(&message.RollbackImportMessageHeader{JobId: jobID}).
		WithBody(&messagespb.RollbackImportMessageBody{}).
		WithBroadcast([]string{"control_channel"}).
		MustBuildBroadcast()
	return message.BroadcastResultRollbackImportMessageV2{
		Message: message.MustAsSpecializedBroadcastMessage[*message.RollbackImportMessageHeader, *messagespb.RollbackImportMessageBody](broadcastMsg),
		Results: map[string]*message.AppendResult{},
	}
}

func TestCommitImportCallback_BeforeUncommitted_Retry(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:      11,
			State:      internalpb.ImportJobState_Importing,
			AutoCommit: false,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(11))
	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed))

	updatedJob := importMeta.GetJob(ctx, 11)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Importing, updatedJob.GetState())
}

// mockReplicateConfiguration makes getReplicationRole see cfg as the live
// channel assignment for the rest of the test. nil means no replication.
func mockReplicateConfiguration(t *testing.T, cfg *commonpb.ReplicateConfiguration) {
	t.Helper()
	mockBalancer := &mockBalancerImpl{}
	mockBalance := mockey.Mock(balance.GetWithContext).To(func(ctx context.Context) (balancer.Balancer, error) {
		return mockBalancer, nil
	}).Build()
	mockAssignment := mockey.Mock((*mockBalancerImpl).GetLatestChannelAssignment).To(
		func(_ *mockBalancerImpl) (*channel.WatchChannelAssignmentsCallbackParam, error) {
			return &channel.WatchChannelAssignmentsCallbackParam{ReplicateConfiguration: cfg}, nil
		}).Build()
	t.Cleanup(func() {
		mockAssignment.UnPatch()
		mockBalance.UnPatch()
	})
}

// secondaryReplicateConfiguration returns a topology in which this cluster
// is the CDC secondary of "primary-cluster".
func secondaryReplicateConfiguration() *commonpb.ReplicateConfiguration {
	current := Params.CommonCfg.ClusterPrefix.GetValue()
	return &commonpb.ReplicateConfiguration{
		Clusters: []*commonpb.MilvusCluster{
			{ClusterId: "primary-cluster"},
			{ClusterId: current},
		},
		CrossClusterTopology: []*commonpb.CrossClusterTopology{
			{SourceClusterId: "primary-cluster", TargetClusterId: current},
		},
	}
}

func TestCommitImportCallback_MissingJob_PrimaryIsNoOp(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	mockReplicateConfiguration(t, nil)

	// A replayed CommitImport for a job that checkGC already removed must not
	// keep the broadcast task alive: nothing can create that job again.
	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err := callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(13))
	assert.NoError(t, err)
	assert.Nil(t, importMeta.GetJob(ctx, 13))
}

func TestCommitImportCallback_MissingJob_SecondaryRetries(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	mockReplicateConfiguration(t, secondaryReplicateConfiguration())

	// On a secondary the replicated CommitImport can arrive before the local
	// Import ack callback creates the job, so the callback must wait.
	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err := callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(13))
	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed))
	assert.Nil(t, importMeta.GetJob(ctx, 13))

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:      13,
			State:      internalpb.ImportJobState_Uncommitted,
			AutoCommit: false,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err = importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	err = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(13))
	assert.NoError(t, err)

	updatedJob := importMeta.GetJob(ctx, 13)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Committing, updatedJob.GetState())
}

func TestCommitImportCallback_RetryAfterUncommitted(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:      12,
			State:      internalpb.ImportJobState_Importing,
			AutoCommit: false,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(12))
	assert.Error(t, err)

	err = importMeta.UpdateJob(ctx, 12, bulkimport.UpdateJobState(internalpb.ImportJobState_Uncommitted))
	assert.NoError(t, err)

	err = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(12))
	assert.NoError(t, err)

	updatedJob := importMeta.GetJob(ctx, 12)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Committing, updatedJob.GetState())
}

func TestRollbackImportCallback_TransitionToFailed(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)

	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:             2,
			State:             internalpb.ImportJobState_Uncommitted,
			AutoCommit:        false,
			RequestedDiskSize: 1024 * 1024, // nonzero so we can observe release
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err = callbacks.RollbackImportV2AckCallback(ctx, buildRollbackImportBroadcastResult(2))
	assert.NoError(t, err)

	// Segment cleanup is handled by the import inspector's processFailed (covered
	// by ImportInspectorSuite.TestProcessFailed), not by this callback.
	updatedJob := importMeta.GetJob(ctx, 2)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Failed, updatedJob.GetState())
	assert.Equal(t, "aborted by user", updatedJob.GetReason())
	// UpdateJobState(Failed) also releases disk quota and arms GC eligibility.
	assert.EqualValues(t, 0, updatedJob.GetRequestedDiskSize(),
		"Failed transition must release RequestedDiskSize")
	assert.Greater(t, updatedJob.GetCleanupTs(), uint64(0),
		"Failed transition must set CleanupTs for GC eligibility")
}

func TestCommitImportCallback_AfterAbort_NoOp(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)

	// Job already Failed (abort won the race).
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: 3,
			State: internalpb.ImportJobState_Failed,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(3))
	assert.NoError(t, err)

	// UpdateJob skips jobs in Failed state → no-op.
	updatedJob := importMeta.GetJob(ctx, 3)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Failed, updatedJob.GetState())
}

func TestRollbackImportCallback_AfterCommit_NoOp(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)

	// Job already Committing (commit won the race).
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: 4,
			State: internalpb.ImportJobState_Committing,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := importMeta.AddJob(ctx, job)
	assert.NoError(t, err)

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	err = callbacks.RollbackImportV2AckCallback(ctx, buildRollbackImportBroadcastResult(4))
	assert.NoError(t, err)

	// Abort rejected: job already in committed state.
	updatedJob := importMeta.GetJob(ctx, 4)
	assert.NotNil(t, updatedJob)
	assert.Equal(t, internalpb.ImportJobState_Committing, updatedJob.GetState())
}

// TestImportAckCallbacks_CommitVsAbort_Race fires commit and rollback ack
// callbacks concurrently against the same Uncommitted job. In production these
// callbacks are serialized by the broadcaster's exclusive collection-level
// resource-key lock (both CommitImport and RollbackImport are ExclusiveRequired
// on NewExclusiveCollectionNameResourceKey), so this race is unreachable. The
// test documents the invariant from the callback side and provides regression
// coverage against future drift: the job must end in a deterministic terminal
// state (Committing or Failed) without panicking or corrupting meta. Run with
// `-race` to detect any unsynchronized access.
func TestImportAckCallbacks_CommitVsAbort_Race(t *testing.T) {
	for iter := 0; iter < 32; iter++ {
		ctx := context.Background()
		importMeta, _ := bulkimport.NewTestImportMeta(t)

		const jobID int64 = 5
		err := importMeta.AddJob(ctx, &bulkimport.Job{
			ImportJob: &datapb.ImportJob{
				JobID:      jobID,
				State:      internalpb.ImportJobState_Uncommitted,
				AutoCommit: false,
			},
			Tr: timerecord.NewTimeRecorder("race"),
		})
		assert.NoError(t, err)

		callbacks := newDDLCallbacks(&Server{importMeta: importMeta})

		start := make(chan struct{})
		var commitErr, rollbackErr error
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			commitErr = callbacks.CommitImportV2AckCallback(ctx, meta.BuildCommitImportBroadcastResult(jobID))
		}()
		go func() {
			defer wg.Done()
			<-start
			rollbackErr = callbacks.RollbackImportV2AckCallback(ctx, buildRollbackImportBroadcastResult(jobID))
		}()
		close(start)
		wg.Wait()

		assert.NoError(t, commitErr)
		assert.NoError(t, rollbackErr)

		final := importMeta.GetJob(ctx, jobID).GetState()
		assert.Contains(t,
			[]internalpb.ImportJobState{internalpb.ImportJobState_Committing, internalpb.ImportJobState_Failed},
			final, "iter %d: terminal state must be Committing or Failed, got %s", iter, final)
	}
}

func testBroadcastTargetsDataVchannels(t *testing.T, broadcastFn func(*Server, context.Context, bulkimport.ImportJob) error) {
	ctx := context.Background()
	wantVchannels := []string{"by-dev-rootcoord-dml_0_v0", "by-dev-rootcoord-dml_1_v0"}

	// Import messages target the job's data vchannels; the broadcaster adds the
	// control-channel copy that anchors the ack-callback order.
	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(7)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
	}, nil)
	// Only the commit checks that the collection still exists.
	mockBroker.EXPECT().HasCollection(mock.Anything, int64(7)).Return(true, nil).Maybe()

	capture := &meta.CaptureBroadcastAPI{}
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return capture, nil
		}).Build()
	defer mockBroadcast.UnPatch()

	server := &Server{broker: mockBroker}
	server.ddl = newDDLCallbacks(server)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        7,
			CollectionID: 7,
			Vchannels:    wantVchannels,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	err := broadcastFn(server, ctx, job)
	assert.NoError(t, err)
	assert.NotNil(t, capture.Captured, "Broadcast must have been called")
	assert.ElementsMatch(t, wantVchannels, capture.Captured.BroadcastHeader().VChannels,
		"broadcast must target the job's data vchannels; the broadcaster adds the control channel")
}

// TestBroadcastCommitImportMessage_TargetsDataVchannels asserts that the
// CommitImport WAL message is broadcast to the job's data vchannels.
// Control-channel-only broadcasts are dropped by the WAL flusher's
// IsControlChannel guard before reaching the CommitImport case, so the
// message must reach data vchannels for HandleCommitVchannel to run.
func TestBroadcastCommitImportMessage_TargetsDataVchannels(t *testing.T) {
	testBroadcastTargetsDataVchannels(t, (*Server).broadcastCommitImportMessage)
}

// TestBroadcastRollbackImportMessage_TargetsDataVchannels asserts that the
// RollbackImport WAL message is broadcast to the job's data vchannels,
// matching the CommitImport routing.
func TestBroadcastRollbackImportMessage_TargetsDataVchannels(t *testing.T) {
	testBroadcastTargetsDataVchannels(t, (*Server).broadcastRollbackImportMessage)
}

func testBroadcastRequiresVchannels(t *testing.T, broadcastFn func(*Server, context.Context, bulkimport.ImportJob) error) {
	ctx := context.Background()
	server := &Server{}
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        7,
			CollectionID: 7,
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	err := broadcastFn(server, ctx, job)
	assert.Error(t, err)
	// Missing vchannels is internal broadcast state -> ErrImportSysFailed.
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed))
	assert.Contains(t, err.Error(), "job 7 has no vchannels")
}

func TestBroadcastCommitImportMessage_RequiresVchannels(t *testing.T) {
	testBroadcastRequiresVchannels(t, (*Server).broadcastCommitImportMessage)
}

func TestBroadcastRollbackImportMessage_RequiresVchannels(t *testing.T) {
	testBroadcastRequiresVchannels(t, (*Server).broadcastRollbackImportMessage)
}

// newDroppedCollectionBroker returns a broker for collection 7 as RootCoord
// reports it: DescribeCollectionInternal also returns a Dropping collection,
// HasCollection does not. dropped tells whether the collection is gone.
func newDroppedCollectionBroker(t *testing.T, dropped func() bool, hasErr error) *broker.MockBroker {
	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(7)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
	}, nil).Maybe()
	mockBroker.EXPECT().HasCollection(mock.Anything, int64(7)).RunAndReturn(func(context.Context, int64) (bool, error) {
		if hasErr != nil {
			return false, hasErr
		}
		return !dropped(), nil
	}).Maybe()
	return mockBroker
}

// DropCollection releases the collection lock only after its ack callback
// marks the collection Dropping. A commit that acquires the lock afterwards
// goes on only if the job is already Committing or Completed; any other job is
// rejected without broadcasting.
func TestBroadcastCommitImportRejectsDroppedCollection(t *testing.T) {
	for _, tc := range []struct {
		name         string
		droppedFirst bool // the collection is Dropping before the commit starts
		dropOnLock   bool // DropCollection finishes while the commit waits for the lock
		// stateOnLock, if set, is the job state another actor writes
		// while the commit waits for the lock.
		stateOnLock internalpb.ImportJobState
		hasErr      error
		wantErr     error
	}{
		{name: "created"},
		{name: "dropping", droppedFirst: true, wantErr: merr.ErrCollectionNotFound},
		{name: "dropped_while_waiting_for_lock", dropOnLock: true, wantErr: merr.ErrCollectionNotFound},
		{name: "failed_while_waiting_for_lock", dropOnLock: true, stateOnLock: internalpb.ImportJobState_Failed, wantErr: merr.ErrCollectionNotFound},
		{name: "committing_while_waiting_for_lock", dropOnLock: true, stateOnLock: internalpb.ImportJobState_Committing},
		{name: "completed_while_waiting_for_lock", dropOnLock: true, stateOnLock: internalpb.ImportJobState_Completed},
		{name: "existence_check_fails", hasErr: merr.ErrServiceUnavailable, wantErr: merr.ErrServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			importMeta, _ := bulkimport.NewTestImportMeta(t)
			job := &bulkimport.Job{
				ImportJob: &datapb.ImportJob{
					JobID: 8, CollectionID: 7, Vchannels: []string{"v1"},
					State: internalpb.ImportJobState_Uncommitted,
				},
				Tr: timerecord.NewTimeRecorder("test"),
			}
			require.NoError(t, importMeta.AddJob(ctx, job))

			dropped := tc.droppedFirst
			server := &Server{
				broker:     newDroppedCollectionBroker(t, func() bool { return dropped }, tc.hasErr),
				importMeta: importMeta,
			}
			server.ddl = newDDLCallbacks(server)
			capture := &meta.CaptureBroadcastAPI{}
			patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
				func(ctx context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
					if tc.dropOnLock {
						dropped = true
					}
					if tc.stateOnLock != internalpb.ImportJobState_None {
						require.NoError(t, importMeta.UpdateJob(ctx, 8, bulkimport.UpdateJobState(tc.stateOnLock)))
					}
					return capture, nil
				}).Build()
			defer patch.UnPatch()

			err := server.broadcastCommitImportMessage(ctx, job)
			wantState := internalpb.ImportJobState_Uncommitted
			if tc.stateOnLock != internalpb.ImportJobState_None {
				wantState = tc.stateOnLock
			}
			require.Equal(t, wantState, importMeta.GetJob(ctx, 8).GetState())
			if tc.wantErr == nil {
				require.NoError(t, err)
				require.NotNil(t, capture.Captured)
				return
			}
			require.ErrorIs(t, err, tc.wantErr)
			require.Nil(t, capture.Captured)
		})
	}
}

// A 2PC job waits in Uncommitted, the user drops its collection, and then the
// platform (manual) or the import checker (auto) commits it. The commit must
// fail instead of reporting Completed for data no collection exposes, and the
// checker then fails the job.
func TestCommitImportAfterCollectionDrop(t *testing.T) {
	capture := &meta.CaptureBroadcastAPI{}
	patch := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(context.Context, ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return capture, nil
		}).Build()
	defer patch.UnPatch()

	for _, autoCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("auto_commit_%t", autoCommit), func(t *testing.T) {
			ctx := context.Background()
			capture.Captured = nil
			importMeta, _ := bulkimport.NewTestImportMeta(t)
			require.NoError(t, importMeta.AddJob(ctx, &bulkimport.Job{
				ImportJob: &datapb.ImportJob{
					JobID: 8, CollectionID: 7, Vchannels: []string{"v1"},
					State: internalpb.ImportJobState_Uncommitted, AutoCommit: autoCommit,
				},
				Tr: timerecord.NewTimeRecorder("test"),
			}))
			mockBroker := newDroppedCollectionBroker(t, func() bool { return true }, nil)
			server := &Server{broker: mockBroker, importMeta: importMeta, importJobLock: lock.NewKeyLock[int64]()}
			server.ddl = newDDLCallbacks(server)
			server.stateCode.Store(commonpb.StateCode_Healthy)
			var hookErr error
			hookCalled := false
			checker := bulkimport.NewImportChecker(ctx, nil, nil, mockBroker, nil, importMeta, nil, nil, nil, nil,
				bulkimport.ImportCheckerHooks{CommitImport: func(ctx context.Context, job bulkimport.ImportJob) error {
					hookCalled = true
					hookErr = server.broadcastCommitImportMessage(ctx, job)
					return hookErr
				}}).(*bulkimport.Checker)

			if autoCommit {
				checker.CheckUncommittedJob(importMeta.GetJob(ctx, 8))
				require.True(t, hookCalled, "the checker must attempt the auto-commit")
				require.ErrorIs(t, hookErr, merr.ErrCollectionNotFound)
			} else {
				resp, err := server.CommitImport(ctx, &datapb.CommitImportRequest{JobId: 8})
				require.NoError(t, err)
				require.ErrorIs(t, merr.Error(resp), merr.ErrCollectionNotFound)
			}
			require.Nil(t, capture.Captured)
			require.Equal(t, internalpb.ImportJobState_Uncommitted, importMeta.GetJob(ctx, 8).GetState())

			checker.CheckCollection(7, importMeta.GetJobBy(ctx))
			failed := importMeta.GetJob(ctx, 8)
			require.Equal(t, internalpb.ImportJobState_Failed, failed.GetState())
			require.Equal(t, "collection 7 dropped", failed.GetReason())
		})
	}
}

// buildUpdateImportBroadcastResult constructs a BroadcastResult for an
// UpdateImport WAL message, mirroring the commit/rollback builders above.
// A zero timeTick leaves Results empty, so GetMaxTimeTick() == 0.
func buildUpdateImportBroadcastResult(jobID int64, idRanges map[int64]*commonpb.IDRange, timeTick uint64) message.BroadcastResultUpdateImportMessageV2 {
	broadcastMsg := message.NewUpdateImportMessageBuilderV2().
		WithHeader(&message.UpdateImportMessageHeader{CollectionId: 1, JobId: jobID}).
		WithBody(&messagespb.UpdateImportMessageBody{IdRanges: idRanges}).
		WithBroadcast([]string{"v0"}).
		MustBuildBroadcast()
	results := map[string]*message.AppendResult{}
	if timeTick != 0 {
		results["v0"] = &message.AppendResult{TimeTick: timeTick}
	}
	return message.BroadcastResultUpdateImportMessageV2{
		Message: message.MustAsSpecializedBroadcastMessage[*message.UpdateImportMessageHeader, *messagespb.UpdateImportMessageBody](broadcastMsg),
		Results: results,
	}
}

func newIDRangeTestJob(jobID int64, state internalpb.ImportJobState) *bulkimport.Job {
	return &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: jobID,
			State: state,
			Files: []*internalpb.ImportFile{
				{Id: 101, Paths: []string{"a.parquet"}},
				{Id: 102, Paths: []string{"b.parquet"}},
			},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
}

// validIDRangeFileRanges is keyed by the file's position in job.Files, so message
// order is irrelevant.
func validIDRangeFileRanges() map[int64]*commonpb.IDRange {
	return map[int64]*commonpb.IDRange{
		1: {Begin: 1010, End: 1010},
		0: {Begin: 1000, End: 1010},
	}
}

// First delivery applies the ranges by Index and persists the updated job
// through the catalog.
func TestUpdateImportAckCallback_FirstApply(t *testing.T) {
	ctx := context.Background()
	var saved []*datapb.ImportJob
	importMeta := bulkimport.NewCapturingImportMeta(t, &saved)

	job := newIDRangeTestJob(21, internalpb.ImportJobState_PreImporting)
	require.NoError(t, importMeta.AddJob(ctx, job))

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	require.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(21, validIDRangeFileRanges(), 0)))

	got := importMeta.GetJob(ctx, 21)
	require.NotNil(t, got)
	// Applied by file position (the map key), independent of iteration order.
	assert.EqualValues(t, 1000, got.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 1010, got.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 1010, got.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 1010, got.GetFiles()[1].GetIdRange().GetEnd())
	assert.Equal(t, internalpb.ImportJobState_PreImporting, got.GetState(),
		"applying ranges must not move the state machine; the checker gate does")

	// Persisted: the proto handed to the catalog carries the ranges.
	require.NotEmpty(t, saved)
	last := saved[len(saved)-1]
	assert.EqualValues(t, 1000, last.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 1010, last.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 1010, last.GetFiles()[1].GetIdRange().GetBegin())
	assert.EqualValues(t, 1010, last.GetFiles()[1].GetIdRange().GetEnd())
}

// The ack callback applies ranges while the job waits in AssigningIDRange: the
// state is left for the checker to advance.
func TestUpdateImportAckCallback_AppliesInAssigningIDRange(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	job := newIDRangeTestJob(24, internalpb.ImportJobState_AssigningIDRange)
	require.NoError(t, importMeta.AddJob(ctx, job))

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	require.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(24, validIDRangeFileRanges(), 0)))

	got := importMeta.GetJob(ctx, 24)
	require.NotNil(t, got)
	assert.EqualValues(t, 1000, got.GetFiles()[0].GetIdRange().GetBegin())
	assert.EqualValues(t, 1010, got.GetFiles()[0].GetIdRange().GetEnd())
	assert.Equal(t, internalpb.ImportJobState_AssigningIDRange, got.GetState(),
		"applying ranges must not move the state machine; the checker gate does")
}

// At-least-once redelivery of the same message is a clean no-op; a conflicting
// range must never overwrite the first applied one (first-range-wins).
func TestUpdateImportAckCallback_RedeliveryIdempotentAndFirstWins(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	job := newIDRangeTestJob(22, internalpb.ImportJobState_PreImporting)
	require.NoError(t, importMeta.AddJob(ctx, job))
	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})

	// First apply.
	require.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(22, validIDRangeFileRanges(), 0)))

	// Equal redelivery -> nil, nothing changes.
	assert.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(22, validIDRangeFileRanges(), 0)))
	got := importMeta.GetJob(ctx, 22)
	assert.EqualValues(t, 1000, got.GetFiles()[0].GetIdRange().GetBegin())
	assert.Equal(t, internalpb.ImportJobState_PreImporting, got.GetState())

	// Conflicting redelivery (self-consistent, passes protocol checks, but a
	// different range) -> nil, the original range is kept.
	conflicting := map[int64]*commonpb.IDRange{
		0: {Begin: 2000, End: 2010},
		1: {Begin: 2010, End: 2010},
	}
	assert.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(22, conflicting, 0)))
	got = importMeta.GetJob(ctx, 22)
	assert.EqualValues(t, 1000, got.GetFiles()[0].GetIdRange().GetBegin(), "first applied range wins")
	assert.EqualValues(t, 1010, got.GetFiles()[0].GetIdRange().GetEnd())
	assert.EqualValues(t, 1010, got.GetFiles()[1].GetIdRange().GetBegin())
}

// A missing local job is unrecoverable (mid-import join, or a dropped collection whose
// job creation was skipped): the callback WARNs and no-ops immediately so it never pins
// the collection's exclusive lock. The broadcast tick is irrelevant.
func TestUpdateImportAckCallback_JobNotFoundNoOp(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})

	freshTick := tsoutil.ComposeTSByTime(time.Now())
	for _, tick := range []uint64{freshTick, 0} {
		assert.NoError(t, callbacks.UpdateImportAckCallback(ctx,
			buildUpdateImportBroadcastResult(31, validIDRangeFileRanges(), tick)))
	}
	assert.Nil(t, importMeta.GetJob(ctx, 31))
}

// A job at or past the range gate (Failed/Completed/Committing/Uncommitted) is
// a race the callback must not disturb: nil no-op, ranges never applied.
func TestUpdateImportAckCallback_TerminalStatesNoOp(t *testing.T) {
	states := []internalpb.ImportJobState{
		internalpb.ImportJobState_Failed,
		internalpb.ImportJobState_Completed,
		internalpb.ImportJobState_Committing,
		internalpb.ImportJobState_Uncommitted,
	}
	for _, state := range states {
		t.Run(state.String(), func(t *testing.T) {
			ctx := context.Background()
			importMeta, _ := bulkimport.NewTestImportMeta(t)
			job := newIDRangeTestJob(41, state)
			require.NoError(t, importMeta.AddJob(ctx, job))

			callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
			assert.NoError(t, callbacks.UpdateImportAckCallback(ctx,
				buildUpdateImportBroadcastResult(41, validIDRangeFileRanges(), 0)))

			got := importMeta.GetJob(ctx, 41)
			assert.Equal(t, state, got.GetState())
			assert.Nil(t, got.GetFiles()[0].GetIdRange(),
				"ranges must not be applied past the gate")
		})
	}
}

// Protocol violations -- the two clusters disagree on the job's shape -- fail
// the job loudly instead of applying a partial or misaligned range. Failing the
// job is the callback's successful outcome (nil error).
func TestUpdateImportAckCallback_ProtocolViolationsFailJob(t *testing.T) {
	cases := []struct {
		name           string
		idRanges       map[int64]*commonpb.IDRange
		reasonContains []string
	}{
		{
			name:           "file count mismatch",
			idRanges:       map[int64]*commonpb.IDRange{0: {Begin: 1000, End: 1010}},
			reasonContains: []string{"carries 1 file ranges", "job has 2 files"},
		},
		{
			name: "file index out of range",
			idRanges: map[int64]*commonpb.IDRange{
				0: {Begin: 1000, End: 1010},
				2: {Begin: 1010, End: 1010},
			},
			reasonContains: []string{"file index 2 out of range"},
		},
		{
			name: "negative file index",
			idRanges: map[int64]*commonpb.IDRange{
				0:  {Begin: 1000, End: 1010},
				-1: {Begin: 1010, End: 1010},
			},
			reasonContains: []string{"file index -1 out of range"},
		},
		// A duplicate key is not representable in a map, and a decoded map value is never
		// nil (an absent key shows up as a count mismatch), so the two violations a
		// malformed peer can express are the count mismatch and an out-of-range key above.
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			importMeta, _ := bulkimport.NewTestImportMeta(t)
			job := newIDRangeTestJob(51, internalpb.ImportJobState_PreImporting)
			require.NoError(t, importMeta.AddJob(ctx, job))

			callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
			assert.NoError(t, callbacks.UpdateImportAckCallback(ctx,
				buildUpdateImportBroadcastResult(51, tc.idRanges, 0)))

			got := importMeta.GetJob(ctx, 51)
			require.NotNil(t, got)
			assert.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
			for _, sub := range tc.reasonContains {
				assert.Contains(t, got.GetReason(), sub)
			}
		})
	}
}

// A ranged job that reached Uncommitted without ranges counted zero rows locally while the
// peer ranged rows for the same files. The ack must fail it instead of no-op'ing: Uncommitted
// holds no Import task yet, so failing here still prevents the commit from landing an empty
// import against the peer's rows.
func TestUpdateImportAckCallback_UncommittedWithoutRangesFailsJob(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: 26,
			State: internalpb.ImportJobState_Uncommitted,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			}},
			Files: []*internalpb.ImportFile{
				{Id: 101, Paths: []string{"a.parquet"}},
				{Id: 102, Paths: []string{"b.parquet"}},
			},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	require.NoError(t, importMeta.AddJob(ctx, job))

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	require.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(26, validIDRangeFileRanges(), 0)))

	got := importMeta.GetJob(ctx, 26)
	require.NotNil(t, got)
	assert.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
	assert.Contains(t, got.GetReason(), "cross-cluster file divergence")
}

// The producer side of the two-phase flow: per-file ranges (one entry per job file,
// Index == position, range size == that file's post-preimport row count, zero-row
// file gets an empty range) broadcast to the job's data vchannels.
func TestAssignAndBroadcastUpdateImport_MessageShape(t *testing.T) {
	ctx := context.Background()
	wantVchannels := []string{"by-dev-rootcoord-dml_0_v0", "by-dev-rootcoord-dml_1_v0"}
	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(7)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
	}, nil)

	capture := &meta.CaptureBroadcastAPI{}
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			return capture, nil
		}).Build()
	defer mockBroadcast.UnPatch()

	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 1000, 1000 + n, nil
	})

	server := &Server{broker: mockBroker, allocator: alloc}
	server.ddl = newDDLCallbacks(server)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:        9,
			CollectionID: 7,
			Vchannels:    wantVchannels,
			Files: []*internalpb.ImportFile{
				{Id: 101, Paths: []string{"a.parquet"}},
				{Id: 102, Paths: []string{"b.parquet"}},
				{Id: 103, Paths: []string{"c.parquet"}},
			},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}

	// fileRows aligned with job.GetFiles(): 10 rows, 0 rows (empty file), 5 rows.
	require.NoError(t, server.broadcastUpdateImportMessage(ctx, job, []int64{10, 0, 5}))

	require.NotNil(t, capture.Captured, "Broadcast must have been called")
	assert.ElementsMatch(t, wantVchannels, capture.Captured.BroadcastHeader().VChannels,
		"UpdateImport must target the job's data vchannels; the broadcaster adds the control channel")

	msg, err := message.AsBroadcastUpdateImportMessageV2(capture.Captured)
	require.NoError(t, err)
	assert.EqualValues(t, 7, msg.Header().GetCollectionId())
	assert.EqualValues(t, 9, msg.Header().GetJobId())

	idRanges := msg.MustBody().GetIdRanges()
	require.Len(t, idRanges, 3)
	wantRows := []int64{10, 0, 5}
	for i, r := range idRanges {
		assert.EqualValues(t, wantRows[i], r.GetEnd()-r.GetBegin(),
			"key is the position in job.Files; range size == row count (empty for a zero-row file)")
	}
	// Greedy batching: one allocation for the whole 15-id total, contiguous.
	assert.EqualValues(t, idRanges[0].GetEnd(), idRanges[2].GetBegin())
}

// Allocation failure is transient and propagates without any broadcast; a job
// without vchannels can never deliver the message and fails loudly.
func TestAssignAndBroadcastUpdateImport_ErrorPaths(t *testing.T) {
	ctx := context.Background()

	// AllocN failure -> error propagates, nothing is broadcast.
	allocErr := allocator.NewMockAllocator(t)
	allocErr.EXPECT().AllocN(mock.Anything).Return(0, 0, errors.New("rootcoord unavailable"))
	broadcastStarted := false
	mockBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).To(
		func(_ context.Context, _ ...message.ResourceKey) (broadcaster.BroadcastAPI, error) {
			broadcastStarted = true
			return nil, errors.New("must not be reached")
		}).Build()
	defer mockBroadcast.UnPatch()

	server := &Server{allocator: allocErr}
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: 9, CollectionID: 7, Vchannels: []string{"v0"},
			Files: []*internalpb.ImportFile{{Id: 101}},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err := server.broadcastUpdateImportMessage(ctx, job, []int64{10})
	assert.Error(t, err)
	assert.False(t, broadcastStarted, "no broadcast without a successful allocation")

	// No vchannels -> ErrImportSysFailed (same contract as commit/rollback broadcasts).
	alloc := allocator.NewMockAllocator(t)
	alloc.EXPECT().AllocN(mock.Anything).RunAndReturn(func(n int64) (int64, int64, error) {
		return 1000, 1000 + n, nil
	})
	server = &Server{allocator: alloc}
	noVchannelJob := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID: 9, CollectionID: 7,
			Files: []*internalpb.ImportFile{{Id: 101}},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	err = server.broadcastUpdateImportMessage(ctx, noVchannelJob, []int64{10})
	assert.Error(t, err)
	assert.True(t, errors.Is(err, merr.ErrImportSysFailed))
	assert.Contains(t, err.Error(), "job 9 has no vchannels")
	assert.False(t, broadcastStarted)
}

// TestValidateImportRequest_RejectsDuplicateOptionKeys guards the bypass found
// by adversarial review on milvus#51894: every check reads options as a
// repeated KV (first match wins) while the broadcast body folds them into a map
// (last value wins), so [{backup,false},{backup,true}] used to validate as an
// ordinary import -- skipping the ImportBinlog privilege check -- and then
// execute as a binlog import.
func TestValidateImportRequest_RejectsDuplicateOptionKeys(t *testing.T) {
	paramtable.Init()

	s := &Server{}

	err := newDDLCallbacks(s).ValidateImportRequest(context.Background(),
		[]*msgpb.ImportFile{{Paths: []string{"staging/a.json"}}},
		[]*commonpb.KeyValuePair{
			{Key: "backup", Value: "false"},
			{Key: "backup", Value: "true"},
		})

	assert.ErrorIs(t, err, merr.ErrParameterInvalid)
	assert.Contains(t, err.Error(), "backup")
}

// TestImportAckCallback_DropsControlChannelFromJobChannels exercises the real
// ACK-to-job path: the broadcaster's control-channel entry must not become a
// ready data vchannel, while its time tick still contributes to DataTs.
func TestImportAckCallback_DropsControlChannelFromJobChannels(t *testing.T) {
	paramtable.Init()
	type ackAllocator struct{ allocator.Allocator }
	type ackHandler struct{ meta.Handler }
	type ackMeta struct{ bulkimport.ImportMeta }
	allocate := mockey.Mock((*ackAllocator).AllocN).Return(int64(10), int64(11), nil).Build()
	defer allocate.UnPatch()
	getCollection := mockey.Mock((*ackHandler).GetCollection).Return(
		&meta.CollectionInfo{ID: 100, VChannelNames: []string{"vchannel1"}}, nil).Build()
	defer getCollection.UnPatch()
	var saved bulkimport.ImportJob
	saveJob := mockey.Mock((*ackMeta).AddJob).To(func(_ *ackMeta, _ context.Context, job bulkimport.ImportJob) error {
		saved = job
		return nil
	}).Build()
	defer saveJob.UnPatch()

	const cchannel = "by-dev-rootcoord-dml_0_vcchan"
	broadcastMsg := message.NewImportMessageBuilderV1().
		WithHeader(&message.ImportMessageHeader{}).
		WithBody(&msgpb.ImportMsg{
			CollectionID: 100,
			JobID:        1,
		}).
		WithBroadcast([]string{"vchannel1"}).
		MustBuildBroadcast().
		OverwriteBroadcastHeader(1)
	broadcastMsg = message.WithBroadcastControlChannel(broadcastMsg, cchannel)
	result := message.BroadcastResultImportMessageV1{
		Message: message.MustAsSpecializedBroadcastMessage[*message.ImportMessageHeader, *msgpb.ImportMsg](broadcastMsg),
		Results: map[string]*message.AppendResult{
			"vchannel1": {TimeTick: 100},
			cchannel:    {TimeTick: 200},
		},
	}

	server := &Server{allocator: &ackAllocator{}, handler: &ackHandler{}, importMeta: &ackMeta{}}
	server.stateCode.Store(commonpb.StateCode_Healthy)
	callbacks := newDDLCallbacks(server)
	require.NoError(t, callbacks.ImportV1AckCallback(context.Background(), result))
	require.NotNil(t, saved)
	assert.Equal(t, int64(1), saved.GetJobID())
	assert.Equal(t, internalpb.ImportJobState_Pending, saved.GetState())
	assert.Equal(t, []string{"vchannel1"}, saved.GetReadyVchannels())
	assert.Equal(t, uint64(200), saved.GetDataTs())
}

// TestUpdateImportAckCallback_V3JobUncommittedWithoutRangesFailsJob pins the V3
// range gate: a V3 job always needs exact ranges (no version-gate / no
// local-allocator fallback), so an UpdateImport that finds it in Uncommitted
// with no local ranges signals cross-cluster file divergence and must fail it.
func TestUpdateImportAckCallback_V3JobUncommittedWithoutRangesFailsJob(t *testing.T) {
	ctx := context.Background()
	importMeta, _ := bulkimport.NewTestImportMeta(t)
	job := &bulkimport.Job{
		ImportJob: &datapb.ImportJob{
			JobID:   27,
			State:   internalpb.ImportJobState_Uncommitted,
			Version: internalpb.ImportVersion_ImportVersionV3,
			Schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
				{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true, AutoID: true},
			}},
			Files: []*internalpb.ImportFile{
				{Id: 101, Paths: []string{"a.parquet"}},
				{Id: 102, Paths: []string{"b.parquet"}},
			},
		},
		Tr: timerecord.NewTimeRecorder("test"),
	}
	require.NoError(t, importMeta.AddJob(ctx, job))

	callbacks := newDDLCallbacks(&Server{importMeta: importMeta})
	require.NoError(t, callbacks.UpdateImportAckCallback(ctx,
		buildUpdateImportBroadcastResult(27, validIDRangeFileRanges(), 0)))

	got := importMeta.GetJob(ctx, 27)
	require.NotNil(t, got)
	assert.Equal(t, internalpb.ImportJobState_Failed, got.GetState())
	assert.Contains(t, got.GetReason(), "cross-cluster file divergence")
}

func TestBroadcastImport_RejectsChangedCanonicalSnapshot(t *testing.T) {
	patchSnapshotImportWAL(t)
	ctx := context.Background()
	validate := mockey.Mock((*ddl.Callbacks).ValidateImportRequest).Return(nil).Build()
	defer validate.UnPatch()
	validateReplication := mockey.Mock((*ddl.Callbacks).ValidateImportReplication).Return(nil).Build()
	defer validateReplication.UnPatch()

	api := meta.NewMockBroadcastAPIImpl()
	startBroadcast := mockey.Mock(broadcast.StartBroadcastWithResourceKeys).Return(api, nil).Build()
	defer startBroadcast.UnPatch()

	mockBroker := broker.NewMockBroker(t)
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
		Schema:         &schemapb.CollectionSchema{Name: "test_collection", Version: 1},
	}, nil).Once()
	mockBroker.EXPECT().DescribeCollectionInternal(mock.Anything, int64(100)).Return(&milvuspb.DescribeCollectionResponse{
		DbName:         "test_db",
		CollectionName: "test_collection",
		Schema:         &schemapb.CollectionSchema{Name: "test_collection", Version: 2},
	}, nil).Once()

	server := &Server{broker: mockBroker}
	_, _, err := ddlCallbacksForServer(server).BroadcastImport(ctx, 100, nil, nil, nil, 1000, []string{"v1"}, "", internalpb.ImportVersion_ImportVersionV2)
	require.Error(t, err)
	assert.ErrorIs(t, err, merr.ErrServiceUnavailable)
	assert.Nil(t, api.CapturedMsg)
}
