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

package milvusclient

import (
	"context"
	"fmt"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus/client/v3/internal/merr"
)

type SnapshotSuite struct {
	MockSuiteBase
}

type snapshotServiceClientStub struct {
	milvuspb.MilvusServiceClient
}

// Keep the legacy test server compatible with the new RPCs. The batch tests
// patch the client interface directly, without generating new expectations.
func (*MilvusServiceServer) CreateAllSnapshots(ctx context.Context, req *milvuspb.CreateAllSnapshotsRequest) (*milvuspb.CreateAllSnapshotsResponse, error) {
	return (&milvuspb.UnimplementedMilvusServiceServer{}).CreateAllSnapshots(ctx, req)
}

func (*MilvusServiceServer) GetCreateAllSnapshotsState(ctx context.Context, req *milvuspb.GetCreateAllSnapshotsStateRequest) (*milvuspb.GetCreateAllSnapshotsStateResponse, error) {
	return (&milvuspb.UnimplementedMilvusServiceServer{}).GetCreateAllSnapshotsState(ctx, req)
}

func (s *SnapshotSuite) TestCreateSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		description := "test snapshot description"

		s.mock.EXPECT().CreateSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.CreateSnapshotRequest) (*commonpb.Status, error) {
			s.Equal(collectionName, req.GetCollectionName())
			s.Equal(snapshotName, req.GetName())
			s.Equal(description, req.GetDescription())
			return &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil
		}).Once()

		opt := NewCreateSnapshotOption(snapshotName, collectionName).
			WithDescription(description)
		err := s.client.CreateSnapshot(ctx, opt)
		s.NoError(err)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))

		s.mock.EXPECT().CreateSnapshot(mock.Anything, mock.Anything).Return(nil, errors.New("mocked error")).Once()

		opt := NewCreateSnapshotOption(snapshotName, collectionName)
		err := s.client.CreateSnapshot(ctx, opt)
		s.Error(err)
	})

	s.Run("nil option", func() {
		err := s.client.CreateSnapshot(ctx, nil)
		s.Error(err)
	})
}

func (s *SnapshotSuite) TestDropSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))

		s.mock.EXPECT().DropSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DropSnapshotRequest) (*commonpb.Status, error) {
			s.Equal(snapshotName, req.GetName())
			s.Equal(collectionName, req.GetCollectionName())
			return &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success}, nil
		}).Once()

		opt := NewDropSnapshotOption(snapshotName, collectionName)
		err := s.client.DropSnapshot(ctx, opt)
		s.NoError(err)
	})

	s.Run("failure", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))

		s.mock.EXPECT().DropSnapshot(mock.Anything, mock.Anything).Return(nil, errors.New("mocked error")).Once()

		opt := NewDropSnapshotOption(snapshotName, collectionName)
		err := s.client.DropSnapshot(ctx, opt)
		s.Error(err)
	})

	s.Run("nil option", func() {
		err := s.client.DropSnapshot(ctx, nil)
		s.Error(err)
	})
}

func (s *SnapshotSuite) TestListSnapshots() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		expectedSnapshots := []string{"snapshot1", "snapshot2", "snapshot3"}
		dbName := "test_db"
		collectionName := "test_collection"

		s.mock.EXPECT().ListSnapshots(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ListSnapshotsRequest) (*milvuspb.ListSnapshotsResponse, error) {
			s.Equal(dbName, req.GetDbName())
			s.Equal(collectionName, req.GetCollectionName())
			return &milvuspb.ListSnapshotsResponse{
				Status:    merr.Success(),
				Snapshots: expectedSnapshots,
			}, nil
		}).Once()

		opt := NewListSnapshotsOption(collectionName).
			WithDbName(dbName)
		snapshots, err := s.client.ListSnapshots(ctx, opt)
		s.NoError(err)
		s.Equal(expectedSnapshots, snapshots)
	})

	s.Run("service error", func() {
		s.mock.EXPECT().ListSnapshots(mock.Anything, mock.Anything).Return(nil, errors.New("mocked error")).Once()

		opt := NewListSnapshotsOption("test_collection")
		snapshots, err := s.client.ListSnapshots(ctx, opt)
		s.Error(err)
		s.Nil(snapshots)
	})

	s.Run("response error", func() {
		s.mock.EXPECT().ListSnapshots(mock.Anything, mock.Anything).Return(&milvuspb.ListSnapshotsResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
				Reason:    "test error",
			},
		}, nil).Once()

		opt := NewListSnapshotsOption("test_collection")
		snapshots, err := s.client.ListSnapshots(ctx, opt)
		s.Error(err)
		s.Nil(snapshots)
	})

	s.Run("nil option", func() {
		snapshots, err := s.client.ListSnapshots(ctx, nil)
		s.Error(err)
		s.Nil(snapshots)
	})
}

func (s *SnapshotSuite) TestDescribeSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		expectedResp := &milvuspb.DescribeSnapshotResponse{
			Status:         merr.Success(),
			Name:           snapshotName,
			Description:    "test description",
			CollectionName: collectionName,
			CreateTs:       1234567890,
			S3Location:     "s3://test-bucket/snapshot",
			PartitionNames: []string{"partition1", "partition2"},
		}

		s.mock.EXPECT().DescribeSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.DescribeSnapshotRequest) (*milvuspb.DescribeSnapshotResponse, error) {
			s.Equal(snapshotName, req.GetName())
			s.Equal(collectionName, req.GetCollectionName())
			return expectedResp, nil
		}).Once()

		opt := NewDescribeSnapshotOption(snapshotName, collectionName)
		resp, err := s.client.DescribeSnapshot(ctx, opt)
		s.NoError(err)
		s.Equal(expectedResp.GetName(), resp.GetName())
		s.Equal(expectedResp.GetDescription(), resp.GetDescription())
		s.Equal(expectedResp.GetCollectionName(), resp.GetCollectionName())
		s.Equal(expectedResp.GetCreateTs(), resp.GetCreateTs())
		s.Equal(expectedResp.GetS3Location(), resp.GetS3Location())
		s.Equal(expectedResp.GetPartitionNames(), resp.GetPartitionNames())
	})

	s.Run("service error", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))

		s.mock.EXPECT().DescribeSnapshot(mock.Anything, mock.Anything).Return(nil, errors.New("mocked error")).Once()

		opt := NewDescribeSnapshotOption(snapshotName, collectionName)
		resp, err := s.client.DescribeSnapshot(ctx, opt)
		s.Error(err)
		s.Nil(resp)
	})

	s.Run("response error", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))

		s.mock.EXPECT().DescribeSnapshot(mock.Anything, mock.Anything).Return(&milvuspb.DescribeSnapshotResponse{
			Status: &commonpb.Status{
				ErrorCode: commonpb.ErrorCode_UnexpectedError,
				Reason:    "test error",
			},
		}, nil).Once()

		opt := NewDescribeSnapshotOption(snapshotName, collectionName)
		resp, err := s.client.DescribeSnapshot(ctx, opt)
		s.Error(err)
		// When there's a response error, the response object is still returned but with error status
		s.NotNil(resp)
		s.Equal(commonpb.ErrorCode_UnexpectedError, resp.GetStatus().GetErrorCode())
	})

	s.Run("nil option", func() {
		resp, err := s.client.DescribeSnapshot(ctx, nil)
		s.Error(err)
		s.Nil(resp)
	})
}

func (s *SnapshotSuite) TestRestoreSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		targetCollectionName := fmt.Sprintf("restored_%s", s.randString(6))
		expectedJobID := int64(12345)

		s.mock.EXPECT().RestoreSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.RestoreSnapshotRequest) (*milvuspb.RestoreSnapshotResponse, error) {
			s.Equal(snapshotName, req.GetName())
			s.Equal(collectionName, req.GetCollectionName())
			s.Equal(targetCollectionName, req.GetTargetCollectionName())
			return &milvuspb.RestoreSnapshotResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
				JobId:  expectedJobID,
			}, nil
		}).Once()

		opt := NewRestoreSnapshotOption(snapshotName, collectionName, targetCollectionName)
		jobID, err := s.client.RestoreSnapshot(ctx, opt)
		s.NoError(err)
		s.Equal(expectedJobID, jobID)
	})

	s.Run("failure", func() {
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		targetCollectionName := fmt.Sprintf("restored_%s", s.randString(6))

		s.mock.EXPECT().RestoreSnapshot(mock.Anything, mock.Anything).Return((*milvuspb.RestoreSnapshotResponse)(nil), errors.New("mocked error")).Once()

		opt := NewRestoreSnapshotOption(snapshotName, collectionName, targetCollectionName)
		jobID, err := s.client.RestoreSnapshot(ctx, opt)
		s.Error(err)
		s.Equal(int64(0), jobID)
	})

	s.Run("nil option", func() {
		jobID, err := s.client.RestoreSnapshot(ctx, nil)
		s.Error(err)
		s.Equal(int64(0), jobID)
	})
}

func (s *SnapshotSuite) TestRestoreExternalSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		targetCollectionName := fmt.Sprintf("restored_%s", s.randString(6))
		metadataURI := "s3://bucket/files/snapshots/meta.json"
		expectedJobID := int64(2001)

		s.mock.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.RestoreExternalSnapshotRequest) (*milvuspb.RestoreExternalSnapshotResponse, error) {
			s.Equal(targetCollectionName, req.GetTargetCollectionName())
			s.Equal(metadataURI, req.GetSnapshotMetadataUri())
			return &milvuspb.RestoreExternalSnapshotResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
				JobId:  expectedJobID,
			}, nil
		}).Once()

		jobID, err := s.client.RestoreExternalSnapshot(ctx,
			NewRestoreExternalSnapshotOption(targetCollectionName, metadataURI))
		s.NoError(err)
		s.Equal(expectedJobID, jobID)
	})

	s.Run("failure", func() {
		targetCollectionName := fmt.Sprintf("restored_%s", s.randString(6))
		metadataURI := "s3://bucket/files/snapshots/meta.json"

		s.mock.EXPECT().RestoreExternalSnapshot(mock.Anything, mock.Anything).Return((*milvuspb.RestoreExternalSnapshotResponse)(nil), errors.New("mocked error")).Once()

		jobID, err := s.client.RestoreExternalSnapshot(ctx,
			NewRestoreExternalSnapshotOption(targetCollectionName, metadataURI))
		s.Error(err)
		s.Equal(int64(0), jobID)
	})

	s.Run("nil option", func() {
		jobID, err := s.client.RestoreExternalSnapshot(ctx, nil)
		s.Error(err)
		s.Equal(int64(0), jobID)
	})
}

func (s *SnapshotSuite) TestExportSnapshot() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	s.Run("success", func() {
		dbName := "source_db"
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))
		targetS3Path := "s3://bucket/export-root"
		expectedJobID := int64(9001)

		s.mock.EXPECT().ExportSnapshot(mock.Anything, mock.Anything).RunAndReturn(func(ctx context.Context, req *milvuspb.ExportSnapshotRequest) (*milvuspb.ExportSnapshotResponse, error) {
			s.Equal(snapshotName, req.GetName())
			s.Equal(dbName, req.GetDbName())
			s.Equal(collectionName, req.GetCollectionName())
			s.Equal(targetS3Path, req.GetTargetS3Path())
			return &milvuspb.ExportSnapshotResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
				JobId:  expectedJobID,
			}, nil
		}).Once()

		jobID, err := s.client.ExportSnapshot(ctx,
			NewExportSnapshotOption(snapshotName, collectionName, targetS3Path).WithDbName(dbName))
		s.NoError(err)
		s.Equal(expectedJobID, jobID)
	})

	s.Run("failure", func() {
		collectionName := fmt.Sprintf("collection_%s", s.randString(6))
		snapshotName := fmt.Sprintf("snapshot_%s", s.randString(6))

		s.mock.EXPECT().ExportSnapshot(mock.Anything, mock.Anything).Return((*milvuspb.ExportSnapshotResponse)(nil), errors.New("mocked error")).Once()

		jobID, err := s.client.ExportSnapshot(ctx,
			NewExportSnapshotOption(snapshotName, collectionName, "s3://bucket/export-root"))
		s.Error(err)
		s.Zero(jobID)
	})

	s.Run("nil option", func() {
		jobID, err := s.client.ExportSnapshot(ctx, nil)
		s.Error(err)
		s.Zero(jobID)
	})
}

func (s *SnapshotSuite) TestGetExportSnapshotState() {
	ctx := context.Background()
	fakeService := &snapshotServiceClientStub{}
	client := &Client{service: fakeService}

	expected := &milvuspb.ExportSnapshotInfo{
		JobId:               9001,
		SnapshotName:        "snapshot-1",
		State:               milvuspb.ExportSnapshotState_ExportSnapshotCompleted,
		Progress:            100,
		TotalBytes:          4096,
		SnapshotMetadataUri: "s3://bucket/export-root/snapshots/100/metadata/1.json",
	}

	s.Run("success", func() {
		mockGetState := mockey.Mock((*snapshotServiceClientStub).GetExportSnapshotState).To(
			func(_ *snapshotServiceClientStub, _ context.Context, req *milvuspb.GetExportSnapshotStateRequest, _ ...grpc.CallOption) (*milvuspb.GetExportSnapshotStateResponse, error) {
				s.Equal(int64(9001), req.GetJobId())
				return &milvuspb.GetExportSnapshotStateResponse{
					Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_Success},
					Info:   expected,
				}, nil
			}).Build()
		defer mockGetState.UnPatch()

		info, err := client.GetExportSnapshotState(ctx, NewGetExportSnapshotStateOption(9001))
		s.NoError(err)
		s.True(proto.Equal(expected, info))
	})

	s.Run("failure", func() {
		mockGetState := mockey.Mock((*snapshotServiceClientStub).GetExportSnapshotState).
			Return((*milvuspb.GetExportSnapshotStateResponse)(nil), errors.New("mocked error")).Build()
		defer mockGetState.UnPatch()

		info, err := client.GetExportSnapshotState(ctx, NewGetExportSnapshotStateOption(9001))
		s.Error(err)
		s.Nil(info)
	})

	s.Run("status error", func() {
		mockGetState := mockey.Mock((*snapshotServiceClientStub).GetExportSnapshotState).
			Return(&milvuspb.GetExportSnapshotStateResponse{
				Status: merr.Status(merr.ErrParameterInvalid),
			}, nil).Build()
		defer mockGetState.UnPatch()

		info, err := client.GetExportSnapshotState(ctx, NewGetExportSnapshotStateOption(9001))
		s.Error(err)
		s.Nil(info)
	})

	s.Run("nil option", func() {
		info, err := client.GetExportSnapshotState(ctx, nil)
		s.Error(err)
		s.Nil(info)
	})
}

func (s *SnapshotSuite) TestSnapshotOptions() {
	s.Run("CreateSnapshotOption", func() {
		collectionName := "test_collection"
		snapshotName := "test_snapshot"
		description := "test description"
		dbName := "test_db"

		opt := NewCreateSnapshotOption(snapshotName, collectionName).
			WithDescription(description).
			WithDbName(dbName)

		req := opt.Request()
		s.Equal(collectionName, req.GetCollectionName())
		s.Equal(snapshotName, req.GetName())
		s.Equal(description, req.GetDescription())
		s.Equal(dbName, req.GetDbName())
	})

	s.Run("DropSnapshotOption", func() {
		snapshotName := "test_snapshot"
		collectionName := "test_collection"
		dbName := "test_db"
		opt := NewDropSnapshotOption(snapshotName, collectionName).
			WithDbName(dbName)

		req := opt.Request()
		s.Equal(snapshotName, req.GetName())
		s.Equal(collectionName, req.GetCollectionName())
		s.Equal(dbName, req.GetDbName())
	})

	s.Run("ListSnapshotsOption", func() {
		dbName := "test_db"
		collectionName := "test_collection"

		opt := NewListSnapshotsOption(collectionName).
			WithDbName(dbName)

		req := opt.Request()
		s.Equal(dbName, req.GetDbName())
		s.Equal(collectionName, req.GetCollectionName())
	})

	s.Run("DescribeSnapshotOption", func() {
		snapshotName := "test_snapshot"
		collectionName := "test_collection"
		dbName := "test_db"
		opt := NewDescribeSnapshotOption(snapshotName, collectionName).
			WithDbName(dbName)

		req := opt.Request()
		s.Equal(snapshotName, req.GetName())
		s.Equal(collectionName, req.GetCollectionName())
		s.Equal(dbName, req.GetDbName())
	})

	s.Run("ListRestoreSnapshotJobsOption", func() {
		dbName := "test_db"
		collectionName := "test_collection"

		opt := NewListRestoreSnapshotJobsOption().
			WithDbName(dbName).
			WithCollectionName(collectionName)

		req := opt.Request()
		s.Equal(dbName, req.GetDbName())
		s.Equal(collectionName, req.GetCollectionName())
	})

	s.Run("RestoreSnapshotOption", func() {
		snapshotName := "test_snapshot"
		sourceCollection := "source_collection"
		sourceDb := "source_db"
		targetCollection := "restored_collection"
		targetDb := "target_db"

		opt := NewRestoreSnapshotOption(snapshotName, sourceCollection, targetCollection).
			WithDbName(sourceDb).
			WithTargetDbName(targetDb)

		req := opt.Request()
		s.Equal(snapshotName, req.GetName())
		s.Equal(sourceCollection, req.GetCollectionName())
		s.Equal(sourceDb, req.GetDbName())
		s.Equal(targetCollection, req.GetTargetCollectionName())
		s.Equal(targetDb, req.GetTargetDbName())
	})

	s.Run("RestoreExternalSnapshotOption", func() {
		dbName := "target_db"
		targetCollection := "restored_collection"
		metadataURI := "s3://bucket/files/snapshots/meta.json"
		externalSpec := `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`

		opt := NewRestoreExternalSnapshotOption(targetCollection, metadataURI).
			WithDbName(dbName).
			WithExternalSpec(externalSpec)

		req := opt.Request()
		s.NotNil(req.GetBase())
		s.Equal(dbName, req.GetDbName())
		s.Equal(targetCollection, req.GetTargetCollectionName())
		s.Equal(metadataURI, req.GetSnapshotMetadataUri())
		s.Equal(externalSpec, req.GetExternalSpec())
	})

	s.Run("ExportSnapshotOption", func() {
		dbName := "source_db"
		collectionName := "source_collection"
		snapshotName := "test_snapshot"
		targetS3Path := "s3://bucket/export-root"
		externalSpec := `{"extfs":{"cloud_provider":"aws","region":"us-west-2","use_iam":"true"}}`

		opt := NewExportSnapshotOption(snapshotName, collectionName, targetS3Path).
			WithDbName(dbName).
			WithExternalSpec(externalSpec)

		req := opt.Request()
		s.Equal(snapshotName, req.GetName())
		s.Equal(dbName, req.GetDbName())
		s.Equal(collectionName, req.GetCollectionName())
		s.Equal(targetS3Path, req.GetTargetS3Path())
		s.Equal(externalSpec, req.GetExternalSpec())
	})
}

func TestSnapshot(t *testing.T) {
	suite.Run(t, new(SnapshotSuite))
}

func TestCreateAllSnapshots(t *testing.T) {
	const jobID int64 = 9007199254740993
	ctx := context.Background()
	opt := NewCreateAllSnapshotsOption("nightly")
	require.True(t, proto.Equal(&milvuspb.CreateAllSnapshotsRequest{
		Base: &commonpb.MsgBase{}, Name: "nightly",
	}, opt.Request()))
	opt.WithDescription("all databases").WithCompactionProtectionSeconds(60)
	client := &Client{}
	id, err := client.CreateAllSnapshots(ctx, nil)
	require.ErrorIs(t, err, merr.ErrParameterInvalid)
	require.Zero(t, id)
	id, err = client.CreateAllSnapshots(ctx, opt)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Zero(t, id)

	client.service = &snapshotServiceClientStub{}
	for _, tc := range []struct {
		name   string
		resp   *milvuspb.CreateAllSnapshotsResponse
		rpcErr error
		wantID int64
		want   error
	}{
		{name: "accepted", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Success(), JobId: jobID}, wantID: jobID},
		{name: "already active", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Status(merr.ErrParameterInvalid), JobId: jobID}, wantID: jobID, want: merr.ErrParameterInvalid},
		{name: "uncertain", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Status(merr.ErrServiceInternal), JobId: jobID}, wantID: jobID, want: merr.ErrServiceInternal},
		{name: "rejected", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Status(merr.ErrParameterInvalid)}, want: merr.ErrParameterInvalid},
		{name: "transport", rpcErr: context.DeadlineExceeded, want: context.DeadlineExceeded},
		{name: "missing status", resp: &milvuspb.CreateAllSnapshotsResponse{JobId: jobID}, wantID: jobID, want: merr.ErrServiceInternal},
		{name: "missing ID", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Success()}, want: merr.ErrServiceInternal},
		{name: "negative ID", resp: &milvuspb.CreateAllSnapshotsResponse{Status: merr.Success(), JobId: -1}, want: merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			create := mockey.Mock((*snapshotServiceClientStub).CreateAllSnapshots).To(
				func(_ *snapshotServiceClientStub, gotCtx context.Context, req *milvuspb.CreateAllSnapshotsRequest, opts ...grpc.CallOption) (*milvuspb.CreateAllSnapshotsResponse, error) {
					require.Equal(t, ctx, gotCtx)
					require.Equal(t, []grpc.CallOption{grpc.WaitForReady(true)}, opts)
					require.NotNil(t, req.GetBase())
					require.Equal(t, "nightly", req.GetName())
					require.Equal(t, "all databases", req.GetDescription())
					require.Equal(t, int64(60), req.GetCompactionProtectionSeconds())
					return tc.resp, tc.rpcErr
				}).Build()
			defer create.UnPatch()
			id, err := client.CreateAllSnapshots(ctx, opt, grpc.WaitForReady(true))
			require.ErrorIs(t, err, tc.want)
			require.Equal(t, tc.wantID, id)
		})
	}
}

func TestGetCreateAllSnapshotsState(t *testing.T) {
	const jobID int64 = 9007199254740993
	ctx := context.Background()
	opt := NewGetCreateAllSnapshotsStateOption(jobID)
	client := &Client{}
	for _, invalid := range []GetCreateAllSnapshotsStateOption{nil, NewGetCreateAllSnapshotsStateOption(0), NewGetCreateAllSnapshotsStateOption(-1)} {
		info, err := client.GetCreateAllSnapshotsState(ctx, invalid)
		require.ErrorIs(t, err, merr.ErrParameterInvalid)
		require.Nil(t, info)
	}
	info, err := client.GetCreateAllSnapshotsState(ctx, opt)
	require.ErrorIs(t, err, merr.ErrServiceNotReady)
	require.Nil(t, info)

	client.service = &snapshotServiceClientStub{}
	failed := &milvuspb.BatchSnapshotJobInfo{
		JobId: jobID, SnapshotName: "nightly", State: milvuspb.BatchSnapshotJobState_BatchSnapshotJobFailed,
		Progress: 100, Reason: "one collection failed", StartTime: 1700000000000, TimeCost: 1100,
		TotalCollections: 4, SucceededCollections: 2, SkippedCollections: 1, FailedCollections: 1,
	}
	for _, tc := range []struct {
		name   string
		resp   *milvuspb.GetCreateAllSnapshotsStateResponse
		rpcErr error
		want   error
	}{
		{name: "failed job", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Success(), Info: failed}},
		{name: "not found", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Status(merr.ErrParameterInvalid)}, want: merr.ErrParameterInvalid},
		{name: "transport", rpcErr: context.Canceled, want: context.Canceled},
		{name: "missing status", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Info: failed}, want: merr.ErrServiceInternal},
		{name: "missing info", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Success()}, want: merr.ErrServiceInternal},
		{name: "another job", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Success(), Info: &milvuspb.BatchSnapshotJobInfo{JobId: jobID + 1, State: failed.GetState()}}, want: merr.ErrServiceInternal},
		{name: "missing state", resp: &milvuspb.GetCreateAllSnapshotsStateResponse{Status: merr.Success(), Info: &milvuspb.BatchSnapshotJobInfo{JobId: jobID}}, want: merr.ErrServiceInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			get := mockey.Mock((*snapshotServiceClientStub).GetCreateAllSnapshotsState).To(
				func(_ *snapshotServiceClientStub, gotCtx context.Context, req *milvuspb.GetCreateAllSnapshotsStateRequest, opts ...grpc.CallOption) (*milvuspb.GetCreateAllSnapshotsStateResponse, error) {
					require.Equal(t, ctx, gotCtx)
					require.Equal(t, []grpc.CallOption{grpc.WaitForReady(true)}, opts)
					require.NotNil(t, req.GetBase())
					require.Equal(t, jobID, req.GetJobId())
					return tc.resp, tc.rpcErr
				}).Build()
			defer get.UnPatch()
			info, err := client.GetCreateAllSnapshotsState(ctx, opt, grpc.WaitForReady(true))
			require.ErrorIs(t, err, tc.want)
			if tc.want != nil {
				require.Nil(t, info)
				return
			}
			require.True(t, proto.Equal(failed, info))
		})
	}
}

func TestListSnapshotSummaries(t *testing.T) {
	for _, scenario := range []string{"server order", "ordered", "legacy", "empty", "rpc error", "status error"} {
		t.Run(scenario, func(t *testing.T) {
			service := &snapshotServiceClientStub{}
			client := &Client{service: service}
			listCalls, describeCalls := 0, 0
			opt := NewListSnapshotsOption("books").WithDbName("archive")
			list := mockey.Mock((*snapshotServiceClientStub).ListSnapshots).To(func(_ *snapshotServiceClientStub, _ context.Context, req *milvuspb.ListSnapshotsRequest, options ...grpc.CallOption) (*milvuspb.ListSnapshotsResponse, error) {
				listCalls++
				require.Equal(t, "books", req.GetCollectionName())
				require.Equal(t, "archive", req.GetDbName())
				require.Len(t, options, 1)
				if scenario == "rpc error" {
					return nil, errors.New("rpc failed")
				}
				if scenario == "status error" {
					return &milvuspb.ListSnapshotsResponse{Status: merr.Status(merr.ErrParameterInvalid)}, nil
				}
				resp := &milvuspb.ListSnapshotsResponse{Status: merr.Success()}
				if scenario != "empty" {
					resp.Snapshots = []string{"old", "b", "a"}
				}
				if scenario == "server order" {
					resp.SnapshotSummaries = []*milvuspb.SnapshotSummary{{Name: "old"}, {Name: "b", CreateTs: 9007199254740993, Description: "daily", CreateUtcTs: 34359738368}, {Name: "a", CreateTs: 9007199254740993}}
				}
				if scenario == "ordered" {
					resp.SnapshotSummaries = []*milvuspb.SnapshotSummary{{Name: "a", CreateTs: 9007199254740993}, {Name: "b", CreateTs: 9007199254740993, Description: "daily", CreateUtcTs: 34359738368}, {Name: "old"}}
				}
				return resp, nil
			}).Build()
			defer list.UnPatch()
			describe := mockey.Mock((*snapshotServiceClientStub).DescribeSnapshot).To(func(_ *snapshotServiceClientStub, _ context.Context, _ *milvuspb.DescribeSnapshotRequest, _ ...grpc.CallOption) (*milvuspb.DescribeSnapshotResponse, error) {
				describeCalls++
				return nil, errors.New("unexpected DescribeSnapshot call")
			}).Build()
			defer describe.UnPatch()
			infos, err := client.ListSnapshotSummaries(context.Background(), opt, grpc.WaitForReady(true))
			require.Equal(t, 1, listCalls)
			require.Zero(t, describeCalls)
			switch scenario {
			case "legacy":
				require.ErrorIs(t, err, merr.ErrServiceUnimplemented)
				require.Contains(t, err.Error(), "server does not support snapshot summaries")
				require.Nil(t, infos)
				names, err := client.ListSnapshots(context.Background(), opt, grpc.WaitForReady(true))
				require.NoError(t, err)
				require.Equal(t, []string{"old", "b", "a"}, names)
				require.Zero(t, describeCalls)
			case "rpc error", "status error":
				require.Error(t, err)
				require.Nil(t, infos)
			case "empty":
				require.NoError(t, err)
				require.Empty(t, infos)
			default:
				require.NoError(t, err)
				require.Len(t, infos, 3)
				expectedNames := []string{"old", "b", "a"}
				if scenario == "ordered" {
					expectedNames = []string{"a", "b", "old"}
				}
				for i, name := range expectedNames {
					require.Equal(t, name, infos[i].GetName())
				}
				require.Equal(t, int64(9007199254740993), infos[1].GetCreateTs())
				require.Equal(t, int64(34359738368), infos[1].GetCreateUtcTs())
				require.Zero(t, infos[0].GetCreateUtcTs())
				require.Zero(t, infos[2].GetCreateUtcTs())
				require.Equal(t, "daily", infos[1].GetDescription())
			}
		})
	}
	client := &Client{}
	infos, err := client.ListSnapshotSummaries(context.Background(), nil)
	require.Error(t, err)
	require.Nil(t, infos)
	infos, err = client.ListSnapshotSummaries(context.Background(), NewListSnapshotsOption("books"))
	require.Error(t, err)
	require.Nil(t, infos)
}
