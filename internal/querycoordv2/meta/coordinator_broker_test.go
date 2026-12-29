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

package meta

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/mocks"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// The embedded mock has no Describe expectation: falling back to Describe is
// an error, even when the lightweight reader returns a metadata error.
type collectionPropertiesMixCoord struct {
	*mocks.MixCoord
	properties   []*commonpb.KeyValuePair
	err          error
	ctx          context.Context
	collectionID int64
}

func (m *collectionPropertiesMixCoord) GetCollectionProperties(ctx context.Context, collectionID int64) ([]*commonpb.KeyValuePair, error) {
	m.ctx = ctx
	m.collectionID = collectionID
	return m.properties, m.err
}

func TestCoordinatorBrokerGetCollectionProperties(t *testing.T) {
	ctx := context.Background()
	properties := []*commonpb.KeyValuePair{{Key: common.CollectionAutoReleaseTTIKey, Value: "20"}}
	for _, tc := range []struct {
		name       string
		properties []*commonpb.KeyValuePair
		err        error
	}{
		{name: "published properties", properties: properties},
		{name: "no overrides"},
		{name: "collection not found", err: merr.ErrCollectionNotFound},
		{name: "metadata not ready", err: merr.ErrServiceNotReady},
		{name: "canceled", err: context.Canceled},
		{name: "deadline exceeded", err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &collectionPropertiesMixCoord{MixCoord: mocks.NewMixCoord(t), properties: tc.properties, err: tc.err}
			broker := NewCoordinatorBroker(source)
			got, err := broker.GetCollectionProperties(ctx, 123)
			require.Equal(t, tc.err, err, "metadata errors must pass through unchanged")
			require.Equal(t, tc.properties, got)
			require.Equal(t, ctx, source.ctx)
			require.Equal(t, int64(123), source.collectionID)
		})
	}

	t.Run("no reader does not fall back to Describe", func(t *testing.T) {
		broker := NewCoordinatorBroker(mocks.NewMixCoord(t))
		properties, err := broker.GetCollectionProperties(ctx, 123)
		require.ErrorIs(t, err, merr.ErrServiceInternal)
		require.Nil(t, properties)
	})

	t.Run("allocation-free forwarding", func(t *testing.T) {
		source := &collectionPropertiesMixCoord{MixCoord: mocks.NewMixCoord(t), properties: properties}
		broker := NewCoordinatorBroker(source)
		var got []*commonpb.KeyValuePair
		var err error
		allocs := testing.AllocsPerRun(100, func() {
			got, err = broker.GetCollectionProperties(ctx, 123)
		})
		require.NoError(t, err)
		require.Same(t, properties[0], got[0])
		require.Zero(t, allocs)
	})
}

type CoordinatorBrokerRootCoordSuite struct {
	suite.Suite

	mixcoord *mocks.MixCoord
	broker   *CoordinatorBroker
}

func (s *CoordinatorBrokerRootCoordSuite) SetupSuite() {
	paramtable.Init()
}

func (s *CoordinatorBrokerRootCoordSuite) SetupTest() {
	s.mixcoord = mocks.NewMixCoord(s.T())
	s.broker = NewCoordinatorBroker(s.mixcoord)
}

func (s *CoordinatorBrokerRootCoordSuite) resetMock() {
	s.mixcoord.AssertExpectations(s.T())
	s.mixcoord.ExpectedCalls = nil
}

func (s *CoordinatorBrokerRootCoordSuite) TestGetCollectionSchema() {
	ctx := context.Background()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	collectionID := int64(100)

	s.Run("normal case", func() {
		s.mixcoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status:         merr.Success(),
				Schema:         &schemapb.CollectionSchema{Name: "test_schema"},
				CollectionName: "test_schema",
			}, nil)

		resp, err := s.broker.DescribeCollection(ctx, collectionID)
		s.NoError(err)
		s.Equal("test_schema", resp.GetCollectionName())
		s.resetMock()
	})

	s.Run("rootcoord_return_error", func() {
		s.mixcoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).
			Return(nil, errors.New("mock error"))

		_, err := s.broker.DescribeCollection(ctx, collectionID)
		s.Error(err)
		s.resetMock()
	})

	s.Run("return_failure_status", func() {
		s.mixcoord.EXPECT().DescribeCollection(mock.Anything, mock.Anything).
			Return(&milvuspb.DescribeCollectionResponse{
				Status: &commonpb.Status{ErrorCode: commonpb.ErrorCode_CollectionNotExists},
			}, nil)

		_, err := s.broker.DescribeCollection(ctx, collectionID)
		s.Error(err)
		s.resetMock()
	})
}

type CoordinatorBrokerDataCoordSuite struct {
	suite.Suite

	mixcoord *mocks.MixCoord
	broker   *CoordinatorBroker
}

func (s *CoordinatorBrokerDataCoordSuite) SetupSuite() {
	paramtable.Init()
}

func (s *CoordinatorBrokerDataCoordSuite) SetupTest() {
	s.mixcoord = mocks.NewMixCoord(s.T())
	s.broker = NewCoordinatorBroker(s.mixcoord)
}

func (s *CoordinatorBrokerDataCoordSuite) resetMock() {
	s.mixcoord.AssertExpectations(s.T())
	s.mixcoord.ExpectedCalls = nil
}

func (s *CoordinatorBrokerDataCoordSuite) TestResourceEstimationAcceptsStatsSummaries() {
	s.mixcoord.EXPECT().GetSegmentInfo(mock.Anything, mock.MatchedBy(func(req *datapb.GetSegmentInfoRequest) bool {
		return !req.GetIncludeStatsFiles() && req.GetIndexResourceCollectionId() == 1
	})).Return(&datapb.GetSegmentInfoResponse{
		Status: merr.Success(),
		Infos: []*datapb.SegmentInfo{{
			ID: 42, CollectionID: 1, StorageVersion: 3,
			TextStatsLogs: map[int64]*datapb.TextIndexStats{100: {FieldID: 100, MemorySize: 128, BuildID: 9001}},
			JsonKeyStats:  map[int64]*datapb.JsonKeyStats{101: {FieldID: 101, LogSize: 64, BuildID: 9002}},
		}},
	}, nil).Once()

	infos, _, err := s.broker.GetSegmentInfoForResourceEstimation(s.T().Context(), 1, 42)
	s.Require().NoError(err)
	s.Require().Len(infos, 1)
	s.EqualValues(128, infos[0].GetTextStatsLogs()[100].GetMemorySize())
	s.EqualValues(64, infos[0].GetJsonKeyStats()[101].GetLogSize())
}

func (s *CoordinatorBrokerDataCoordSuite) TestGetRecoveryInfoV2() {
	collectionID := int64(100)
	partitionID := int64(1000)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	s.Run("normal_case", func() {
		channels := []string{"dml_0"}
		segmentIDs := []int64{1, 2, 3}
		s.mixcoord.EXPECT().GetRecoveryInfoV2(mock.Anything, mock.Anything).
			Return(&datapb.GetRecoveryInfoResponseV2{
				Channels: lo.Map(channels, func(ch string, _ int) *datapb.VchannelInfo {
					return &datapb.VchannelInfo{
						CollectionID: collectionID,
						ChannelName:  "dml_0",
					}
				}),
				Segments: lo.Map(segmentIDs, func(id int64, _ int) *datapb.SegmentInfo {
					return &datapb.SegmentInfo{ID: id}
				}),
			}, nil)

		vchans, segInfos, err := s.broker.GetRecoveryInfoV2(ctx, collectionID, partitionID)
		s.NoError(err)
		s.ElementsMatch(channels, lo.Map(vchans, func(info *datapb.VchannelInfo, _ int) string {
			return info.GetChannelName()
		}))
		s.ElementsMatch(segmentIDs, lo.Map(segInfos, func(info *datapb.SegmentInfo, _ int) int64 {
			return info.GetID()
		}))
		s.resetMock()
	})

	s.Run("datacoord_return_error", func() {
		s.mixcoord.EXPECT().GetRecoveryInfoV2(mock.Anything, mock.Anything).
			Return(nil, errors.New("mock"))

		_, _, err := s.broker.GetRecoveryInfoV2(ctx, collectionID, partitionID)
		s.Error(err)
		s.resetMock()
	})

	s.Run("datacoord_return_failure_status", func() {
		s.mixcoord.EXPECT().GetRecoveryInfoV2(mock.Anything, mock.Anything).
			Return(&datapb.GetRecoveryInfoResponseV2{
				Status: merr.Status(errors.New("mocked")),
			}, nil)

		_, _, err := s.broker.GetRecoveryInfoV2(ctx, collectionID, partitionID)
		s.Error(err)
		s.resetMock()
	})
}

func (s *CoordinatorBrokerDataCoordSuite) TestGetIndexInfo() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionID := int64(100)
	segmentID := int64(10000)

	s.Run("normal_case", func() {
		indexIDs := []int64{1, 2, 3}
		s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
			Return(&indexpb.GetIndexInfoResponse{
				Status: merr.Status(nil),
				SegmentInfo: map[int64]*indexpb.SegmentInfo{
					segmentID: {
						SegmentID: segmentID,
						IndexInfos: lo.Map(indexIDs, func(id int64, _ int) *indexpb.IndexFilePathInfo {
							return &indexpb.IndexFilePathInfo{IndexID: id}
						}),
					},
				},
			}, nil)

		infos, err := s.broker.GetIndexInfo(ctx, collectionID, segmentID)
		s.NoError(err)
		s.ElementsMatch(indexIDs, lo.Map(infos[segmentID], func(info *querypb.FieldIndexInfo, _ int) int64 {
			return info.GetIndexID()
		}))
		s.resetMock()
	})

	s.Run("datacoord_return_error", func() {
		s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
			Return(nil, errors.New("mock"))

		_, err := s.broker.GetIndexInfo(ctx, collectionID, segmentID)
		s.Error(err)
		s.resetMock()
	})

	s.Run("datacoord_return_failure_status", func() {
		s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
			Return(&indexpb.GetIndexInfoResponse{Status: merr.Status(errors.New("mock"))}, nil)

		_, err := s.broker.GetIndexInfo(ctx, collectionID, segmentID)
		s.Error(err)
		s.resetMock()
	})

	s.Run("datacoord_return_unimplemented", func() {
		// mock old version datacoord return unimplemented
		s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
			Return(nil, merr.ErrServiceUnimplemented).Times(1)

		// mock retry on new version datacoord return success
		indexIDs := []int64{1, 2, 3}
		s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
			Return(&indexpb.GetIndexInfoResponse{
				Status: merr.Status(nil),
				SegmentInfo: map[int64]*indexpb.SegmentInfo{
					segmentID: {
						SegmentID: segmentID,
						IndexInfos: lo.Map(indexIDs, func(id int64, _ int) *indexpb.IndexFilePathInfo {
							return &indexpb.IndexFilePathInfo{IndexID: id}
						}),
					},
				},
			}, nil)

		_, err := s.broker.GetIndexInfo(ctx, collectionID, segmentID)
		s.NoError(err)
		s.resetMock()
	})
}

func (s *CoordinatorBrokerDataCoordSuite) TestGetIndexInfoPreservesIndexStorePathVersion() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	collectionID := int64(100)
	segmentID := int64(200)

	s.mixcoord.EXPECT().GetIndexInfos(mock.Anything, mock.Anything).
		Return(&indexpb.GetIndexInfoResponse{
			Status: merr.Success(),
			SegmentInfo: map[int64]*indexpb.SegmentInfo{
				segmentID: {
					SegmentID: segmentID,
					IndexInfos: []*indexpb.IndexFilePathInfo{
						{
							FieldID:               101,
							IndexID:               102,
							BuildID:               103,
							IndexVersion:          1,
							IndexFilePaths:        []string{"index_v1/100/20/200/103/1/index_data"},
							IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
						},
					},
				},
			},
		}, nil)

	infos, err := s.broker.GetIndexInfo(ctx, collectionID, segmentID)
	s.Require().NoError(err)
	s.Require().Len(infos[segmentID], 1)
	s.Equal(indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED, infos[segmentID][0].GetIndexStorePathVersion())
	s.resetMock()
}

func TestCoordinatorBroker(t *testing.T) {
	suite.Run(t, new(CoordinatorBrokerRootCoordSuite))
	suite.Run(t, new(CoordinatorBrokerDataCoordSuite))
}
