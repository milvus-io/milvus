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

package cmek

import (
	"context"
	"crypto/sha256"
	"strconv"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type RawDataV3Suite struct {
	RawDataSuite
}

const (
	parquetBaselineField       = "cmek_known_value"
	parquetBaselineValue int64 = 0x5a173d
)

func (s *RawDataV3Suite) SetupSuite() {
	s.SetupRawData(3)
}

func TestRawDataV3Suite(t *testing.T) {
	suite.Run(t, new(RawDataV3Suite))
}

func (s *RawDataV3Suite) TestNullDefaultAndEmptyValues() {
	s.runRawDataCampaign(newRawValuesCampaign(), "")
}

func (s *RawDataV3Suite) TestParquetRawScalar() {
	c := newRawScalarCampaign()
	// A constant remains exactly checkable if rows split across files or segments.
	c.Schema.Fields = append(c.Schema.Fields, &schemapb.FieldSchema{Name: parquetBaselineField, DataType: schemapb.DataType_Int64})
	payload := testutils.NewInt64FieldData(parquetBaselineField, rawDataRows)
	for i := range payload.GetScalars().GetLongData().Data {
		payload.GetScalars().GetLongData().Data[i] = parquetBaselineValue
	}
	c.fields = append(c.fields, payload)
	c.LoadFields = append(c.LoadFields, parquetBaselineField)
	s.runRawDataCampaign(c, parquetBaselineField)
}

func (s *RawDataV3Suite) TestParquetRawVector() { s.runRawDataCampaign(newRawVectorCampaign(), "") }

func (s *RawDataV3Suite) TestParquetStructArray() { s.runRawDataCampaign(newStructArrayCampaign(), "") }

func (s *RawDataV3Suite) runRawDataCampaign(c RawDataCampaign, baselineField string) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	description, segments := s.prepareRawDataCampaign(ctx, c)
	var baselineColumn string
	if baselineField != "" {
		ids := RequestedFieldIDs(description.GetSchema(), []string{baselineField})
		s.Require().Len(ids, 1)
		baselineColumn = strconv.FormatInt(ids[0], 10)
	}
	expected, sample := s.InspectRawDataV3(ctx, segments, description.GetCollectionID(), baselineColumn)
	if baselineField != "" {
		s.Require().NotNil(sample, "no nonempty Parquet object contains the known payload")
		s.assertParquetKeyModes(*sample, description.GetCollectionID())
	}
	s.reloadRawDataV3(description, c, segments, expected)
}

func (s *RawDataSuite) waitParquetReadSnapshot(ctx context.Context, collectionID int64, expected map[int64]inspector.ManifestLocatorV3) v3ReadSnapshot {
	var snapshot v3ReadSnapshot
	s.Require().Eventually(func() bool {
		snapshot = s.parquetReadSnapshot(ctx, collectionID)
		return snapshot.matches(expected, s.manifestIdentity(s.currentParquetSegments(ctx, collectionID)))
	}, time.Minute, 200*time.Millisecond, "collection %d must serve the inspected manifests %v", collectionID, expected)
	return snapshot
}

func (s *RawDataSuite) waitParquetReleased(ctx context.Context, collectionID int64) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	request, err := metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	s.Require().NoError(err)
	for {
		released := true
		for _, node := range s.Cluster.GetAllQueryNodes() {
			client := node.MustGetClient(ctx)
			response, err := client.GetMetrics(ctx, request)
			s.Require().NoError(merr.CheckRPCCall(response, err))
			var info metricsinfo.QueryNodeInfos
			s.Require().NoError(metricsinfo.UnmarshalComponentInfos(response.GetResponse(), &info))
			s.Require().NotNil(info.QuotaMetrics)
			for _, id := range info.QuotaMetrics.Effect.CollectionIDs {
				if id == collectionID {
					released = false
				}
			}
		}
		snapshot := s.parquetReadSnapshot(ctx, collectionID)
		if released && len(snapshot.Loaded) == 0 && len(snapshot.Serving) == 0 && !snapshot.Growing && len(s.collectionQueryViews(ctx, collectionID)) == 0 {
			return
		}
		select {
		case <-ctx.Done():
			s.T().Fatal(ctx.Err())
		case <-ticker.C:
		}
	}
}

func (s *RawDataSuite) reloadRawDataV3(description *milvuspb.DescribeCollectionResponse, c RawDataCampaign, segments []*datapb.SegmentInfo, expected map[int64]inspector.ManifestLocatorV3) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	collection, collectionID := description.GetCollectionName(), description.GetCollectionID()
	s.assertNoPhysicalVectorIndex(ctx, segments, description.GetSchema())
	release, err := s.Cluster.MilvusClient.ReleaseCollection(ctx, &milvuspb.ReleaseCollectionRequest{DbName: s.DBName, CollectionName: collection})
	s.Require().NoError(merr.CheckRPCCall(release, err))
	s.waitParquetReleased(ctx, collectionID)
	load, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{DbName: s.DBName, CollectionName: collection, ReplicaNumber: 1, LoadFields: c.LoadFields})
	s.Require().NoError(merr.CheckRPCCall(load, err))
	s.WaitForLoadWithDB(ctx, s.DBName, collection)
	s.assertLoadedFields(ctx, collectionID, RequestedFieldIDs(description.GetSchema(), c.LoadFields))
	before := s.waitParquetReadSnapshot(ctx, collectionID, expected)
	s.assertRawDataOracle(ctx, collection, c)
	after := s.parquetReadSnapshot(ctx, collectionID)
	s.Require().Equal(expected, s.manifestIdentity(s.currentParquetSegments(ctx, collectionID)), "flush manifests changed during read")
	s.Require().Equal(before, after, "loaded segments changed during read")
	s.assertNoPhysicalVectorIndex(ctx, segments, description.GetSchema())
	s.T().Logf("stage=cold-read complete loaded=%+v", after)
}

// The representative object comes from the independently inspected DataNode
// manifest. Read all row groups using the same entry point and immutable bytes
// in each key mode; never obtain the DEK from a production plugin or reader.
func (s *RawDataV3Suite) assertParquetKeyModes(sample parquetKeySample, collectionID int64) {
	raw, rows, objectPath := sample.raw, sample.object.Rows, sample.object.Path
	key := fixtureDataKey(s.T(), sample.edek, s.EZID, collectionID)
	digest := sha256.Sum256(raw)
	table, err := inspector.ReadEncryptedParquet(raw, key)
	s.Require().NoError(err, "correct key must read the complete representative object")
	func() {
		defer table.Release()
		s.Require().Positive(rows)
		s.Require().Equal(rows, table.NumRows())
		columns := table.Schema().FieldIndices(sample.column)
		s.Require().Len(columns, 1, "representative object must contain the pre-generated payload")
		var count int64
		for _, chunk := range table.Column(columns[0]).Data().Chunks() {
			values, ok := chunk.(*array.Int64)
			s.Require().True(ok)
			s.Require().Zero(values.NullN())
			for _, value := range values.Int64Values() {
				s.Require().Equal(parquetBaselineValue, value)
				count++
			}
		}
		s.Require().Equal(rows, count)
	}()
	s.T().Logf("stage=format-key object=%s sha256=%x mode=correct rows=%d result=exact-read", objectPath, digest, rows)

	missingTable, err := inspector.ReadEncryptedParquet(raw, nil)
	if missingTable != nil {
		missingTable.Release()
	}
	s.Require().Nil(missingTable)
	s.Require().ErrorContains(err, "could not read encrypted metadata, no decryption found in reader's properties")
	s.T().Logf("stage=format-key object=%s sha256=%x mode=missing result=no-decryption-config", objectPath, digest)

	wrongKey := append([]byte(nil), key...)
	wrongKey[0] ^= 1
	wrongTable, err := inspector.ReadEncryptedParquet(raw, wrongKey)
	if wrongTable != nil {
		wrongTable.Release()
	}
	s.Require().Nil(wrongTable)
	s.Require().EqualError(err, "cipher: message authentication failed")
	s.Require().Equal(digest, sha256.Sum256(raw), "key modes must consume the same object bytes")
	s.T().Logf("stage=format-key object=%s sha256=%x mode=wrong result=authentication-failure", objectPath, digest)
}
