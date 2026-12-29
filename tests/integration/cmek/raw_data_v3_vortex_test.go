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
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/suite"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/testutils"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

type RawDataV3VortexSuite struct{ rawDataSuite }

func TestRawDataV3VortexSuite(t *testing.T) {
	suite.Run(t, new(RawDataV3VortexSuite))
}

func (s *RawDataV3VortexSuite) SetupSuite() {
	s.setupRawDataFormat(3, "vortex")
}

func (s *RawDataV3VortexSuite) TestVortexRawScalar() {
	s.runVortexCampaign(newRawScalarCampaign(), "vortex")
}

func (s *RawDataV3VortexSuite) TestVortexRawVector() {
	s.runVortexCampaign(newRawVectorCampaign(), "vortex")
}

func (s *RawDataV3VortexSuite) TestVortexStructArray() {
	s.runVortexCampaign(newStructArrayCampaign(), "vortex")
}

func (s *RawDataV3VortexSuite) TestNullDefaultAndEmptyValues() {
	s.runVortexCampaign(newRawValuesCampaign(), "vortex")
}

func (s *RawDataV3VortexSuite) TestVortexTextLOB() {
	s.runVortexCampaign(newRawTextCampaign(), "vortex")
}

func (s *RawDataV3Suite) TestParquetTextLOB() {
	s.runVortexCampaign(newRawTextCampaign(), "parquet")
}

const rawTextInlineThreshold = 64 * 1024

func newRawTextCampaign() rawDataCampaign {
	// At the default 64 KiB threshold, only the last two values go to LOBs.
	values := make([]string, rawDataRows)
	for i := range values {
		values[i] = fmt.Sprintf("inline-%d", i)
	}
	values[0] = ""
	values[rawDataRows-3] = strings.Repeat("i", rawTextInlineThreshold-1)
	values[rawDataRows-2] = strings.Repeat("a", rawTextInlineThreshold)
	values[rawDataRows-1] = strings.Repeat("b", rawTextInlineThreshold+1)
	body := stringFieldData("body", values)
	body.Type = schemapb.DataType_Text
	return rawDataCampaign{
		name: "text_lob", shardsNum: 1,
		schema: &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
			{Name: fixturePrimaryKey, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
			{Name: "body", DataType: schemapb.DataType_Text},
			vectorSchema("helper", schemapb.DataType_FloatVector, rawDataDim),
		}},
		fields:     []*schemapb.FieldData{testutils.NewInt64FieldData(fixturePrimaryKey, rawDataRows), body, deterministicFloatVectors("helper", rawDataRows, rawDataDim)},
		loadFields: []string{fixturePrimaryKey, "body", "helper"},
		checkRows: func(s *rawDataSuite, ctx context.Context, collection string) {
			result, err := s.Cluster.MilvusClient.Query(ctx, &milvuspb.QueryRequest{
				DbName: s.dbName, CollectionName: collection, Expr: fixturePrimaryKey + " >= 0",
				OutputFields: []string{fixturePrimaryKey, "body"}, ConsistencyLevel: commonpb.ConsistencyLevel_Strong,
			})
			s.Require().NoError(merr.CheckRPCCall(result, err))
			fields := fieldDataByName(result.GetFieldsData())
			ids := fields[fixturePrimaryKey].GetScalars().GetLongData().GetData()
			bodies := fields["body"].GetScalars().GetStringData().GetData()
			s.Require().ElementsMatch(testutils.GenerateInt64Array(rawDataRows), ids)
			s.Require().Len(bodies, len(ids))
			for i, id := range ids {
				s.Require().Equal(values[id], bodies[i], "TEXT mismatch for pk=%d", id)
			}
		},
	}
}

// Column groups use the configured writer. External TEXT values always use
// separate Vortex files, including when the references are stored in Parquet.
func (s *rawDataSuite) runVortexCampaign(c rawDataCampaign, format string) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	description, segments := s.prepareRawDataCampaign(ctx, c)
	collectionID := description.GetCollectionID()
	var textFieldID int64
	for _, requested := range c.schema.GetFields() {
		if requested.GetDataType() == schemapb.DataType_Text {
			field := typeutil.GetFieldByName(description.GetSchema(), requested.GetName())
			s.Require().Equal(schemapb.DataType_Text, field.GetDataType())
			textFieldID = field.GetFieldID()
			s.Require().Positive(textFieldID)
		}
	}
	references, err := inspector.LocateManifestsV3(segments, collectionID)
	s.Require().NoError(err)
	expected := make(map[int64]inspector.ManifestLocatorV3, len(references))
	var lobRows, lobBytes int64
	for _, ref := range references {
		manifest, err := s.Cluster.ChunkManager.Read(ctx, ref.Locator.ObjectPath())
		s.Require().NoError(err, "segment=%d manifest=%s", ref.SegmentID, ref.Locator.ObjectPath())
		objects, err := inspector.ParseRawDataObjectsV3(manifest, ref.Locator.BasePath, format, textFieldID)
		s.Require().NoError(err, "segment=%d", ref.SegmentID)
		rows := make(map[string]int64)
		for _, object := range objects.Columns {
			raw, err := s.Cluster.ChunkManager.Read(ctx, object.Path)
			s.Require().NoError(err, "object=%s", object.Path)
			if format == "parquet" {
				_, err = inspector.InspectEncryptedParquet(raw, s.ezID, collectionID)
				s.Require().NoError(err, "object=%s", object.Path)
			} else {
				s.assertVortexKeyModes(raw, object.Path, collectionID, object.Rows)
			}
			for _, column := range object.Columns {
				s.Require().Equal(rows[column], object.Start, "column=%s object=%s", column, object.Path)
				rows[column] = object.End
			}
		}
		for _, field := range typeutil.GetAllFieldSchemas(description.GetSchema()) {
			id := strconv.FormatInt(field.GetFieldID(), 10)
			s.Require().Equal(ref.Rows, rows[id], "segment=%d column=%s", ref.SegmentID, id)
		}
		for _, lob := range objects.LOBs {
			raw, err := s.Cluster.ChunkManager.Read(ctx, lob.Path)
			s.Require().NoError(err, "LOB=%s", lob.Path)
			s.assertVortexKeyModes(raw, lob.Path, collectionID, lob.TotalRows)
			lobRows += lob.ValidRows
			lobBytes += lob.PayloadBytes
		}
		expected[ref.SegmentID] = ref.Locator
	}
	if textFieldID != 0 {
		// In 3.0 the manifest counts payload bytes before compression and encryption.
		const wantLOBBytes = rawTextInlineThreshold + (rawTextInlineThreshold + 1)
		s.Require().EqualValues(2, lobRows, "external TEXT rows in flush manifests")
		s.Require().EqualValues(wantLOBBytes, lobBytes, "external TEXT bytes in flush manifests")
		s.T().Logf("stage=text-lob format=%s field=%d rows=%d payload_bytes=%d", format, textFieldID, lobRows, lobBytes)
	}
	s.reloadRawDataV3(description, c, segments, expected)
}

func (s *rawDataSuite) assertVortexKeyModes(raw []byte, objectPath string, collectionID, rows int64) {
	s.T().Helper()
	digest := sha256.Sum256(raw)
	edek, err := inspector.InspectEncryptedVortex(raw, s.ezID, collectionID)
	s.Require().NoError(err, "object=%s", objectPath)
	key := fixtureDataKey(s.T(), edek, s.ezID, collectionID)
	actual, err := inspector.ReadEncryptedVortex(raw, key)
	s.Require().NoError(err, "object=%s", objectPath)
	s.Require().Equal(rows, actual, "object=%s", objectPath)

	_, err = inspector.ReadEncryptedVortex(raw, nil)
	s.Require().ErrorContains(err, "missing Vortex decryption key", "object=%s", objectPath)
	wrong := append([]byte(nil), key...)
	wrong[0] ^= 1
	_, err = inspector.ReadEncryptedVortex(raw, wrong)
	s.Require().EqualError(err, "cipher: message authentication failed", "object=%s", objectPath)
	s.Require().Equal(digest, sha256.Sum256(raw), "Vortex key checks must use the same bytes")
	s.T().Logf("stage=encrypted-vortex object=%s rows=%d bytes=%d sha256=%x", objectPath, rows, len(raw), digest)
}
