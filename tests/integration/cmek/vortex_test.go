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
	"bytes"
	"context"
	"crypto/sha256"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/tests/integration/cmek/inspector"
)

const textInlineThreshold = 128

// Each physical format needs one cluster. The collections have independent
// schemas and keys, and share the consumer row and search oracle.
func TestCMEKVortexV3(t *testing.T) {
	for _, format := range []string{"parquet", "vortex"} {
		t.Run(format, func(t *testing.T) {
			s := &RawDataSuite{}
			s.SetT(t)
			t.Cleanup(func() {
				if s.Cluster != nil {
					s.TearDownSuite()
				}
			})
			s.WithMilvusConfig("dataNode.text.inlineThreshold", strconv.Itoa(textInlineThreshold))
			s.setupRawDataFormat(3, format)
			if format == "vortex" {
				s.Run("columns", func() { s.checkVortexFlush(format, false, false) })
				s.Run("loaded_before_insert", func() { s.checkVortexFlush(format, true, true) })
			}
			// A Parquet reference column can still point to Vortex LOBs.
			s.Run("with_text", func() { s.checkVortexFlush(format, true, false) })
		})
	}
}

func v3ConsumerCampaign(name string, text bool) RawDataCampaign {
	c := ConsumerCampaign(name)
	if text {
		for _, field := range c.Schema.Fields {
			if field.GetName() == "payload" {
				field.DataType = schemapb.DataType_Text
				field.TypeParams = nil
			}
		}
	}
	return c
}

// The writer compares bytes, not runes. Keep even IDs inline and odd IDs
// external, exercising both sides of the exact byte threshold.
func v3ConsumerBatch(count int, text bool) ([]*schemapb.FieldData, map[int64]ConsumerRow) {
	fields, rows := ConsumerBatch(0, count, 1)
	if !text {
		return fields, rows
	}
	payload := fieldDataByName(fields)["payload"]
	payload.Type = schemapb.DataType_Text
	for i := 0; i < count; i++ {
		row := rows[int64(i)]
		switch i % 4 {
		case 0, 1:
			row.payload += "界"
			size := textInlineThreshold - 1 + i%4
			row.payload += strings.Repeat("x", size-len(row.payload))
		case 3:
			row.payload += strings.Repeat(" long text", 64)
		}
		rows[int64(i)] = row
		payload.GetScalars().GetStringData().Data[i] = row.payload
	}
	return fields, rows
}

func (s *RawDataSuite) checkVortexFlush(format string, text, loadFirst bool) {
	ctx, cancel := context.WithTimeout(s.Cluster.GetContext(), 3*time.Minute)
	defer cancel()
	c := v3ConsumerCampaign("vortex", text)
	fields, rows := v3ConsumerBatch(rawDataRows, text)
	c.fields = fields
	// Physical Vortex files alone still use the generic reader. Make the
	// non-PK payload a direct VortexColumn, leaving PK and vector fields raw.
	if !text {
		for _, field := range c.Schema.Fields {
			if field.GetName() == "payload" {
				field.TypeParams = append(field.TypeParams, &commonpb.KeyValuePair{Key: common.LocalFormatKey, Value: common.LocalFormatVortex})
			}
		}
	}
	c.checkRows = func(s *RawDataSuite, ctx context.Context, collection string) {
		s.AssertConsumerRows(ctx, collection, rows)
	}
	desc := s.PrepareRawDataCollection(ctx, c)
	var directColumn string
	if !text {
		for _, field := range desc.GetSchema().GetFields() {
			if field.GetName() == "payload" {
				s.Require().Equal(common.LocalFormatVortex, PropertyValue(field.GetTypeParams(), common.LocalFormatKey))
				directColumn = strconv.FormatInt(field.GetFieldID(), 10)
			}
		}
		s.Require().NotEmpty(directColumn)
	}
	if loadFirst {
		status, err := s.Cluster.MilvusClient.LoadCollection(ctx, &milvuspb.LoadCollectionRequest{
			DbName: s.DBName, CollectionName: desc.GetCollectionName(), ReplicaNumber: 1,
		})
		s.Require().NoError(merr.CheckRPCCall(status, err))
		s.WaitForLoadWithDB(ctx, s.DBName, desc.GetCollectionName())
	}
	s.InsertRawDataBatch(ctx, desc, c.fields, rawDataRows)
	segments := s.FlushConsumerCollection(ctx, desc)
	collectionID := desc.GetCollectionID()
	refs, err := inspector.LocateManifestsV3(segments, collectionID)
	s.Require().NoError(err)
	var textFieldID, expectedLOBRows int64
	if text {
		ids := RequestedFieldIDs(desc.GetSchema(), []string{"payload"})
		s.Require().Len(ids, 1)
		textFieldID = ids[0]
		expectedLOBRows = rawDataRows / 2
	}
	expected := make(map[int64]inspector.ManifestLocatorV3)
	var totalRows, lobRows int64
	for _, ref := range refs {
		raw, err := s.Cluster.ChunkManager.Read(ctx, ref.Locator.ObjectPath())
		s.Require().NoError(err)
		files := s.inspectV3Files(ctx, raw, ref.Locator.BasePath, format, collectionID, textFieldID)
		if directColumn != "" {
			// A mixed group or a group containing the PK would fall back to raw.
			found := false
			for _, group := range files.Groups {
				if len(group.Columns) == 1 && group.Columns[0] == directColumn {
					found = true
					break
				}
			}
			s.Require().True(found, "missing dedicated local_format=vortex group for column %s", directColumn)
		}
		lobRows += files.LOBRows()
		totalRows += ref.Rows
		expected[ref.SegmentID] = ref.Locator
		s.T().Logf("stage=manifest segment=%d rows=%d format=%s", ref.SegmentID, ref.Rows, format)
	}
	s.Require().Equal(int64(rawDataRows), totalRows)
	s.Require().Equal(expectedLOBRows, lobRows, "external TEXT row count")
	s.reloadRawDataV3(desc, c, segments, expected)
}

func (s *RawDataSuite) inspectV3Files(ctx context.Context, raw []byte, basePath, format string, collectionID, textFieldID int64) *inspector.RawObjectsV3 {
	files, err := inspector.ParseRawObjectsV3(raw, basePath, format, textFieldID)
	s.Require().NoError(err, "manifest=%s", basePath)
	for _, group := range files.Groups {
		if format == "parquet" {
			s.InspectPropagationParquet(ctx, group.Path, collectionID, s.EZID)
		} else {
			s.checkVortexObject(ctx, group.Path, collectionID)
		}
	}
	for _, lob := range files.LOBs {
		s.Require().Equal(lob.TotalRows, lob.ValidRows)
		s.checkVortexObject(ctx, lob.Path, collectionID)
	}
	s.T().Logf("stage=inventory groups=%d lobs=%d external_rows=%d", len(files.Groups), len(files.LOBs), files.LOBRows())
	return files
}

func (s *RawDataSuite) checkVortexObject(ctx context.Context, name string, collectionID int64) {
	raw, err := s.Cluster.ChunkManager.Read(ctx, name)
	s.Require().NoError(err, "object=%s", name)
	envelope, err := inspector.InspectVortex(raw, s.EZID, collectionID)
	s.Require().NoError(err, "object=%s", name)
	if s.EZID == 0 {
		return
	}
	key := fixtureDataKey(s.T(), envelope.EDEK, s.EZID, collectionID)
	s.Require().NoError(envelope.Authenticate(key), "object=%s", name)
	s.Require().ErrorContains(envelope.Authenticate(nil), "missing Vortex decryption key")
	wrong := bytes.Clone(key)
	wrong[0] ^= 1
	s.Require().ErrorContains(envelope.Authenticate(wrong), "Vortex metadata authentication failed")
	s.T().Logf("stage=vortex authenticated object=%s bytes=%d sha256=%x", name, len(raw), sha256.Sum256(raw))
}
