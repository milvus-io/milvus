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

package format

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/ocf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRebaseObjectPath(t *testing.T) {
	for _, tc := range []struct {
		name, src, oldRoot, newRoot, want string
	}{
		{"unchanged_root", "old/files/data", "old", "old", "old/files/data"},
		{"root_itself", "old", "old", "new", "new"},
		{"relocated", "old/files/data", "old", "new", "new/files/data"},
		{"nested_destination", "old/files/data", "old", "old/nested", "old/nested/files/data"},
		{"outside_root", "other/files/data", "old", "new", "other/files/data"},
		{"sibling_prefix", "older/files/data", "old", "new", "older/files/data"},
		{"from_bucket_root", "files/data", "", "new", "new/files/data"},
		{"from_bucket_root_leading_slash", "/files/data", "", "new", "new/files/data"},
		{"empty_bucket_root", "", "", "new", "new"},
		{"to_bucket_root", "old/files/data", "old", "", "files/data"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, RebaseObjectPath(tc.src, tc.oldRoot, tc.newRoot))
		})
	}
}

func TestManifestSchemaByVersion(t *testing.T) {
	schema, err := ManifestSchema()
	require.NoError(t, err)
	require.NotNil(t, schema)

	legacySchema, err := ManifestSchemaByVersion(1)
	require.NoError(t, err)
	require.NotNil(t, legacySchema)
	assert.NotContains(t, AvroSchemaV1(), "index_store_path_version")
	assert.NotContains(t, AvroSchemaV2(), "commit_timestamp")
	assert.Contains(t, AvroSchemaV3(), "commit_timestamp")
	assert.NotContains(t, AvroSchemaV3(), "child_fields")
	assert.Contains(t, AvroSchemaV4(), "child_fields")
	assert.NotContains(t, AvroSchemaV4(), "manifest_has_index")
	assert.Contains(t, AvroSchemaV5(), "manifest_has_index")

	currentSchema, err := ManifestSchema()
	require.NoError(t, err)
	assert.NotNil(t, currentSchema)

	schema, err = ManifestSchemaByVersion(SnapshotFormatVersion + 1)
	require.Error(t, err)
	assert.Nil(t, schema)
	assert.Contains(t, err.Error(), "unsupported manifest schema version")
}

func TestParseSnapshotMetadata(t *testing.T) {
	metadata, err := ParseSnapshotMetadata([]byte(`{
		"format_version": 3,
		"snapshot_info": {"id": 10, "name": "snap"},
		"unknown_field": "ignored"
	}`))
	require.NoError(t, err)
	assert.Equal(t, int32(3), metadata.GetFormatVersion())
	assert.Equal(t, int64(10), metadata.GetSnapshotInfo().GetId())

	metadata, err = ParseSnapshotMetadata([]byte(fmt.Sprintf(`{"format_version":%d}`, SnapshotFormatVersion)))
	require.NoError(t, err)
	assert.Equal(t, int32(SnapshotFormatVersion), metadata.GetFormatVersion())

	futureVersion := SnapshotFormatVersion + 1
	_, err = ParseSnapshotMetadata([]byte(fmt.Sprintf(`{"format_version":%d}`, futureVersion)))
	require.NoError(t, err)

	_, err = ParseSnapshotMetadata([]byte(`{`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to parse metadata JSON")
	assert.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Equal(t, int32(1009), merr.Status(err).GetCode())
	assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
	assert.False(t, merr.Status(err).GetRetriable())
	assert.NotNil(t, errors.Unwrap(err), "preserve the original JSON parsing error")

	assert.NoError(t, ValidateFormatVersion(0))
	assert.NoError(t, ValidateFormatVersion(SnapshotFormatVersion))
	assert.NoError(t, ValidateFormatVersion(SnapshotFormatVersion+1))
}

func TestSegmentManifestRoundTrip(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId:    1001,
		PartitionId:  2001,
		SegmentLevel: datapb.SegmentLevel_L1,
		ChannelName:  "by-dev-rootcoord-dml_0",
		NumOfRows:    3001,
		Binlogs: []*datapb.FieldBinlog{
			fieldBinlog(101, 1, "insert-log"),
		},
		Deltalogs: []*datapb.FieldBinlog{
			fieldBinlog(102, 2, "delta-log"),
		},
		Statslogs: []*datapb.FieldBinlog{
			fieldBinlog(103, 3, "stats-log"),
		},
		Bm25Statslogs: []*datapb.FieldBinlog{
			fieldBinlog(104, 4, "bm25-log"),
		},
		IndexFiles: []*indexpb.IndexFilePathInfo{
			{
				SegmentID:                 1001,
				FieldID:                   101,
				IndexID:                   201,
				BuildID:                   301,
				IndexName:                 "vec_idx",
				IndexParams:               []*commonpb.KeyValuePair{{Key: "metric_type", Value: "L2"}},
				IndexFilePaths:            []string{"indexes/301/1"},
				SerializedSize:            4096,
				IndexVersion:              5,
				NumRows:                   3001,
				CurrentIndexVersion:       7,
				CurrentScalarIndexVersion: 8,
				MemSize:                   8192,
				IndexStorePathVersion:     indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_COLLECTION_ROOTED,
			},
		},
		TextIndexFiles: map[int64]*datapb.TextIndexStats{
			101: {
				FieldID:                   101,
				Version:                   11,
				Files:                     []string{"text/1"},
				LogSize:                   12,
				MemorySize:                13,
				BuildID:                   14,
				CurrentScalarIndexVersion: 15,
			},
		},
		JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{
			102: {
				FieldID:                102,
				Version:                21,
				Files:                  []string{"json/1"},
				LogSize:                22,
				MemorySize:             23,
				BuildID:                24,
				JsonKeyStatsDataFormat: 25,
			},
		},
		StartPosition:    &msgpb.MsgPosition{ChannelName: "start", MsgID: []byte{1, 2}, MsgGroup: "g1", Timestamp: 100},
		DmlPosition:      &msgpb.MsgPosition{ChannelName: "dml", MsgID: []byte{3, 4}, MsgGroup: "g2", Timestamp: 200},
		StorageVersion:   2,
		IsSorted:         true,
		CommitTimestamp:  999,
		ManifestHasIndex: proto.Bool(false),
	}

	entry := SegmentToManifestEntry(segment)
	restored := ManifestEntryToSegment(entry)
	assert.True(t, proto.Equal(segment, restored))

	data, err := MarshalSegmentManifest(segment)
	require.NoError(t, err)
	parsed, err := ParseSegmentManifest(data, SnapshotFormatVersion)
	require.NoError(t, err)
	assert.Equal(t, segment.GetSegmentId(), parsed.GetSegmentId())
	assert.Equal(t, segment.GetPartitionId(), parsed.GetPartitionId())
	assert.Equal(t, segment.GetSegmentLevel(), parsed.GetSegmentLevel())
	assert.Equal(t, segment.GetChannelName(), parsed.GetChannelName())
	assert.Equal(t, segment.GetNumOfRows(), parsed.GetNumOfRows())
	assert.Equal(t, segment.GetStorageVersion(), parsed.GetStorageVersion())
	assert.Equal(t, segment.GetIsSorted(), parsed.GetIsSorted())
	assert.Equal(t, segment.GetCommitTimestamp(), parsed.GetCommitTimestamp())
	assert.NotNil(t, parsed.ManifestHasIndex)
	assert.False(t, parsed.GetManifestHasIndex())
	require.Len(t, parsed.GetBinlogs(), 1)
	assert.Equal(t, segment.GetBinlogs()[0].GetBinlogs()[0].GetLogPath(), parsed.GetBinlogs()[0].GetBinlogs()[0].GetLogPath())
	require.Len(t, parsed.GetDeltalogs(), 1)
	assert.Equal(t, segment.GetDeltalogs()[0].GetBinlogs()[0].GetLogID(), parsed.GetDeltalogs()[0].GetBinlogs()[0].GetLogID())
	require.Len(t, parsed.GetIndexFiles(), 1)
	assert.Equal(t, segment.GetIndexFiles()[0].GetIndexStorePathVersion(), parsed.GetIndexFiles()[0].GetIndexStorePathVersion())
	assert.Equal(t, segment.GetStartPosition().GetTimestamp(), parsed.GetStartPosition().GetTimestamp())
	assert.Equal(t, segment.GetDmlPosition().GetMsgGroup(), parsed.GetDmlPosition().GetMsgGroup())
	assert.Equal(t, segment.GetTextIndexFiles()[101].GetFiles(), parsed.GetTextIndexFiles()[101].GetFiles())
	assert.Equal(t, segment.GetJsonKeyIndexFiles()[102].GetJsonKeyStatsDataFormat(), parsed.GetJsonKeyIndexFiles()[102].GetJsonKeyStatsDataFormat())

	_, err = ParseSegmentManifest(data, SnapshotFormatVersion+1)
	require.NoError(t, err)

	_, err = ParseSegmentManifest([]byte("not-avro"), SnapshotFormatVersion)
	require.Error(t, err)
}

func TestParseSegmentManifestV2DefaultsCommitTimestamp(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId:      1001,
		PartitionId:    2001,
		SegmentLevel:   datapb.SegmentLevel_L1,
		StorageVersion: 2,
		IsSorted:       true,
	}
	schema, err := ManifestSchemaV2()
	require.NoError(t, err)
	data, err := avro.Marshal(schema, SegmentToManifestEntry(segment))
	require.NoError(t, err)

	parsed, err := ParseSegmentManifest(data, 2)
	require.NoError(t, err)
	assert.Equal(t, uint64(0), parsed.GetCommitTimestamp())
}

func TestParseSegmentManifestV4LeavesManifestHasIndexUnknown(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId:        1001,
		PartitionId:      2001,
		SegmentLevel:     datapb.SegmentLevel_L1,
		StorageVersion:   3,
		ManifestHasIndex: proto.Bool(true),
	}
	schema, err := ManifestSchemaV4()
	require.NoError(t, err)
	data, err := avro.Marshal(schema, SegmentToManifestEntry(segment))
	require.NoError(t, err)

	parsed, err := ParseSegmentManifest(data, 4)
	require.NoError(t, err)
	assert.Nil(t, parsed.ManifestHasIndex)
}

func TestMarshalSegmentManifestErrors(t *testing.T) {
	mockSchema := mockey.Mock(ManifestSchema).Return(nil, errors.New("schema failed")).Build()
	_, err := MarshalSegmentManifest(&datapb.SegmentDescription{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to get manifest schema")
	mockSchema.UnPatch()

	schema, err := ManifestSchema()
	require.NoError(t, err)
	marshalErr := errors.New("marshal failed")
	mockMarshal := mockey.Mock((*ocf.Encoder).Encode).Return(marshalErr).Build()
	defer mockMarshal.UnPatch()
	closeErr := errors.New("close failed")
	mockClose := mockey.Mock((*ocf.Encoder).Close).Return(closeErr).Build()
	defer mockClose.UnPatch()

	data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 100})
	require.ErrorIs(t, err, marshalErr)
	assert.NotErrorIs(t, err, closeErr)
	assert.Nil(t, data)
	assert.Equal(t, 1, mockClose.Times())
	assert.Contains(t, err.Error(), "failed to serialize entry to avro")
	_ = schema
}

func TestOptionalManifestConversions(t *testing.T) {
	assert.Nil(t, AvroToMsgPosition(nil))
	assert.Equal(t, &AvroMsgPosition{MsgID: []byte{}}, MsgPositionToAvro(nil))
	assert.Nil(t, TextIndexStatsToAvro(nil))
	assert.Nil(t, AvroToTextIndexStats(nil))
	assert.Nil(t, JSONKeyStatsToAvro(nil))
	assert.Nil(t, AvroToJSONKeyStats(nil))
	assert.Empty(t, TextIndexMapToAvro(nil))
	assert.Empty(t, AvroToTextIndexMap(nil))
	assert.Empty(t, JSONKeyIndexMapToAvro(nil))
	assert.Empty(t, AvroToJSONKeyIndexMap(nil))
}

func fieldBinlog(fieldID int64, logID int64, logPath string) *datapb.FieldBinlog {
	return &datapb.FieldBinlog{
		FieldID: fieldID,
		Binlogs: []*datapb.Binlog{
			{
				EntriesNum:    10,
				TimestampFrom: 100,
				TimestampTo:   200,
				LogPath:       logPath,
				LogSize:       300,
				LogID:         logID,
				MemorySize:    400,
			},
		},
	}
}

func TestContainerManifestWriterSchema(t *testing.T) {
	schemaJSON := strings.Replace(AvroSchemaV4(), `{"name": "segment_id", "type": "long"},`, `{"name": "future_field", "type": "string"}, {"name": "segment_id", "type": "long"},`, 1)
	schemaJSON = strings.Replace(schemaJSON, `{"name": "field_id", "type": "long"},`, `{"name": "field_id", "type": "long"}, {"name": "future_binlog_hint", "type": "string"},`, 1)
	schema, err := avro.Parse(schemaJSON)
	require.NoError(t, err)
	base, err := ManifestSchemaV4()
	require.NoError(t, err)
	segment := &datapb.SegmentDescription{SegmentId: 101, PartitionId: 202, CommitTimestamp: 303, Binlogs: []*datapb.FieldBinlog{fieldBinlog(10, 20, "insert")}}
	raw, err := avro.Marshal(base, SegmentToManifestEntry(segment))
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, avro.Unmarshal(base, raw, &record))
	record["future_field"] = "unknown"
	record["binlog_files"].([]any)[0].(map[string]any)["future_binlog_hint"] = "unknown nested field"
	var buf bytes.Buffer
	encoder, err := ocf.NewEncoderWithSchema(schema, &buf)
	require.NoError(t, err)
	require.NoError(t, encoder.Encode(record))
	require.NoError(t, encoder.Close())
	// Model a legacy reader that has no fields added after V1.
	decoder, err := ocf.NewDecoder(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	require.True(t, decoder.HasNext())
	var legacy struct {
		SegmentID   int64 `avro:"segment_id"`
		PartitionID int64 `avro:"partition_id"`
		Binlogs     []struct {
			FieldID int64        `avro:"field_id"`
			Binlogs []AvroBinlog `avro:"binlogs"`
		} `avro:"binlog_files"`
	}
	require.NoError(t, decoder.Decode(&legacy))
	assert.Equal(t, int64(101), legacy.SegmentID)
	assert.Equal(t, int64(202), legacy.PartitionID)
	require.Len(t, legacy.Binlogs, 1)
	assert.Equal(t, "insert", legacy.Binlogs[0].Binlogs[0].LogPath)
	restored, err := ParseSegmentManifest(buf.Bytes(), 99)
	require.NoError(t, err)
	assert.Equal(t, segment.GetSegmentId(), restored.GetSegmentId())
	assert.Equal(t, segment.GetCommitTimestamp(), restored.GetCommitTimestamp())
	require.Len(t, restored.GetBinlogs(), 1)
	assert.Equal(t, "insert", restored.GetBinlogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestCachedManifestWriterSchema(t *testing.T) {
	schema, err := ManifestSchema()
	require.NoError(t, err)
	want, err := ocf.FullSchemaMarshaler(schema)
	require.NoError(t, err)
	n, err := ManifestSchemaBytes()
	require.NoError(t, err)
	require.Equal(t, int64(len(want)), n)
	for i := range 16 {
		t.Run(fmt.Sprint(i), func(t *testing.T) {
			t.Parallel()
			id := int64(i + 1)
			data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: id})
			require.NoError(t, err)
			require.True(t, bytes.Contains(data, want))
			restored, err := ParseSegmentManifest(data, SnapshotFormatVersion)
			require.NoError(t, err)
			require.Equal(t, id, restored.GetSegmentId())
		})
	}
}

func TestManifestContainerAndLegacy(t *testing.T) {
	segment := &datapb.SegmentDescription{SegmentId: 101}
	for _, version := range []int{0, 1, 2, 3, 4, 5} {
		schema, err := ManifestSchemaByVersion(version)
		require.NoError(t, err)
		data, err := avro.Marshal(schema, SegmentToManifestEntry(segment))
		require.NoError(t, err)
		restored, err := ParseSegmentManifest(data, version)
		require.NoError(t, err)
		assert.Equal(t, int64(101), restored.GetSegmentId())
	}
	data, err := MarshalSegmentManifest(segment)
	require.NoError(t, err)
	assert.True(t, bytes.HasPrefix(data, []byte{'O', 'b', 'j', 1}))
	decoder, err := ocf.NewDecoder(bytes.NewReader(data))
	require.NoError(t, err)
	assert.Contains(t, decoder.Schema().String(), "commit_timestamp")
	for _, invalid := range [][]byte{data[:4], data[:len(data)-1]} {
		_, err := ParseSegmentManifest(invalid, SnapshotFormatVersion)
		require.Error(t, err)
	}
	_, err = ParseSegmentManifest([]byte("raw"), SnapshotFormatVersion)
	require.Error(t, err)
}

func TestParseSegmentManifestRejectsOCFForLegacyVersion(t *testing.T) {
	data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 101})
	require.NoError(t, err)

	for _, version := range []int{0, 1, 2, 3, 4, 5} {
		t.Run(fmt.Sprintf("V%d", version), func(t *testing.T) {
			segment, err := ParseSegmentManifest(data, version)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			assert.Nil(t, segment)
			assert.ErrorContains(t, err, fmt.Sprintf("snapshot format %d requires a raw binary manifest", version))
			assert.Equal(t, merr.SystemError, merr.GetErrorType(err))
			assert.False(t, merr.Status(err).GetRetriable())
		})
	}
}

func TestParseSegmentManifestRejectsInvalidBlockSizes(t *testing.T) {
	schema, err := ManifestSchema()
	require.NoError(t, err)
	var buf bytes.Buffer
	encoder, err := ocf.NewEncoderWithSchema(schema, &buf)
	require.NoError(t, err)
	require.NoError(t, encoder.Close())
	header := buf.Bytes()
	valid, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 101})
	require.NoError(t, err)
	withBlockHeader := func(prefix []byte, count, size int64) []byte {
		data := binary.AppendVarint(bytes.Clone(prefix), count)
		return binary.AppendVarint(data, size)
	}

	for _, tc := range []struct {
		name string
		data []byte
		want string
	}{
		{"oversized block", withBlockHeader(header, 1, 1<<30), "block size"},
		{"zero-count oversized block", withBlockHeader(header, 0, 1<<30), "block size"},
		{"oversized trailing block", withBlockHeader(valid, 1, 1<<30), "block size"},
		{"negative block size", withBlockHeader(header, 1, -1), "block size"},
		{"truncated header", header[:4], "framing"},
		{"truncated block count", append(bytes.Clone(header), 0x80), "framing"},
		{"truncated block size", binary.AppendVarint(bytes.Clone(header), 1), "framing"},
		{"truncated block data", withBlockHeader(header, 1, 1), "framing"},
		{"truncated block sync", withBlockHeader(header, 1, 0), "framing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A missing guard must not allocate the forged 1 GiB block in this test.
			// Validation must reject the file before creating the OCF decoder.
			patch := mockey.Mock(ocf.NewDecoder).Return(nil, errors.New("unexpected OCF decoder call")).Build()
			defer patch.UnPatch()
			segment, err := ParseSegmentManifest(tc.data, SnapshotFormatVersion)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			assert.Nil(t, segment)
			assert.ErrorContains(t, err, tc.want)
		})
	}
}

func TestParseSegmentManifestContainerCodecs(t *testing.T) {
	schema, err := ManifestSchema()
	require.NoError(t, err)
	for _, codec := range []ocf.CodecName{ocf.Null, ocf.Deflate, ocf.Snappy, ocf.ZStandard} {
		t.Run(string(codec), func(t *testing.T) {
			var buf bytes.Buffer
			encoder, err := ocf.NewEncoderWithSchema(schema, &buf, ocf.WithCodec(codec))
			require.NoError(t, err)
			require.NoError(t, encoder.Encode(SegmentToManifestEntry(&datapb.SegmentDescription{SegmentId: 101})))
			require.NoError(t, encoder.Close())
			segment, err := ParseSegmentManifest(buf.Bytes(), SnapshotFormatVersion)
			require.NoError(t, err)
			assert.Equal(t, int64(101), segment.GetSegmentId())
		})
	}
}

func TestManifestContainerFailures(t *testing.T) {
	schema, err := ManifestSchema()
	require.NoError(t, err)
	for _, count := range []int{0, 2} {
		var buf bytes.Buffer
		encoder, err := ocf.NewEncoderWithSchema(schema, &buf)
		require.NoError(t, err)
		for i := 0; i < count; i++ {
			require.NoError(t, encoder.Encode(SegmentToManifestEntry(&datapb.SegmentDescription{SegmentId: 1})))
		}
		require.NoError(t, encoder.Close())
		_, err = ParseSegmentManifest(buf.Bytes(), SnapshotFormatVersion)
		require.Error(t, err)
	}
	for _, version := range []int{-1} {
		require.Error(t, ValidateFormatVersion(version))
	}
	t.Run("encoder creation", func(t *testing.T) {
		patch := mockey.Mock(ocf.NewEncoderWithSchema).Return(nil, errors.New("header failure")).Build()
		defer patch.UnPatch()
		_, err := MarshalSegmentManifest(&datapb.SegmentDescription{})
		require.ErrorContains(t, err, "failed to create avro container")
	})
	t.Run("encoder close", func(t *testing.T) {
		patch := mockey.Mock((*ocf.Encoder).Close).Return(errors.New("flush failure")).Build()
		defer patch.UnPatch()
		_, err := MarshalSegmentManifest(&datapb.SegmentDescription{})
		require.ErrorContains(t, err, "failed to finalize avro container")
	})
}

func TestParseManifestFailures(t *testing.T) {
	t.Run("legacy schema", func(t *testing.T) {
		patch := mockey.Mock(ManifestSchemaByVersion).Return(nil, errors.New("schema failure")).Build()
		defer patch.UnPatch()
		_, err := ParseSegmentManifest([]byte{0}, 1)
		require.ErrorContains(t, err, "failed to get manifest schema")
	})
	t.Run("legacy data", func(t *testing.T) {
		_, err := ParseSegmentManifest(nil, 1)
		require.ErrorContains(t, err, "failed to parse avro data")
	})
	t.Run("container schema", func(t *testing.T) {
		data, err := avro.Marshal(ocf.HeaderSchema, ocf.Header{
			Magic: [4]byte{'O', 'b', 'j', 1},
			Meta:  map[string][]byte{"avro.schema": []byte("invalid")},
		})
		require.NoError(t, err)
		_, err = ParseSegmentManifest(data, SnapshotFormatVersion)
		require.ErrorContains(t, err, "failed to read avro container header")
	})
	t.Run("container record", func(t *testing.T) {
		var buf bytes.Buffer
		encoder, err := ocf.NewEncoder(`"string"`, &buf)
		require.NoError(t, err)
		require.NoError(t, encoder.Encode("wrong record type"))
		require.NoError(t, encoder.Close())
		_, err = ParseSegmentManifest(buf.Bytes(), SnapshotFormatVersion)
		require.ErrorContains(t, err, "failed to parse avro data")
	})
	t.Run("invalid first block", func(t *testing.T) {
		var buf bytes.Buffer
		schema, err := ManifestSchema()
		require.NoError(t, err)
		encoder, err := ocf.NewEncoderWithSchema(schema, &buf)
		require.NoError(t, err)
		require.NoError(t, encoder.Close())
		data := append(buf.Bytes(), 2, 0)
		data = append(data, make([]byte, 16)...)
		_, err = ParseSegmentManifest(data, SnapshotFormatVersion)
		require.ErrorContains(t, err, "failed to read avro container")
	})
	t.Run("invalid trailing block", func(t *testing.T) {
		data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 1})
		require.NoError(t, err)
		data = append(data, 2, 0)
		data = append(data, make([]byte, 16)...)
		_, err = ParseSegmentManifest(data, SnapshotFormatVersion)
		require.ErrorContains(t, err, "failed to read avro container")
	})
}

func TestFutureSnapshotVersion(t *testing.T) {
	metadata, err := ParseSnapshotMetadata([]byte(`{"format_version":99,"future_optional":"ignored"}`))
	require.NoError(t, err)
	assert.Equal(t, int32(99), metadata.GetFormatVersion())
	data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 123})
	require.NoError(t, err)
	segment, err := ParseSegmentManifest(data, 99)
	require.NoError(t, err)
	assert.Equal(t, int64(123), segment.GetSegmentId())
	_, err = ParseSnapshotMetadata([]byte(`{"format_version":-1}`))
	require.Error(t, err)
	_, err = ParseSegmentManifest(nil, -1)
	require.Error(t, err)
}

func TestLegacyV5MarkerAndFields(t *testing.T) {
	schema, err := ManifestSchemaV5()
	require.NoError(t, err)
	base, err := ManifestSchemaV4()
	require.NoError(t, err)
	segment := &datapb.SegmentDescription{SegmentId: 123, CommitTimestamp: 456, Binlogs: []*datapb.FieldBinlog{fieldBinlog(10, 20, "insert")}}
	raw, err := avro.Marshal(base, SegmentToManifestEntry(segment))
	require.NoError(t, err)
	var record map[string]any
	require.NoError(t, avro.Unmarshal(base, raw, &record))
	for _, marker := range []bool{false, true} {
		record["manifest_has_index"] = marker
		raw, err := avro.Marshal(schema, record)
		require.NoError(t, err)
		restored, err := ParseSegmentManifest(raw, 5)
		require.NoError(t, err)
		require.NotNil(t, restored.ManifestHasIndex)
		assert.Equal(t, marker, restored.GetManifestHasIndex())
		assert.Equal(t, segment.GetSegmentId(), restored.GetSegmentId())
		assert.Equal(t, segment.GetCommitTimestamp(), restored.GetCommitTimestamp())
		require.Len(t, restored.GetBinlogs(), 1)
		assert.Equal(t, "insert", restored.GetBinlogs()[0].GetBinlogs()[0].GetLogPath())
	}
}

func TestOCFManifestRetainsUpstreamIndexMarker(t *testing.T) {
	for _, marker := range []bool{false, true} {
		data, err := MarshalSegmentManifest(&datapb.SegmentDescription{SegmentId: 123, ManifestHasIndex: proto.Bool(marker)})
		require.NoError(t, err)
		segment, err := ParseSegmentManifest(data, SnapshotFormatVersion)
		require.NoError(t, err)
		require.NotNil(t, segment.ManifestHasIndex)
		assert.Equal(t, marker, segment.GetManifestHasIndex())
	}
}

func TestSegmentFieldLogicalSizesRoundTrip(t *testing.T) {
	sizes := &datapb.FieldLogicalSizes{Version: 1, RowCount: 2, Fields: map[int64]*datapb.FieldLogicalSize{
		101: {}, 104: {PayloadBytes: ^uint64(0), ValidityBits: 1 << 63},
	}}
	for _, snapshot := range []*datapb.FieldLogicalSizes{nil, sizes, {Version: 1, RowCount: 2}} {
		segment := &datapb.SegmentDescription{SegmentId: 7, NumOfRows: 2, StorageVersion: 3, FieldLogicalSizes: snapshot}
		data, err := MarshalSegmentManifest(segment)
		require.NoError(t, err)
		got, err := ParseSegmentManifest(data, SnapshotFormatVersion)
		require.NoError(t, err)
		require.True(t, proto.Equal(snapshot, got.GetFieldLogicalSizes()), "%v", got.GetFieldLogicalSizes())
	}
	for version := 0; version <= 5; version++ {
		schema, err := ManifestSchemaByVersion(version)
		require.NoError(t, err)
		raw, err := avro.Marshal(schema, SegmentToManifestEntry(&datapb.SegmentDescription{FieldLogicalSizes: sizes}))
		require.NoError(t, err)
		got, err := ParseSegmentManifest(raw, version)
		require.NoError(t, err)
		require.Nil(t, got.GetFieldLogicalSizes())
	}
}

func TestSegmentIndexTypeCompatibility(t *testing.T) {
	segment := &datapb.SegmentDescription{SegmentId: 101, IndexFiles: []*indexpb.IndexFilePathInfo{
		{IndexID: 10, BuildID: 20, IndexName: "custom_vector", IndexType: "HNSW_SQ", IndexParams: []*commonpb.KeyValuePair{{Key: "index_type", Value: "HNSW"}}},
		{IndexID: 11, BuildID: 21, IndexName: "custom_scalar", IndexType: "INVERTED"},
	}}
	data, err := MarshalSegmentManifest(segment)
	require.NoError(t, err)
	restored, err := ParseSegmentManifest(data, SnapshotFormatVersion)
	require.NoError(t, err)
	require.Len(t, restored.GetIndexFiles(), 2)
	assert.True(t, proto.Equal(segment.IndexFiles[0], restored.IndexFiles[0]))
	assert.True(t, proto.Equal(segment.IndexFiles[1], restored.IndexFiles[1]))
	assert.Equal(t, 6, SnapshotFormatVersion)

	// An old OCF reader has no explicit index_type field.
	decoder, err := ocf.NewDecoder(bytes.NewReader(data))
	require.NoError(t, err)
	require.True(t, decoder.HasNext())
	var legacy struct {
		IndexFiles []struct {
			IndexName   string             `avro:"index_name"`
			IndexParams []AvroKeyValuePair `avro:"index_params"`
		} `avro:"index_files"`
	}
	require.NoError(t, decoder.Decode(&legacy))
	require.Len(t, legacy.IndexFiles, 2)
	assert.Equal(t, "custom_vector", legacy.IndexFiles[0].IndexName)
	assert.Equal(t, "HNSW", legacy.IndexFiles[0].IndexParams[0].Value)

	for version := 0; version <= 6; version++ {
		t.Run(fmt.Sprint(version), func(t *testing.T) {
			writerVersion := version
			if version == 6 {
				writerVersion = 5
			}
			schema, err := ManifestSchemaByVersion(writerVersion)
			require.NoError(t, err)
			require.NotContains(t, schema.String(), `"index_type"`)
			record := SegmentToManifestEntry(segment)
			var data []byte
			if version == 6 {
				var buf bytes.Buffer
				encoder, err := ocf.NewEncoderWithSchema(schema, &buf)
				require.NoError(t, err)
				require.NoError(t, encoder.Encode(record))
				require.NoError(t, encoder.Close())
				data = buf.Bytes()
			} else {
				data, err = avro.Marshal(schema, record)
				require.NoError(t, err)
			}
			restored, err := ParseSegmentManifest(data, version)
			require.NoError(t, err)
			require.Len(t, restored.IndexFiles, 2)
			assert.Empty(t, restored.IndexFiles[0].GetIndexType())
			assert.Empty(t, restored.IndexFiles[1].GetIndexType())
			assert.Equal(t, "HNSW", restored.IndexFiles[0].IndexParams[0].Value)
		})
	}
}

func TestIndexEncryptionSnapshotRoundTrip(t *testing.T) {
	for _, state := range []indexpb.IndexEncryptionState{indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_PLAIN, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_ENCRYPTED} {
		segment := &datapb.SegmentDescription{SegmentId: 1, IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 10, EncryptionState: state}}}
		data, err := MarshalSegmentManifest(segment)
		require.NoError(t, err)
		restored, err := ParseSegmentManifest(data, SnapshotFormatVersion)
		require.NoError(t, err)
		require.Equal(t, state, restored.GetIndexFiles()[0].GetEncryptionState())
	}
	require.NotContains(t, AvroSchemaV5(), "encryption_state")
	require.Equal(t, indexpb.IndexEncryptionState_INDEX_ENCRYPTION_UNKNOWN, AvroToIndexFilePathInfo(AvroIndexFilePathInfo{}).GetEncryptionState())
}

func TestMarshalSegmentManifestStableIndexOrder(t *testing.T) {
	segment := &datapb.SegmentDescription{
		TextIndexFiles:    map[int64]*datapb.TextIndexStats{},
		JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{},
	}
	for _, id := range []int64{9, 2, 7, 1} {
		segment.TextIndexFiles[id] = &datapb.TextIndexStats{FieldID: id}
		segment.JsonKeyIndexFiles[id] = &datapb.JsonKeyStats{FieldID: id}
	}
	expected, err := MarshalSegmentManifest(segment)
	require.NoError(t, err)
	for i := 0; i < 20; i++ {
		actual, err := MarshalSegmentManifest(segment)
		require.NoError(t, err)
		expectedSegment, err := ParseSegmentManifest(expected, SnapshotFormatVersion)
		require.NoError(t, err)
		actualSegment, err := ParseSegmentManifest(actual, SnapshotFormatVersion)
		require.NoError(t, err)
		require.True(t, proto.Equal(expectedSegment, actualSegment))
	}
	text := TextIndexMapToAvro(segment.TextIndexFiles)
	json := JSONKeyIndexMapToAvro(segment.JsonKeyIndexFiles)
	for i, id := range []int64{1, 2, 7, 9} {
		require.Equal(t, id, text[i].FieldID)
		require.Equal(t, id, json[i].FieldID)
	}
}

func TestMarshalSnapshotMetadataUsesProtoNames(t *testing.T) {
	data, err := MarshalSnapshotMetadata(&datapb.SnapshotMetadata{
		FormatVersion: SnapshotFormatVersion,
		SnapshotInfo:  &datapb.SnapshotInfo{Id: 1, CollectionId: 100, S3Location: "s3://bucket/root/snapshots/100/metadata/1.json"},
		Collection:    &datapb.CollectionDescription{},
		ManifestList:  []string{"root/snapshots/100/manifests/1/10.avro"},
		SegmentIds:    []int64{10},
		Layout:        datapb.SnapshotLayout_SnapshotLayoutSelfContained,
	})
	require.NoError(t, err)
	var raw map[string]any
	require.NoError(t, json.Unmarshal(data, &raw))
	require.Contains(t, raw, "format_version")
	require.Contains(t, raw, "snapshot_info")
	require.Contains(t, raw, "manifest_list")
	require.Contains(t, raw, "segment_ids")
	require.NotContains(t, raw, "formatVersion")
	require.NotContains(t, raw, "snapshotInfo")
	require.NotContains(t, raw, "manifestList")
}

func TestRebaseSelfContainedBareS3LocationWithFullURIManifestRefs(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId: 10,
		Binlogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{
			{LogPath: "s3://bucket/old-root/files/insert_log/100/1/10/1"},
		}}},
	}
	err := RebaseSelfContainedSnapshotSegments(
		[]*datapb.SegmentDescription{segment},
		"old-root",
		"new-root",
		"old-root/snapshots/100/metadata/1.json",
	)
	require.NoError(t, err)
	require.Equal(t, "new-root/files/insert_log/100/1/10/1", segment.GetBinlogs()[0].GetBinlogs()[0].GetLogPath())
}

func TestRebaseSelfContainedV3TextAndJSONStatPaths(t *testing.T) {
	segment := &datapb.SegmentDescription{
		SegmentId:      10,
		StorageVersion: storageV3,
		ManifestPath:   storagev2.MarshalManifestPath("old-root/files/insert_log/100/1/10", 3),
		TextIndexFiles: map[int64]*datapb.TextIndexStats{
			101: {FieldID: 101, Files: []string{
				"old-root/files/insert_log/100/1/10/_stats/text_index.101/0",
				"manifest-owned/text",
				"bare_index.v3",
			}},
		},
		JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{
			102: {FieldID: 102, Files: []string{"inverted_index_0"}},
		},
	}
	err := RebaseSelfContainedSnapshotSegments(
		[]*datapb.SegmentDescription{segment},
		"old-root",
		"new-root",
		"old-root/snapshots/100/metadata/1.json",
	)
	require.NoError(t, err)
	require.Equal(t, []string{
		"new-root/files/insert_log/100/1/10/_stats/text_index.101/0",
		"manifest-owned/text",
		"bare_index.v3",
	}, segment.GetTextIndexFiles()[101].GetFiles())
	require.Equal(t, []string{"inverted_index_0"}, segment.GetJsonKeyIndexFiles()[102].GetFiles())
	require.Equal(t, storagev2.MarshalManifestPath("new-root/files/insert_log/100/1/10", 3), segment.GetManifestPath())
	require.NoError(t, RewriteTextIndexPaths(nil, func(src, _ string) (string, error) { return src, nil }))
}

func TestSnapshotFileRefCollectorJSONStatsClassification(t *testing.T) {
	c := NewSnapshotFileRefCollector(false)
	c.AddLegacySegment(&datapb.SegmentDescription{
		SegmentId: 7,
		JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{
			1: {Files: []string{"root/json-v1"}, JsonKeyStatsDataFormat: 1},
			2: {Files: []string{"root/json-v2"}, JsonKeyStatsDataFormat: 2},
		},
	})
	got := map[string]SnapshotFileType{}
	for _, ref := range c.Refs() {
		got[ref.NormalizedPath] = ref.Type
	}
	require.Equal(t, SnapshotFileTypeJSONKeyIndexFile, got["root/json-v1"])
	require.Equal(t, SnapshotFileTypeJSONStatsFile, got["root/json-v2"])
}

func TestFilterJSONFlatIndexFiles(t *testing.T) {
	schema := &schemapb.CollectionSchema{
		Fields: []*schemapb.FieldSchema{
			{FieldID: 101, DataType: schemapb.DataType_JSON},
			{FieldID: 102, DataType: schemapb.DataType_VarChar},
		},
	}
	indexes := []*indexpb.IndexInfo{
		{IndexID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "json"}}},
		{IndexID: 2, FieldID: 102, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
	}
	seg := &datapb.SegmentDescription{
		SegmentId: 10,
		IndexFiles: []*indexpb.IndexFilePathInfo{
			{IndexID: 1, FieldID: 101, BuildID: 1001},
			{IndexID: 3, FieldID: 101, BuildID: 1003, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "23"}}},
			{IndexID: 2, FieldID: 102, BuildID: 1002, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
			{IndexID: 4, FieldID: 101, BuildID: 1004, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "VARCHAR"}}},
		},
	}
	filtered, remaining, retired := FilterJSONFlatIndexFiles(schema, indexes, []*datapb.SegmentDescription{seg, nil}, []int64{1001, 1002, 1003, 1004})
	require.Len(t, filtered, 2)
	require.Nil(t, filtered[1])
	require.Len(t, seg.GetIndexFiles(), 4, "input segment must not be mutated")
	require.Len(t, filtered[0].GetIndexFiles(), 2)
	require.Equal(t, []int64{1002, 1004}, remaining)
	require.Equal(t, []int64{1001, 1003}, retired)
}

func TestSelectManifestIndexFiles_InlineAndSummary(t *testing.T) {
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 101, DataType: schemapb.DataType_JSON},
		{FieldID: 102, DataType: schemapb.DataType_FloatVector},
	}}
	definition := &indexpb.IndexInfo{
		IndexID: 2, FieldID: 102, IndexName: "captured",
		IndexParams: []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "AUTOINDEX"}},
		TypeParams:  []*commonpb.KeyValuePair{{Key: "dim", Value: "4"}},
	}
	live := LiveSnapshotIndexes(schema, []*indexpb.IndexInfo{
		nil,
		{IndexID: 1, FieldID: 101, IndexParams: []*commonpb.KeyValuePair{{Key: common.JSONCastTypeKey, Value: "JSON"}}},
		{IndexID: 99, FieldID: 999, IndexName: "missing_field"},
		definition,
	})
	require.Equal(t, map[int64]*indexpb.IndexInfo{2: definition}, live)
	segment := &datapb.SegmentDescription{SegmentId: 10, PartitionId: 1}
	manifest := storagev2.MarshalManifestPath("root/segment", 1)
	entry := storagev2.ManifestIndexInfo{
		IndexID: 2, FieldID: 102, BuildID: 42, IndexVersion: 1, IndexType: "FLAT", IndexName: "native",
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
		Path:                  "root/segment/_index/42/1", IndexFileKeys: []string{"idx"},
	}
	entries := []storagev2.ManifestIndexInfo{{IndexID: 1}, {IndexID: 3, BuildID: 99}, entry}
	files, err := SelectManifestIndexFiles("root", manifest, 100, segment, entries, live, nil)
	require.NoError(t, err)
	require.Len(t, files, 1)
	require.Equal(t, "captured", files[0].IndexName)
	require.Equal(t, []*commonpb.KeyValuePair{{Key: common.IndexTypeKey, Value: "FLAT"}, {Key: "dim", Value: "4"}}, files[0].IndexParams)
	require.Equal(t, "AUTOINDEX", definition.IndexParams[0].Value)

	badField, badPath := entry, entry
	badField.FieldID = 103
	badPath.Path = "root/other/_index/42/1"
	for _, invalid := range [][]storagev2.ManifestIndexInfo{{badField}, {entry, entry}, {badPath}} {
		files, err := SelectManifestIndexFiles("root", manifest, 100, segment, invalid, live, nil)
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
		require.Nil(t, files)
	}

	files, err = SelectManifestIndexFiles("root", manifest, 100, segment, entries, live, typeutil.NewUniqueSet())
	require.NoError(t, err)
	require.Empty(t, files)
	_, err = SelectManifestIndexFiles("root", manifest, 100, segment, entries, live, typeutil.NewUniqueSet(99))
	require.ErrorIs(t, err, merr.ErrDataIntegrity, "a selected build must have a definition")
}

func TestSegmentStatsOCFRoundTripAndCompatibility(t *testing.T) {
	stats := &datapb.Statistics{
		InsertBinlogSize:   128 * 1024 * 1024,
		StatsBinlogSize:    4096,
		DeltaBinlogSize:    2048,
		DeleteNumRows:      42,
		InsertBinlogCount:  3,
		DeltaBinlogCount:   1,
		TimestampQuantiles: []int64{100, 200, 300, 400, 500},
		TimestampFrom:      90,
		TimestampTo:        510,
		DeltaTimestampFrom: 520,
		DeltaTimestampTo:   550,
		NullCounts:         map[int64]int64{101: 5, 102: 0},
		LoadResource: &datapb.LoadResourceStatistics{
			ColumnGroups: []*datapb.ColumnGroupStatistics{
				{GroupId: 0, FieldIds: []int64{0, 1, 100}, MemorySize: 64 * 1024 * 1024},
				{GroupId: 101, FieldIds: []int64{101}, MemorySize: 64 * 1024 * 1024},
			},
		},
		Formats:            []string{"parquet", "lance"},
		ValidElementCounts: map[int64]int64{103: 999},
	}
	// Preserve protobuf unknown fields across OCF persistence.
	// Field number 99, wire type 0 (varint), value 7 => tag (99<<3)|0 = 792 (0x98, 0x06), val 0x07.
	stats.ProtoReflect().SetUnknown([]byte{0x98, 0x06, 0x07})

	segment := &datapb.SegmentDescription{
		SegmentId:        7001,
		PartitionId:      10,
		SegmentLevel:     datapb.SegmentLevel_L1,
		ChannelName:      "ch0",
		NumOfRows:        50000,
		StorageVersion:   3,
		ManifestHasIndex: proto.Bool(true),
		Stats:            stats,
		Deltalogs: []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{
			EntriesNum: 2, UpdateKeys: 37, TimestampFrom: 42, TimestampTo: 75,
		}}}},
	}

	data, err := MarshalSegmentManifest(segment)
	require.NoError(t, err)
	restored, err := ParseSegmentManifest(data, SnapshotFormatVersion)
	require.NoError(t, err)
	require.NotNil(t, restored.GetStats())
	require.Len(t, restored.GetDeltalogs(), 1)
	require.Len(t, restored.GetDeltalogs()[0].GetBinlogs(), 1)
	require.EqualValues(t, 37, restored.GetDeltalogs()[0].GetBinlogs()[0].GetUpdateKeys())
	assert.True(t, proto.Equal(stats, restored.GetStats()))
	assert.Equal(t, []byte{0x98, 0x06, 0x07}, []byte(restored.GetStats().ProtoReflect().GetUnknown()))

	// Distinguish Stats == nil (Avro null) from Stats == &datapb.Statistics{} (0-byte payload).
	nilStatsSeg := &datapb.SegmentDescription{SegmentId: 7002, StorageVersion: 3}
	nilData, err := MarshalSegmentManifest(nilStatsSeg)
	require.NoError(t, err)
	restoredNil, err := ParseSegmentManifest(nilData, SnapshotFormatVersion)
	require.NoError(t, err)
	assert.Nil(t, restoredNil.GetStats())

	emptyStatsSeg := &datapb.SegmentDescription{SegmentId: 7003, StorageVersion: 3, Stats: &datapb.Statistics{}}
	emptyData, err := MarshalSegmentManifest(emptyStatsSeg)
	require.NoError(t, err)
	restoredEmpty, err := ParseSegmentManifest(emptyData, SnapshotFormatVersion)
	require.NoError(t, err)
	require.NotNil(t, restoredEmpty.GetStats())
	assert.Zero(t, restoredEmpty.GetStats().GetInsertBinlogSize())

	// Forward compat: an old OCF reader struct without Stats skips the nullable bytes field.
	decoder, err := ocf.NewDecoder(bytes.NewReader(data))
	require.NoError(t, err)
	require.True(t, decoder.HasNext())
	var legacy struct {
		SegmentID      int64 `avro:"segment_id"`
		NumOfRows      int64 `avro:"num_of_rows"`
		StorageVersion int64 `avro:"storage_version"`
		DeltalogFiles  []struct {
			Binlogs []struct {
				EntriesNum    int64 `avro:"entries_num"`
				TimestampFrom int64 `avro:"timestamp_from"`
			} `avro:"binlogs"`
		} `avro:"deltalog_files"`
	}
	require.NoError(t, decoder.Decode(&legacy))
	assert.Equal(t, int64(7001), legacy.SegmentID)
	assert.Equal(t, int64(50000), legacy.NumOfRows)
	assert.Equal(t, int64(3), legacy.StorageVersion)
	require.Len(t, legacy.DeltalogFiles, 1)
	require.Len(t, legacy.DeltalogFiles[0].Binlogs, 1)
	require.EqualValues(t, 2, legacy.DeltalogFiles[0].Binlogs[0].EntriesNum)
	require.EqualValues(t, 42, legacy.DeltalogFiles[0].Binlogs[0].TimestampFrom)

	// Backward compat: V0-V5 raw binary and V6 OCF written with V5 schema decode Stats == nil.
	for version := 0; version <= 6; version++ {
		t.Run(fmt.Sprintf("legacy_v%d", version), func(t *testing.T) {
			writerVersion := version
			if version == 6 {
				writerVersion = 5
			}
			schema, err := ManifestSchemaByVersion(writerVersion)
			require.NoError(t, err)
			require.NotContains(t, schema.String(), `"name":"stats","type":["null","bytes"]`)
			require.NotContains(t, schema.String(), "update_keys")
			record := SegmentToManifestEntry(segment)
			var raw []byte
			if version == 6 {
				var buf bytes.Buffer
				enc, err := ocf.NewEncoderWithSchema(schema, &buf)
				require.NoError(t, err)
				require.NoError(t, enc.Encode(record))
				require.NoError(t, enc.Close())
				raw = buf.Bytes()
			} else {
				raw, err = avro.Marshal(schema, record)
				require.NoError(t, err)
			}
			parsed, err := ParseSegmentManifest(raw, version)
			require.NoError(t, err)
			assert.Nil(t, parsed.GetStats())
			require.Len(t, parsed.GetDeltalogs(), 1)
			require.Len(t, parsed.GetDeltalogs()[0].GetBinlogs(), 1)
			file := parsed.GetDeltalogs()[0].GetBinlogs()[0]
			require.EqualValues(t, 2, file.GetEntriesNum())
			require.EqualValues(t, 42, file.GetTimestampFrom())
			require.Zero(t, file.GetUpdateKeys())
		})
	}

	// Corrupt protobuf payload in Avro stats field returns ErrDataIntegrity.
	corruptBytes := []byte{0xff, 0xff, 0xff, 0xff}
	corruptEntry := SegmentToManifestEntry(&datapb.SegmentDescription{SegmentId: 7004})
	corruptEntry.Stats = &corruptBytes
	schema, err := ManifestSchema()
	require.NoError(t, err)
	var corruptBuf bytes.Buffer
	corruptEnc, err := ocf.NewEncoderWithSchema(schema, &corruptBuf, ocf.WithSchemaMarshaler(ocf.FullSchemaMarshaler))
	require.NoError(t, err)
	require.NoError(t, corruptEnc.Encode(corruptEntry))
	require.NoError(t, corruptEnc.Close())
	parsedCorrupt, err := ParseSegmentManifest(corruptBuf.Bytes(), SnapshotFormatVersion)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	assert.Nil(t, parsedCorrupt)

	// Invalid statistics counters (negative, NullCounts > NumOfRows, total size overflow)
	// are rejected at the OCF deserialization boundary.
	invalidCases := []*datapb.SegmentDescription{
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{StatsBinlogSize: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{DeltaBinlogSize: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{DeleteNumRows: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogCount: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{DeltaBinlogCount: -1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{TimestampQuantiles: []int64{10, -1}}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{NullCounts: map[int64]int64{100: -1}}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{NullCounts: map[int64]int64{101: 101}}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{ValidElementCounts: map[int64]int64{101: -2}}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{LoadResource: &datapb.LoadResourceStatistics{ColumnGroups: []*datapb.ColumnGroupStatistics{{GroupId: 0, MemorySize: -3}}}}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: math.MaxInt64, StatsBinlogSize: 1}},
		{SegmentId: 7004, NumOfRows: 100, Stats: &datapb.Statistics{InsertBinlogSize: math.MaxInt64 - 5, StatsBinlogSize: 5, DeltaBinlogSize: 1}},
	}
	for _, badSeg := range invalidCases {
		rawBad, marshalErr := MarshalSegmentManifest(badSeg)
		require.NoError(t, marshalErr)
		parsedBad, parseErr := ParseSegmentManifest(rawBad, SnapshotFormatVersion)
		require.ErrorIs(t, parseErr, merr.ErrDataIntegrity)
		assert.Nil(t, parsedBad)
	}

	// Invalid UTF-8 in proto3 string field triggers MarshalSegmentManifest error.
	badStatsSeg := &datapb.SegmentDescription{
		SegmentId: 7005,
		Stats:     &datapb.Statistics{Formats: []string{"\xff"}},
	}
	_, err = MarshalSegmentManifest(badStatsSeg)
	require.Error(t, err)

	// Convenience wrappers round-trip valid Stats and drop corrupt bytes cleanly.
	wrapped := ManifestEntryToSegment(SegmentToManifestEntry(segment))
	assert.True(t, proto.Equal(stats, wrapped.GetStats()))
	assert.Nil(t, ManifestEntryToSegment(corruptEntry).GetStats())
}

func TestInlineV3SegmentMetaPreservesAndValidatesStats(t *testing.T) {
	stats := &datapb.Statistics{
		InsertBinlogSize:   1024,
		StatsBinlogSize:    256,
		DeltaBinlogSize:    128,
		DeleteNumRows:      5,
		InsertBinlogCount:  2,
		DeltaBinlogCount:   1,
		TimestampQuantiles: []int64{100, 200},
		NullCounts:         map[int64]int64{101: 3},
		Formats:            []string{"parquet"},
	}
	seg := &datapb.SegmentDescription{
		SegmentId:        7101,
		PartitionId:      10,
		SegmentLevel:     datapb.SegmentLevel_L1,
		ChannelName:      "ch0",
		NumOfRows:        100,
		StorageVersion:   3,
		ManifestPath:     `{"base_path":"files/insert_log/100/10/7101","ver":2}`,
		ManifestHasIndex: proto.Bool(true),
		Stats:            stats,
	}
	meta := InlineV3SegmentMeta(seg, map[string]int32{"ch0": 0})
	require.True(t, proto.Equal(stats, meta.GetStats()))

	rebuilt, err := ReconstructInlineV3Segment(&datapb.StorageV2SegmentManifest{
		SegmentId:   7101,
		Manifest:    seg.GetManifestPath(),
		SegmentMeta: meta,
	}, []string{"ch0"})
	require.NoError(t, err)
	require.True(t, proto.Equal(stats, rebuilt.GetStats()))

	// Reject negative counters at inline reconstruction boundary.
	badMeta := proto.Clone(meta).(*datapb.SnapshotSegmentMeta)
	badMeta.Stats.InsertBinlogSize = -1
	_, err = ReconstructInlineV3Segment(&datapb.StorageV2SegmentManifest{
		SegmentId:   7101,
		Manifest:    seg.GetManifestPath(),
		SegmentMeta: badMeta,
	}, []string{"ch0"})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestCanInlineV3SegmentNormalizedStatsFiles(t *testing.T) {
	const base = "files/insert_log/100/10/7102"
	newSeg := func() *datapb.SegmentDescription {
		return &datapb.SegmentDescription{
			SegmentId:        7102,
			PartitionId:      10,
			SegmentLevel:     datapb.SegmentLevel_L1,
			ChannelName:      "ch0",
			NumOfRows:        100,
			StorageVersion:   3,
			ManifestPath:     `{"base_path":"` + base + `","ver":2}`,
			ManifestHasIndex: proto.Bool(true),
		}
	}

	t.Run("normalized empty text and json stats files with positive build ids inline", func(t *testing.T) {
		seg := newSeg()
		seg.TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 501}}
		seg.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{102: {FieldID: 102, BuildID: 502, JsonKeyStatsDataFormat: 3}}
		require.True(t, CanInlineV3Segment(seg))

		meta := InlineV3SegmentMeta(seg, map[string]int32{"ch0": 0})
		require.Equal(t, map[int64]int64{101: 501}, meta.GetTextIndexBuildIds())
		require.Equal(t, map[int64]int64{102: 502}, meta.GetJsonKeyIndexBuildIds())

		rebuilt, err := ReconstructInlineV3Segment(&datapb.StorageV2SegmentManifest{
			SegmentId:   seg.GetSegmentId(),
			Manifest:    seg.GetManifestPath(),
			SegmentMeta: meta,
		}, []string{"ch0"})
		require.NoError(t, err)
		require.EqualValues(t, 501, rebuilt.GetTextIndexFiles()[101].GetBuildID())
		require.Empty(t, rebuilt.GetTextIndexFiles()[101].GetFiles())
		require.EqualValues(t, 502, rebuilt.GetJsonKeyIndexFiles()[102].GetBuildID())
		require.Empty(t, rebuilt.GetJsonKeyIndexFiles()[102].GetFiles())
	})

	t.Run("empty stats files with zero build id rejected", func(t *testing.T) {
		seg := newSeg()
		seg.TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 0}}
		require.False(t, CanInlineV3Segment(seg))

		seg = newSeg()
		seg.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{102: {FieldID: 102, BuildID: 0}}
		require.False(t, CanInlineV3Segment(seg))
	})

	t.Run("non-empty legacy or cross-segment files still rejected even with positive build id", func(t *testing.T) {
		seg := newSeg()
		seg.TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 501, Files: []string{"files/text_log/index"}}}
		require.False(t, CanInlineV3Segment(seg))

		seg = newSeg()
		seg.JsonKeyIndexFiles = map[int64]*datapb.JsonKeyStats{102: {FieldID: 102, BuildID: 502, Files: []string{base + "0/_stats/json_stats.102/data"}}}
		require.False(t, CanInlineV3Segment(seg))

		seg = newSeg()
		seg.TextIndexFiles = map[int64]*datapb.TextIndexStats{101: {FieldID: 101, BuildID: 501, Files: []string{""}}}
		require.False(t, CanInlineV3Segment(seg))
	})
}
