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

// Package format serializes Milvus snapshot metadata and per-segment
// manifests used by snapshot export, restore, and external milvus-table refresh.
package format

import (
	"bytes"
	"cmp"
	"encoding/binary"
	"io"
	"math"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/iskorotkov/avro/v2"
	"github.com/iskorotkov/avro/v2/ocf"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	// SnapshotFormatVersion identifies snapshots written by this implementation.
	// The gated V6 storagev2_manifest_list.segment_meta extension requires upgraded
	// readers before dataCoord.snapshot.inlineV3MetadataEnabled can be enabled.
	// Future readers must retain V0-V5 binary decoding and V6 OCF support.
	// Portable bundles must preserve compatibility with V6 readers: keep OCF
	// framing and supported codecs, preserve existing field names, types and
	// meanings, and make new fields safe to ignore. Referenced snapshots that
	// defer index files to the segment manifest require a reader that supports
	// that metadata. Export them before restoring on older readers.
	SnapshotFormatVersion = 6
	// SelfDescribingManifestVersion is the first format requiring OCF manifests.
	// It must remain 6 when SnapshotFormatVersion increases, so V6 OCF manifests
	// remain readable and V0-V5 manifests retain their raw binary format.
	SelfDescribingManifestVersion = 6

	ocfMagic = "Obj\x01"
)

var (
	manifestSchemaOnce sync.Once
	manifestSchema     avro.Schema
	manifestSchemaErr  error

	manifestSchemaV1Once sync.Once
	manifestSchemaV1     avro.Schema
	manifestSchemaV1Err  error

	manifestSchemaV2Once sync.Once
	manifestSchemaV2     avro.Schema
	manifestSchemaV2Err  error

	manifestSchemaV3Once sync.Once
	manifestSchemaV3     avro.Schema
	manifestSchemaV3Err  error

	manifestSchemaV4Once sync.Once
	manifestSchemaV4     avro.Schema
	manifestSchemaV4Err  error

	manifestSchemaV5Once sync.Once
	manifestSchemaV5     avro.Schema
	manifestSchemaV5Err  error
)

// ManifestSchema returns the OCF writer schema; historical raw schemas stay unchanged.
func ManifestSchema() (avro.Schema, error) {
	manifestSchemaOnce.Do(func() {
		schema := strings.Replace(AvroSchemaV5(),
			`{"name": "index_store_path_version", "type": "int", "default": 0}`,
			`{"name": "index_store_path_version", "type": "int", "default": 0},
			{"name": "index_type", "type": "string", "default": ""},
			{"name": "encryption_state", "type": "int", "default": 0}`, 1)
		schema = strings.Replace(schema, `{"name": "manifest_has_index", "type": "boolean", "default": false},`,
			`{"name": "manifest_has_index", "type": "boolean", "default": false},
			{"name": "field_logical_sizes", "default": null, "type": ["null", {"type": "record", "name": "FieldLogicalSizes", "fields": [
				{"name": "version", "type": "long"}, {"name": "row_count", "type": "long"},
				{"name": "fields", "type": {"type": "array", "items": {"type": "record", "name": "FieldLogicalSize", "fields": [
					{"name": "field_id", "type": "long"},
					{"name": "payload_bytes", "type": {"name": "Unsigned64BE", "type": "fixed", "size": 8}},
					{"name": "validity_bits", "type": "Unsigned64BE"}
				]}}}
			]}]},
			{"name": "stats", "type": ["null", "bytes"], "default": null},`, 1)
		schema = strings.Replace(schema, `{"name": "entries_num", "type": "long"},`,
			`{"name": "entries_num", "type": "long"},
			{"name": "update_keys", "type": "long", "default": 0},`, 1)
		manifestSchema, manifestSchemaErr = avro.Parse(schema)
	})
	return manifestSchema, manifestSchemaErr
}

// ManifestSchemaV1 returns the Avro schema used by legacy snapshot manifests.
func ManifestSchemaV1() (avro.Schema, error) {
	manifestSchemaV1Once.Do(func() {
		manifestSchemaV1, manifestSchemaV1Err = avro.Parse(AvroSchemaV1())
	})
	return manifestSchemaV1, manifestSchemaV1Err
}

// ManifestSchemaV2 returns the Avro schema used by version-2 snapshot manifests.
func ManifestSchemaV2() (avro.Schema, error) {
	manifestSchemaV2Once.Do(func() {
		manifestSchemaV2, manifestSchemaV2Err = avro.Parse(AvroSchemaV2())
	})
	return manifestSchemaV2, manifestSchemaV2Err
}

// ManifestSchemaV3 returns the Avro schema used by current snapshot manifests.
func ManifestSchemaV3() (avro.Schema, error) {
	manifestSchemaV3Once.Do(func() {
		manifestSchemaV3, manifestSchemaV3Err = avro.Parse(AvroSchemaV3())
	})
	return manifestSchemaV3, manifestSchemaV3Err
}

// ManifestSchemaV4 returns the Avro schema used by version 4 snapshot manifests.
func ManifestSchemaV4() (avro.Schema, error) {
	manifestSchemaV4Once.Do(func() {
		manifestSchemaV4, manifestSchemaV4Err = avro.Parse(AvroSchemaV4())
	})
	return manifestSchemaV4, manifestSchemaV4Err
}

// ManifestSchemaV5 returns the historical version-5 raw binary schema.
func ManifestSchemaV5() (avro.Schema, error) {
	manifestSchemaV5Once.Do(func() {
		manifestSchemaV5, manifestSchemaV5Err = avro.Parse(AvroSchemaV5())
	})
	return manifestSchemaV5, manifestSchemaV5Err
}

// ManifestSchemaByVersion selects historical raw binary schemas.
// OCF manifests carry their own writer schema.
func ManifestSchemaByVersion(version int) (avro.Schema, error) {
	switch version {
	case 0, 1:
		return ManifestSchemaV1()
	case 2:
		return ManifestSchemaV2()
	case 3:
		return ManifestSchemaV3()
	case 4:
		return ManifestSchemaV4()
	case 5:
		return ManifestSchemaV5()
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported manifest schema version: %d", version)
	}
}

// ValidateFormatVersion validates the identifier, not a reader ceiling.
// OCF embeds the writer schema; future changes must preserve compatibility.
func ValidateFormatVersion(version int) error {
	if version < 0 {
		return merr.WrapErrServiceInternalMsg("invalid snapshot format version: %d", version)
	}
	return nil
}

// MarshalSnapshotMetadata serializes a snapshot metadata message using the
// canonical snake_case protojson format expected by Milvus and external tools.
func MarshalSnapshotMetadata(metadata *datapb.SnapshotMetadata) ([]byte, error) {
	if metadata == nil {
		return nil, merr.WrapErrServiceInternalMsg("snapshot metadata cannot be nil")
	}
	opts := protojson.MarshalOptions{
		Multiline:       true,
		Indent:          "  ",
		UseProtoNames:   true,
		EmitUnpopulated: false,
	}
	data, err := opts.Marshal(metadata)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to marshal metadata JSON")
	}
	return data, nil
}

// ParseSnapshotMetadata deserializes a snapshot metadata JSON file.
func ParseSnapshotMetadata(data []byte) (*datapb.SnapshotMetadata, error) {
	metadata := &datapb.SnapshotMetadata{}
	opts := protojson.UnmarshalOptions{
		DiscardUnknown: true,
	}
	if err := opts.Unmarshal(data, metadata); err != nil {
		return nil, merr.WrapErrDataIntegrity(err, "failed to parse metadata JSON")
	}
	if err := ValidateFormatVersion(int(metadata.GetFormatVersion())); err != nil {
		return nil, merr.Wrap(err, "invalid snapshot metadata")
	}
	return metadata, nil
}

// ManifestEntry represents a single segment record in a snapshot manifest Avro file.
type ManifestEntry struct {
	SegmentID         int64                   `avro:"segment_id"`
	PartitionID       int64                   `avro:"partition_id"`
	SegmentLevel      int64                   `avro:"segment_level"`
	BinlogFiles       []AvroFieldBinlog       `avro:"binlog_files"`
	DeltalogFiles     []AvroFieldBinlog       `avro:"deltalog_files"`
	IndexFiles        []AvroIndexFilePathInfo `avro:"index_files"`
	ChannelName       string                  `avro:"channel_name"`
	NumOfRows         int64                   `avro:"num_of_rows"`
	StatslogFiles     []AvroFieldBinlog       `avro:"statslog_files"`
	Bm25StatslogFiles []AvroFieldBinlog       `avro:"bm25_statslog_files"`
	TextIndexFiles    []AvroTextIndexEntry    `avro:"text_index_files"`
	JSONKeyIndexFiles []AvroJSONKeyIndexEntry `avro:"json_key_index_files"`
	StartPosition     *AvroMsgPosition        `avro:"start_position"`
	DmlPosition       *AvroMsgPosition        `avro:"dml_position"`
	StorageVersion    int64                   `avro:"storage_version"`
	IsSorted          bool                    `avro:"is_sorted"`
	CommitTimestamp   int64                   `avro:"commit_timestamp"`
	ManifestHasIndex  bool                    `avro:"manifest_has_index"`
	FieldLogicalSizes *AvroFieldLogicalSizes  `avro:"field_logical_sizes"`
	Stats             *[]byte                 `avro:"stats"`

	// manifestHasIndexPresent follows the embedded OCF writer schema or the
	// legacy binary format version. It is not serialized, so an absent marker
	// remains distinguishable from an explicit false value.
	manifestHasIndexPresent bool
}

// Avro has no uint64. A fixed eight-byte big-endian value retains the full
// unsigned range (including an explicitly measured zero) across languages.
// The array is FieldID-sorted for deterministic conversion.
type AvroFieldLogicalSizes struct {
	Version  int64                  `avro:"version"`
	RowCount int64                  `avro:"row_count"`
	Fields   []AvroFieldLogicalSize `avro:"fields"`
}

type AvroFieldLogicalSize struct {
	FieldID      int64   `avro:"field_id"`
	PayloadBytes [8]byte `avro:"payload_bytes"`
	ValidityBits [8]byte `avro:"validity_bits"`
}

func fieldLogicalSizesToAvro(s *datapb.FieldLogicalSizes) *AvroFieldLogicalSizes {
	if s == nil {
		return nil
	}
	out := &AvroFieldLogicalSizes{Version: int64(s.GetVersion()), RowCount: s.GetRowCount(), Fields: make([]AvroFieldLogicalSize, 0, len(s.Fields))}
	for id, size := range s.Fields {
		if size != nil {
			entry := AvroFieldLogicalSize{FieldID: id}
			binary.BigEndian.PutUint64(entry.PayloadBytes[:], size.PayloadBytes)
			binary.BigEndian.PutUint64(entry.ValidityBits[:], size.ValidityBits)
			out.Fields = append(out.Fields, entry)
		}
	}
	sort.Slice(out.Fields, func(i, j int) bool { return out.Fields[i].FieldID < out.Fields[j].FieldID })
	return out
}

func fieldLogicalSizesFromAvro(s *AvroFieldLogicalSizes) *datapb.FieldLogicalSizes {
	if s == nil || s.Version < 0 || s.Version > math.MaxUint32 {
		return nil
	}
	out := &datapb.FieldLogicalSizes{Version: uint32(s.Version), RowCount: s.RowCount, Fields: make(map[int64]*datapb.FieldLogicalSize, len(s.Fields))}
	for _, e := range s.Fields {
		if _, duplicate := out.Fields[e.FieldID]; duplicate {
			return nil // ambiguous optional statistics are unknown
		}
		out.Fields[e.FieldID] = &datapb.FieldLogicalSize{PayloadBytes: binary.BigEndian.Uint64(e.PayloadBytes[:]), ValidityBits: binary.BigEndian.Uint64(e.ValidityBits[:])}
	}
	return out
}

// AvroFieldBinlog represents datapb.FieldBinlog in Avro-compatible format.
type AvroFieldBinlog struct {
	FieldID     int64        `avro:"field_id"`
	ChildFields []int64      `avro:"child_fields"`
	Format      string       `avro:"format"`
	Binlogs     []AvroBinlog `avro:"binlogs"`
}

// AvroBinlog represents datapb.Binlog in Avro-compatible format.
type AvroBinlog struct {
	EntriesNum    int64  `avro:"entries_num"`
	UpdateKeys    int64  `avro:"update_keys"`
	TimestampFrom int64  `avro:"timestamp_from"`
	TimestampTo   int64  `avro:"timestamp_to"`
	LogPath       string `avro:"log_path"`
	LogSize       int64  `avro:"log_size"`
	LogID         int64  `avro:"log_id"`
	MemorySize    int64  `avro:"memory_size"`
}

// AvroIndexFilePathInfo represents indexpb.IndexFilePathInfo in Avro-compatible format.
type AvroIndexFilePathInfo struct {
	EncryptionState           int32              `avro:"encryption_state"`
	IndexType                 string             `avro:"index_type"`
	SegmentID                 int64              `avro:"segment_id"`
	FieldID                   int64              `avro:"field_id"`
	IndexID                   int64              `avro:"index_id"`
	BuildID                   int64              `avro:"build_id"`
	IndexName                 string             `avro:"index_name"`
	IndexParams               []AvroKeyValuePair `avro:"index_params"`
	IndexFilePaths            []string           `avro:"index_file_paths"`
	SerializedSize            int64              `avro:"serialized_size"`
	IndexVersion              int64              `avro:"index_version"`
	NumRows                   int64              `avro:"num_rows"`
	CurrentIndexVersion       int32              `avro:"current_index_version"`
	CurrentScalarIndexVersion int32              `avro:"current_scalar_index_version"`
	MemSize                   int64              `avro:"mem_size"`
	IndexStorePathVersion     int32              `avro:"index_store_path_version"`
}

// AvroKeyValuePair represents commonpb.KeyValuePair in Avro-compatible format.
type AvroKeyValuePair struct {
	Key   string `avro:"key"`
	Value string `avro:"value"`
}

// AvroMsgPosition represents msgpb.MsgPosition in Avro-compatible format.
type AvroMsgPosition struct {
	ChannelName string `avro:"channel_name"`
	MsgID       []byte `avro:"msg_id"`
	MsgGroup    string `avro:"msg_group"`
	Timestamp   int64  `avro:"timestamp"`
}

// AvroTextIndexStats represents datapb.TextIndexStats in Avro-compatible format.
type AvroTextIndexStats struct {
	FieldID                   int64    `avro:"field_id"`
	Version                   int64    `avro:"version"`
	Files                     []string `avro:"files"`
	LogSize                   int64    `avro:"log_size"`
	MemorySize                int64    `avro:"memory_size"`
	BuildID                   int64    `avro:"build_id"`
	CurrentScalarIndexVersion int32    `avro:"current_scalar_index_version"`
}

// AvroJSONKeyStats represents datapb.JsonKeyStats in Avro-compatible format.
type AvroJSONKeyStats struct {
	FieldID                int64    `avro:"field_id"`
	Version                int64    `avro:"version"`
	Files                  []string `avro:"files"`
	LogSize                int64    `avro:"log_size"`
	MemorySize             int64    `avro:"memory_size"`
	BuildID                int64    `avro:"build_id"`
	JSONKeyStatsDataFormat int64    `avro:"json_key_stats_data_format"`
}

// AvroTextIndexEntry wraps AvroTextIndexStats with its field ID.
type AvroTextIndexEntry struct {
	FieldID int64               `avro:"field_id"`
	Stats   *AvroTextIndexStats `avro:"stats"`
}

// AvroJSONKeyIndexEntry wraps AvroJSONKeyStats with its field ID.
type AvroJSONKeyIndexEntry struct {
	FieldID int64             `avro:"field_id"`
	Stats   *AvroJSONKeyStats `avro:"stats"`
}

// The V6 writer schema is immutable. Only share its full JSON representation:
// every OCF still has a private encoder, header and random sync marker.
var manifestSchemaJSON = sync.OnceValues(func() ([]byte, error) {
	schema, err := ManifestSchema()
	if err != nil {
		return nil, err
	}
	return ocf.FullSchemaMarshaler(schema)
})

// ManifestSchemaBytes is a lower bound for each self-describing OCF.
func ManifestSchemaBytes() (int64, error) {
	data, err := manifestSchemaJSON()
	return int64(len(data)), err
}

// MarshalSegmentManifest writes one segment in an OCF with its complete writer schema.
func MarshalSegmentManifest(segment *datapb.SegmentDescription) ([]byte, error) {
	avroSchema, err := ManifestSchema()
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to get manifest schema")
	}
	var buf bytes.Buffer
	encoder, err := ocf.NewEncoderWithSchema(avroSchema, &buf, ocf.WithSchemaMarshaler(func(avro.Schema) ([]byte, error) {
		return manifestSchemaJSON()
	}))
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to create avro container")
	}
	entry, err := segmentToManifestEntry(segment)
	if err != nil {
		_ = encoder.Close()
		return nil, err
	}
	if err := encoder.Encode(entry); err != nil {
		_ = encoder.Close()
		return nil, merr.WrapErrServiceInternalErr(err, "failed to serialize entry to avro")
	}
	if err := encoder.Close(); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to finalize avro container")
	}
	return buf.Bytes(), nil
}

// ParseSegmentManifest requires OCF with embedded writer schemas for V6+ and
// exact historical raw binary schemas for V0-V5.
func ParseSegmentManifest(data []byte, formatVersion int) (*datapb.SegmentDescription, error) {
	if err := ValidateFormatVersion(formatVersion); err != nil {
		return nil, merr.Wrap(err, "incompatible snapshot format")
	}
	if bytes.HasPrefix(data, []byte(ocfMagic)) {
		if formatVersion < SelfDescribingManifestVersion {
			return nil, merr.WrapErrDataIntegrityMsg("snapshot format %d requires a raw binary manifest, got an avro container", formatVersion)
		}
		if err := validateOCFBlockSizes(data); err != nil {
			return nil, err
		}
		decoder, err := ocf.NewDecoder(bytes.NewReader(data))
		if err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to read avro container header")
		}
		if !decoder.HasNext() {
			if err := decoder.Error(); err != nil {
				return nil, merr.WrapErrServiceInternalErr(err, "failed to read avro container")
			}
			return nil, merr.WrapErrServiceInternalMsg("empty avro manifest container")
		}
		var record ManifestEntry
		if err := decoder.Decode(&record); err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to parse avro data")
		}
		if decoder.HasNext() {
			return nil, merr.WrapErrServiceInternalMsg("avro manifest container contains multiple records")
		}
		if err := decoder.Error(); err != nil {
			return nil, merr.WrapErrServiceInternalErr(err, "failed to read avro container")
		}
		// OCF presence follows the embedded schema, independent of the outer
		// snapshot version; older schemas do not carry the sticky index marker.
		if schema, ok := decoder.Schema().(*avro.RecordSchema); ok {
			for _, field := range schema.Fields() {
				if field.Name() == "manifest_has_index" {
					record.manifestHasIndexPresent = true
					break
				}
			}
		}
		segment, err := manifestEntryToSegment(record)
		if err != nil {
			return nil, err
		}
		return segment, nil
	}
	if formatVersion >= SelfDescribingManifestVersion {
		return nil, merr.WrapErrServiceInternalMsg("snapshot format %d requires an avro container", formatVersion)
	}
	avroSchema, err := ManifestSchemaByVersion(formatVersion)
	if err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to get manifest schema for version %d", formatVersion)
	}
	var record ManifestEntry
	if err := avro.Unmarshal(avroSchema, data, &record); err != nil {
		return nil, merr.WrapErrServiceInternalErr(err, "failed to parse avro data")
	}
	record.manifestHasIndexPresent = formatVersion >= 5
	segment, err := manifestEntryToSegment(record)
	if err != nil {
		return nil, err
	}
	return segment, nil
}

// validateOCFBlockSizes scans framing without allocating block buffers. The OCF
// decoder allocates from declared block sizes before checking for truncated input.
func validateOCFBlockSizes(data []byte) error {
	reader := avro.NewReader(nil, 0).Reset(data)
	var header ocf.Header
	reader.ReadVal(ocf.HeaderSchema, &header)
	for reader.Error == nil {
		reader.Peek()
		if reader.Error == io.EOF {
			return nil
		}
		_ = reader.ReadLong() // Record count does not affect block allocation.
		size := reader.ReadLong()
		if reader.Error != nil {
			break
		}
		if size < 0 || size > int64(len(data)) {
			return merr.WrapErrDataIntegrityMsg("invalid avro container block size %d for %d input bytes", size, len(data))
		}
		reader.SkipNBytesInt64(size)
		reader.SkipNBytes(len(header.Sync))
	}
	return merr.WrapErrDataIntegrity(reader.Error, "failed to read avro container framing")
}

// SegmentToManifestEntry converts a protobuf SegmentDescription to Avro format,
// dropping Stats on marshal failure; use MarshalSegmentManifest to surface errors.
func SegmentToManifestEntry(segment *datapb.SegmentDescription) ManifestEntry {
	entry, _ := segmentToManifestEntry(segment)
	return entry
}

func segmentToManifestEntry(segment *datapb.SegmentDescription) (ManifestEntry, error) {
	var avroBinlogFiles []AvroFieldBinlog
	for _, binlog := range segment.GetBinlogs() {
		avroBinlogFiles = append(avroBinlogFiles, FieldBinlogToAvro(binlog))
	}

	var avroDeltalogFiles []AvroFieldBinlog
	for _, deltalog := range segment.GetDeltalogs() {
		avroDeltalogFiles = append(avroDeltalogFiles, FieldBinlogToAvro(deltalog))
	}

	var avroStatslogFiles []AvroFieldBinlog
	for _, statslog := range segment.GetStatslogs() {
		avroStatslogFiles = append(avroStatslogFiles, FieldBinlogToAvro(statslog))
	}

	var avroBm25StatslogFiles []AvroFieldBinlog
	for _, bm25Statslog := range segment.GetBm25Statslogs() {
		avroBm25StatslogFiles = append(avroBm25StatslogFiles, FieldBinlogToAvro(bm25Statslog))
	}

	var avroIndexFiles []AvroIndexFilePathInfo
	for _, indexFile := range segment.GetIndexFiles() {
		avroIndexFiles = append(avroIndexFiles, IndexFilePathInfoToAvro(indexFile))
	}

	entry := ManifestEntry{
		SegmentID:         segment.GetSegmentId(),
		PartitionID:       segment.GetPartitionId(),
		SegmentLevel:      int64(segment.GetSegmentLevel()),
		BinlogFiles:       avroBinlogFiles,
		DeltalogFiles:     avroDeltalogFiles,
		IndexFiles:        avroIndexFiles,
		ChannelName:       segment.GetChannelName(),
		NumOfRows:         segment.GetNumOfRows(),
		StatslogFiles:     avroStatslogFiles,
		Bm25StatslogFiles: avroBm25StatslogFiles,
		TextIndexFiles:    TextIndexMapToAvro(segment.GetTextIndexFiles()),
		JSONKeyIndexFiles: JSONKeyIndexMapToAvro(segment.GetJsonKeyIndexFiles()),
		StartPosition:     MsgPositionToAvro(segment.GetStartPosition()),
		DmlPosition:       MsgPositionToAvro(segment.GetDmlPosition()),
		StorageVersion:    segment.GetStorageVersion(),
		IsSorted:          segment.GetIsSorted(),
		CommitTimestamp:   int64(segment.GetCommitTimestamp()),
		ManifestHasIndex:  segment.GetManifestHasIndex(),
		FieldLogicalSizes: fieldLogicalSizesToAvro(segment.GetFieldLogicalSizes()),

		manifestHasIndexPresent: segment.ManifestHasIndex != nil,
	}
	if stats := segment.GetStats(); stats != nil {
		encoded, err := proto.MarshalOptions{Deterministic: true}.Marshal(stats)
		if err != nil {
			return entry, merr.WrapErrServiceInternalErr(err, "failed to marshal segment stats")
		}
		entry.Stats = &encoded
	}
	return entry, nil
}

// ManifestEntryToSegment returns nil for invalid delta counters and leaves Stats
// nil on statistics decode failure. Use ParseSegmentManifest to surface errors.
func ManifestEntryToSegment(record ManifestEntry) *datapb.SegmentDescription {
	segment, _ := manifestEntryToSegment(record)
	return segment
}

func manifestEntryToSegment(record ManifestEntry) (*datapb.SegmentDescription, error) {
	segment := &datapb.SegmentDescription{
		SegmentId:         record.SegmentID,
		PartitionId:       record.PartitionID,
		SegmentLevel:      datapb.SegmentLevel(record.SegmentLevel),
		ChannelName:       record.ChannelName,
		NumOfRows:         record.NumOfRows,
		StartPosition:     AvroToMsgPosition(record.StartPosition),
		DmlPosition:       AvroToMsgPosition(record.DmlPosition),
		StorageVersion:    record.StorageVersion,
		IsSorted:          record.IsSorted,
		CommitTimestamp:   uint64(record.CommitTimestamp),
		FieldLogicalSizes: fieldLogicalSizesFromAvro(record.FieldLogicalSizes),
	}
	if record.manifestHasIndexPresent {
		segment.ManifestHasIndex = proto.Bool(record.ManifestHasIndex)
	}

	for _, binlogFile := range record.BinlogFiles {
		segment.Binlogs = append(segment.Binlogs, AvroToFieldBinlog(binlogFile))
	}
	var deltaKeys int64
	for _, deltalogFile := range record.DeltalogFiles {
		for _, file := range deltalogFile.Binlogs {
			keys := file.UpdateKeys
			if keys == 0 {
				keys = file.EntriesNum // Legacy DELETE files have one entry per key.
			}
			// Each UPDATE row must carry at least one key.
			invalidUpdate := file.UpdateKeys > 0 && (file.EntriesNum == 0 || file.UpdateKeys < file.EntriesNum)
			if invalidUpdate || keys < 0 || file.EntriesNum < 0 || keys > math.MaxInt64-deltaKeys {
				return nil, merr.WrapErrDataIntegrityMsg("segment %d has invalid delta key count at log %d", record.SegmentID, file.LogID)
			}
			deltaKeys += keys
		}
		segment.Deltalogs = append(segment.Deltalogs, AvroToFieldBinlog(deltalogFile))
	}
	for _, statslogFile := range record.StatslogFiles {
		segment.Statslogs = append(segment.Statslogs, AvroToFieldBinlog(statslogFile))
	}
	for _, bm25StatslogFile := range record.Bm25StatslogFiles {
		segment.Bm25Statslogs = append(segment.Bm25Statslogs, AvroToFieldBinlog(bm25StatslogFile))
	}
	for _, indexFile := range record.IndexFiles {
		segment.IndexFiles = append(segment.IndexFiles, AvroToIndexFilePathInfo(indexFile))
	}
	segment.TextIndexFiles = AvroToTextIndexMap(record.TextIndexFiles)
	segment.JsonKeyIndexFiles = AvroToJSONKeyIndexMap(record.JSONKeyIndexFiles)
	if record.Stats != nil {
		stats := &datapb.Statistics{}
		if err := proto.Unmarshal(*record.Stats, stats); err != nil {
			return segment, merr.WrapErrDataIntegrity(err, "failed to unmarshal segment stats from manifest")
		}
		if err := validateSegmentStatistics(stats, record.SegmentID, record.NumOfRows); err != nil {
			return segment, err
		}
		segment.Stats = stats
	}
	return segment, nil
}

func validateSegmentStatistics(stats *datapb.Statistics, segmentID, numOfRows int64) error {
	insertSize := stats.GetInsertBinlogSize()
	statsSize := stats.GetStatsBinlogSize()
	deltaSize := stats.GetDeltaBinlogSize()
	if insertSize < 0 ||
		statsSize < 0 ||
		deltaSize < 0 ||
		stats.GetDeleteNumRows() < 0 ||
		stats.GetUpdateNumRows() < 0 ||
		stats.GetInsertBinlogCount() < 0 ||
		stats.GetDeltaBinlogCount() < 0 {
		return merr.WrapErrDataIntegrityMsg("segment %d has negative statistics counters", segmentID)
	}
	if stats.GetUpdateNumRows() > math.MaxInt64-stats.GetDeleteNumRows() {
		return merr.WrapErrDataIntegrityMsg("segment %d total delta key count overflows int64", segmentID)
	}
	if insertSize > math.MaxInt64-statsSize || insertSize+statsSize > math.MaxInt64-deltaSize {
		return merr.WrapErrDataIntegrityMsg("segment %d total binlog size overflows int64", segmentID)
	}
	for _, quantile := range stats.GetTimestampQuantiles() {
		if quantile < 0 {
			return merr.WrapErrDataIntegrityMsg("segment %d has negative timestamp quantile %d", segmentID, quantile)
		}
	}
	for fieldID, count := range stats.GetNullCounts() {
		if count < 0 || (numOfRows >= 0 && count > numOfRows) {
			return merr.WrapErrDataIntegrityMsg("segment %d field %d has invalid null count %d for %d rows", segmentID, fieldID, count, numOfRows)
		}
	}
	for fieldID, count := range stats.GetValidElementCounts() {
		if count < 0 {
			return merr.WrapErrDataIntegrityMsg("segment %d field %d has negative valid element count %d", segmentID, fieldID, count)
		}
	}
	for _, group := range stats.GetLoadResource().GetColumnGroups() {
		if group.GetMemorySize() < 0 {
			return merr.WrapErrDataIntegrityMsg("segment %d column group %d has negative memory size %d", segmentID, group.GetGroupId(), group.GetMemorySize())
		}
	}
	return nil
}

// FieldBinlogToAvro converts protobuf FieldBinlog to Avro format.
func FieldBinlogToAvro(fb *datapb.FieldBinlog) AvroFieldBinlog {
	avroFieldBinlog := AvroFieldBinlog{
		FieldID:     fb.GetFieldID(),
		ChildFields: append([]int64(nil), fb.GetChildFields()...),
		Format:      fb.GetFormat(),
		Binlogs:     make([]AvroBinlog, len(fb.GetBinlogs())),
	}
	for i, binlog := range fb.GetBinlogs() {
		avroFieldBinlog.Binlogs[i] = AvroBinlog{
			EntriesNum:    binlog.GetEntriesNum(),
			UpdateKeys:    binlog.GetUpdateKeys(),
			TimestampFrom: int64(binlog.GetTimestampFrom()),
			TimestampTo:   int64(binlog.GetTimestampTo()),
			LogPath:       binlog.GetLogPath(),
			LogSize:       binlog.GetLogSize(),
			LogID:         binlog.GetLogID(),
			MemorySize:    binlog.GetMemorySize(),
		}
	}
	return avroFieldBinlog
}

// AvroToFieldBinlog converts Avro FieldBinlog back to protobuf format.
func AvroToFieldBinlog(avroFB AvroFieldBinlog) *datapb.FieldBinlog {
	fieldBinlog := &datapb.FieldBinlog{
		FieldID:     avroFB.FieldID,
		ChildFields: append([]int64(nil), avroFB.ChildFields...),
		Format:      avroFB.Format,
		Binlogs:     make([]*datapb.Binlog, len(avroFB.Binlogs)),
	}
	for i, avroBinlog := range avroFB.Binlogs {
		fieldBinlog.Binlogs[i] = &datapb.Binlog{
			EntriesNum:    avroBinlog.EntriesNum,
			UpdateKeys:    avroBinlog.UpdateKeys,
			TimestampFrom: uint64(avroBinlog.TimestampFrom),
			TimestampTo:   uint64(avroBinlog.TimestampTo),
			LogPath:       avroBinlog.LogPath,
			LogSize:       avroBinlog.LogSize,
			LogID:         avroBinlog.LogID,
			MemorySize:    avroBinlog.MemorySize,
		}
	}
	return fieldBinlog
}

// IndexFilePathInfoToAvro converts protobuf IndexFilePathInfo to Avro format.
func IndexFilePathInfoToAvro(info *indexpb.IndexFilePathInfo) AvroIndexFilePathInfo {
	avroInfo := AvroIndexFilePathInfo{
		IndexType:                 info.GetIndexType(),
		SegmentID:                 info.GetSegmentID(),
		FieldID:                   info.GetFieldID(),
		IndexID:                   info.GetIndexID(),
		BuildID:                   info.GetBuildID(),
		IndexName:                 info.GetIndexName(),
		IndexFilePaths:            info.GetIndexFilePaths(),
		SerializedSize:            int64(info.GetSerializedSize()),
		IndexVersion:              info.GetIndexVersion(),
		NumRows:                   info.GetNumRows(),
		CurrentIndexVersion:       info.GetCurrentIndexVersion(),
		CurrentScalarIndexVersion: info.GetCurrentScalarIndexVersion(),
		EncryptionState:           int32(info.GetEncryptionState()),
		MemSize:                   int64(info.GetMemSize()),
		IndexStorePathVersion:     int32(info.GetIndexStorePathVersion()),
		IndexParams:               make([]AvroKeyValuePair, len(info.GetIndexParams())),
	}
	for i, param := range info.GetIndexParams() {
		avroInfo.IndexParams[i] = AvroKeyValuePair{
			Key:   param.GetKey(),
			Value: param.GetValue(),
		}
	}
	return avroInfo
}

// AvroToIndexFilePathInfo converts Avro IndexFilePathInfo back to protobuf format.
func AvroToIndexFilePathInfo(avroInfo AvroIndexFilePathInfo) *indexpb.IndexFilePathInfo {
	info := &indexpb.IndexFilePathInfo{
		IndexType:                 avroInfo.IndexType,
		SegmentID:                 avroInfo.SegmentID,
		FieldID:                   avroInfo.FieldID,
		IndexID:                   avroInfo.IndexID,
		BuildID:                   avroInfo.BuildID,
		IndexName:                 avroInfo.IndexName,
		IndexFilePaths:            avroInfo.IndexFilePaths,
		SerializedSize:            uint64(avroInfo.SerializedSize),
		IndexVersion:              avroInfo.IndexVersion,
		NumRows:                   avroInfo.NumRows,
		CurrentIndexVersion:       avroInfo.CurrentIndexVersion,
		CurrentScalarIndexVersion: avroInfo.CurrentScalarIndexVersion,
		EncryptionState:           indexpb.IndexEncryptionState(avroInfo.EncryptionState),
		MemSize:                   uint64(avroInfo.MemSize),
		IndexStorePathVersion:     indexpb.IndexStorePathVersion(avroInfo.IndexStorePathVersion),
	}
	for _, param := range avroInfo.IndexParams {
		info.IndexParams = append(info.IndexParams, &commonpb.KeyValuePair{
			Key:   param.Key,
			Value: param.Value,
		})
	}
	return info
}

// MsgPositionToAvro converts protobuf MsgPosition to Avro format.
func MsgPositionToAvro(pos *msgpb.MsgPosition) *AvroMsgPosition {
	if pos == nil {
		return &AvroMsgPosition{
			ChannelName: "",
			MsgID:       []byte{},
			MsgGroup:    "",
			Timestamp:   0,
		}
	}
	return &AvroMsgPosition{
		ChannelName: pos.GetChannelName(),
		MsgID:       pos.GetMsgID(),
		MsgGroup:    pos.GetMsgGroup(),
		Timestamp:   int64(pos.GetTimestamp()),
	}
}

// AvroToMsgPosition converts Avro MsgPosition back to protobuf format.
func AvroToMsgPosition(avroPos *AvroMsgPosition) *msgpb.MsgPosition {
	if avroPos == nil {
		return nil
	}
	return &msgpb.MsgPosition{
		ChannelName: avroPos.ChannelName,
		MsgID:       avroPos.MsgID,
		MsgGroup:    avroPos.MsgGroup,
		Timestamp:   uint64(avroPos.Timestamp),
	}
}

// TextIndexStatsToAvro converts protobuf TextIndexStats to Avro format.
func TextIndexStatsToAvro(stats *datapb.TextIndexStats) *AvroTextIndexStats {
	if stats == nil {
		return nil
	}
	return &AvroTextIndexStats{
		FieldID:                   stats.GetFieldID(),
		Version:                   stats.GetVersion(),
		Files:                     stats.GetFiles(),
		LogSize:                   stats.GetLogSize(),
		MemorySize:                stats.GetMemorySize(),
		BuildID:                   stats.GetBuildID(),
		CurrentScalarIndexVersion: stats.GetCurrentScalarIndexVersion(),
	}
}

// AvroToTextIndexStats converts Avro TextIndexStats back to protobuf format.
func AvroToTextIndexStats(avroStats *AvroTextIndexStats) *datapb.TextIndexStats {
	if avroStats == nil {
		return nil
	}
	return &datapb.TextIndexStats{
		FieldID:                   avroStats.FieldID,
		Version:                   avroStats.Version,
		Files:                     avroStats.Files,
		LogSize:                   avroStats.LogSize,
		MemorySize:                avroStats.MemorySize,
		BuildID:                   avroStats.BuildID,
		CurrentScalarIndexVersion: avroStats.CurrentScalarIndexVersion,
	}
}

// TextIndexMapToAvro converts protobuf map[int64]*TextIndexStats to Avro entries.
func TextIndexMapToAvro(indexMap map[int64]*datapb.TextIndexStats) []AvroTextIndexEntry {
	var entries []AvroTextIndexEntry
	for fieldID, stats := range indexMap {
		entries = append(entries, AvroTextIndexEntry{
			FieldID: fieldID,
			Stats:   TextIndexStatsToAvro(stats),
		})
	}
	// Stable ordering makes repeated copies of the same manifest byte-identical.
	slices.SortFunc(entries, func(a, b AvroTextIndexEntry) int { return cmp.Compare(a.FieldID, b.FieldID) })
	return entries
}

// AvroToTextIndexMap converts Avro text-index entries back to protobuf map format.
func AvroToTextIndexMap(entries []AvroTextIndexEntry) map[int64]*datapb.TextIndexStats {
	indexMap := make(map[int64]*datapb.TextIndexStats)
	for _, entry := range entries {
		indexMap[entry.FieldID] = AvroToTextIndexStats(entry.Stats)
	}
	return indexMap
}

// JSONKeyStatsToAvro converts protobuf JsonKeyStats to Avro format.
func JSONKeyStatsToAvro(stats *datapb.JsonKeyStats) *AvroJSONKeyStats {
	if stats == nil {
		return nil
	}
	return &AvroJSONKeyStats{
		FieldID:                stats.GetFieldID(),
		Version:                stats.GetVersion(),
		Files:                  stats.GetFiles(),
		LogSize:                stats.GetLogSize(),
		MemorySize:             stats.GetMemorySize(),
		BuildID:                stats.GetBuildID(),
		JSONKeyStatsDataFormat: stats.GetJsonKeyStatsDataFormat(),
	}
}

// AvroToJSONKeyStats converts Avro JsonKeyStats back to protobuf format.
func AvroToJSONKeyStats(avroStats *AvroJSONKeyStats) *datapb.JsonKeyStats {
	if avroStats == nil {
		return nil
	}
	return &datapb.JsonKeyStats{
		FieldID:                avroStats.FieldID,
		Version:                avroStats.Version,
		Files:                  avroStats.Files,
		LogSize:                avroStats.LogSize,
		MemorySize:             avroStats.MemorySize,
		BuildID:                avroStats.BuildID,
		JsonKeyStatsDataFormat: avroStats.JSONKeyStatsDataFormat,
	}
}

// JSONKeyIndexMapToAvro converts protobuf map[int64]*JsonKeyStats to Avro entries.
func JSONKeyIndexMapToAvro(indexMap map[int64]*datapb.JsonKeyStats) []AvroJSONKeyIndexEntry {
	var entries []AvroJSONKeyIndexEntry
	for fieldID, stats := range indexMap {
		entries = append(entries, AvroJSONKeyIndexEntry{
			FieldID: fieldID,
			Stats:   JSONKeyStatsToAvro(stats),
		})
	}
	// Stable ordering makes repeated copies of the same manifest byte-identical.
	slices.SortFunc(entries, func(a, b AvroJSONKeyIndexEntry) int { return cmp.Compare(a.FieldID, b.FieldID) })
	return entries
}

// AvroToJSONKeyIndexMap converts Avro JSON-key-index entries back to protobuf map format.
func AvroToJSONKeyIndexMap(entries []AvroJSONKeyIndexEntry) map[int64]*datapb.JsonKeyStats {
	indexMap := make(map[int64]*datapb.JsonKeyStats)
	for _, entry := range entries {
		indexMap[entry.FieldID] = AvroToJSONKeyStats(entry.Stats)
	}
	return indexMap
}

// ProperAvroSchema returns the V2 Avro schema definition for segment manifests.
func ProperAvroSchema() string {
	return AvroSchemaV2()
}

// AvroSchemaV2 returns the version-2 Avro schema for segment manifests.
func AvroSchemaV2() string {
	return `{
		"type": "record",
		"name": "ManifestEntry",
			"fields": [
				{"name": "segment_id", "type": "long"},
				{"name": "partition_id", "type": "long"},
				{"name": "segment_level", "type": "long"},
				{"name": "channel_name", "type": "string"},
				{"name": "num_of_rows", "type": "long"},
				{
					"name": "start_position",
					"type": {
						"type": "record",
						"name": "AvroMsgPosition",
						"fields": [
							{"name": "channel_name", "type": "string"},
							{"name": "msg_id", "type": "bytes"},
							{"name": "msg_group", "type": "string"},
							{"name": "timestamp", "type": "long"}
						]
					}
				},
				{
					"name": "dml_position",
					"type": "AvroMsgPosition"
				},
				{"name": "storage_version", "type": "long"},
				{"name": "is_sorted", "type": "boolean"},
				{
					"name": "binlog_files",
					"type": {
						"type": "array",
						"items": {
							"type": "record",
							"name": "AvroFieldBinlog",
							"fields": [
								{"name": "field_id", "type": "long"},
								{
									"name": "binlogs",
									"type": {
										"type": "array",
										"items": {
											"type": "record",
											"name": "AvroBinlog",
											"fields": [
												{"name": "entries_num", "type": "long"},
												{"name": "timestamp_from", "type": "long"},
												{"name": "timestamp_to", "type": "long"},
												{"name": "log_path", "type": "string"},
												{"name": "log_size", "type": "long"},
												{"name": "log_id", "type": "long"},
												{"name": "memory_size", "type": "long"}
											]
										}
									}
								}
							]
						}
					}
				},
				{
					"name": "deltalog_files",
					"type": {
						"type": "array",
						"items": "AvroFieldBinlog"
					}
				},
				{
					"name": "statslog_files",
					"type": {
						"type": "array",
						"items": "AvroFieldBinlog"
					}
				},
				{
					"name": "bm25_statslog_files",
					"type": {
						"type": "array",
						"items": "AvroFieldBinlog"
					}
				},
				{
					"name": "index_files",
					"type": {
						"type": "array",
						"items": {
							"type": "record",
							"name": "AvroIndexFilePathInfo",
							"fields": [
								{"name": "segment_id", "type": "long"},
								{"name": "field_id", "type": "long"},
								{"name": "index_id", "type": "long"},
								{"name": "build_id", "type": "long"},
								{"name": "index_name", "type": "string"},
								{
									"name": "index_params",
									"type": {
										"type": "array",
										"items": {
											"type": "record",
											"name": "AvroKeyValuePair",
											"fields": [
												{"name": "key", "type": "string"},
												{"name": "value", "type": "string"}
											]
										}
									}
								},
								{"name": "index_file_paths", "type": {"type": "array", "items": "string"}},
								{"name": "serialized_size", "type": "long"},
								{"name": "index_version", "type": "long"},
								{"name": "num_rows", "type": "long"},
								{"name": "current_index_version", "type": "int"},
								{"name": "mem_size", "type": "long"},
								{"name": "current_scalar_index_version", "type": "int", "default": 0},
								{"name": "index_store_path_version", "type": "int", "default": 0}
							]
						}
					}
				},
				{
					"name": "text_index_files",
					"type": {
						"type": "array",
						"items": {
							"type": "record",
							"name": "AvroTextIndexEntry",
							"fields": [
								{"name": "field_id", "type": "long"},
								{
									"name": "stats",
									"type": {
										"type": "record",
										"name": "AvroTextIndexStats",
										"fields": [
											{"name": "field_id", "type": "long"},
											{"name": "version", "type": "long"},
											{"name": "files", "type": {"type": "array", "items": "string"}},
											{"name": "log_size", "type": "long"},
											{"name": "memory_size", "type": "long"},
											{"name": "build_id", "type": "long"}
										]
									}
								}
							]
						}
					}
				},
				{
					"name": "json_key_index_files",
					"type": {
						"type": "array",
						"items": {
							"type": "record",
							"name": "AvroJSONKeyIndexEntry",
							"fields": [
								{"name": "field_id", "type": "long"},
								{
									"name": "stats",
									"type": {
										"type": "record",
										"name": "AvroJSONKeyStats",
										"fields": [
											{"name": "field_id", "type": "long"},
											{"name": "version", "type": "long"},
											{"name": "files", "type": {"type": "array", "items": "string"}},
											{"name": "log_size", "type": "long"},
											{"name": "memory_size", "type": "long"},
											{"name": "build_id", "type": "long"},
											{"name": "json_key_stats_data_format", "type": "long"}
										]
									}
								}
							]
						}
					}
				}
			]
	}`
}

// AvroSchemaV1 returns the legacy Avro schema without index_store_path_version.
func AvroSchemaV1() string {
	return strings.Replace(AvroSchemaV2(),
		`,
								{"name": "index_store_path_version", "type": "int", "default": 0}`,
		"",
		1)
}

// AvroSchemaV3 returns the current schema with commit_timestamp.
func AvroSchemaV3() string {
	return strings.Replace(AvroSchemaV2(),
		`{"name": "is_sorted", "type": "boolean"},`,
		`{"name": "is_sorted", "type": "boolean"},
				{"name": "commit_timestamp", "type": "long", "default": 0},`,
		1)
}

// AvroSchemaV4 returns the schema with FieldBinlog child fields and format.
func AvroSchemaV4() string {
	return strings.Replace(AvroSchemaV3(),
		`"name": "AvroFieldBinlog",
							"fields": [
								{"name": "field_id", "type": "long"},
								{
									"name": "binlogs",`,
		`"name": "AvroFieldBinlog",
							"fields": [
								{"name": "field_id", "type": "long"},
								{"name": "child_fields", "type": {"type": "array", "items": "long"}, "default": []},
								{"name": "format", "type": "string", "default": ""},
								{
									"name": "binlogs",`,
		1)
}

// AvroSchemaV5 adds the sticky manifest index marker. Version 4 remains
// unchanged so snapshots written before the marker can still be decoded as
// unknown instead of being mistaken for an explicit false value.
func AvroSchemaV5() string {
	return strings.Replace(AvroSchemaV4(),
		`{"name": "commit_timestamp", "type": "long", "default": 0},`,
		`{"name": "commit_timestamp", "type": "long", "default": 0},
				{"name": "manifest_has_index", "type": "boolean", "default": false},`,
		1)
}
