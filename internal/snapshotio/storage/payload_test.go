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

package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	milvusstorage "github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	snapshotio "github.com/milvus-io/milvus/pkg/v3/snapshotio/format"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func payloadBoundaryFixture(t *testing.T) (*SnapshotWriter, *SnapshotReader, *SnapshotData) {
	t.Helper()
	cm := milvusstorage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	_, metadataPath := GetSnapshotPaths(cm.RootPath(), 200, 100)
	data := &SnapshotData{
		SnapshotInfo: &datapb.SnapshotInfo{Id: 100, CollectionId: 200, S3Location: metadataPath},
		Collection:   &datapb.CollectionDescription{Schema: &schemapb.CollectionSchema{Name: "payload-boundary"}},
	}
	return NewSnapshotWriter(cm), NewSnapshotReader(cm), data
}

func TestSnapshotPayloadPrepareInputAndBudgetBoundaries(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	ctx := context.Background()

	payload, included, err := writer.PrepareSnapshotPayload(ctx, nil, 0)
	require.NoError(t, err)
	require.False(t, included)
	require.Nil(t, payload)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err = writer.PrepareSnapshotPayload(canceled, data, 1<<20)
	require.ErrorIs(t, err, context.Canceled)

	for _, tc := range []struct {
		name string
		data *SnapshotData
	}{
		{name: "nil snapshot"},
		{name: "nil info", data: &SnapshotData{Collection: data.Collection}},
		{name: "nil collection", data: &SnapshotData{SnapshotInfo: data.SnapshotInfo}},
		{name: "invalid identity", data: &SnapshotData{SnapshotInfo: &datapb.SnapshotInfo{Id: 0, CollectionId: 200}, Collection: data.Collection}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, _, err := writer.PrepareSnapshotPayload(ctx, tc.data, 1<<20)
			require.ErrorIs(t, err, merr.ErrServiceInternal)
		})
	}

	invalidUTF8 := *data
	invalidUTF8.SnapshotInfo = proto.Clone(data.SnapshotInfo).(*datapb.SnapshotInfo)
	invalidUTF8.SnapshotInfo.Description = string([]byte{0xff})
	_, included, err = writer.PrepareSnapshotPayload(ctx, &invalidUTF8, 1<<20)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	require.False(t, included)

	large := *data
	large.SnapshotInfo = proto.Clone(data.SnapshotInfo).(*datapb.SnapshotInfo)
	large.SnapshotInfo.Description = strings.Repeat("x", 4096)
	oversized, included, err := writer.PrepareSnapshotPayload(ctx, &large, 128)
	require.NoError(t, err)
	require.False(t, included)
	require.Nil(t, oversized)

	var nilWriter *SnapshotWriter
	_, _, err = nilWriter.PrepareSnapshotPayload(ctx, data, 1<<20)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, _, err = NewSnapshotWriter(nil).PrepareSnapshotPayload(ctx, data, 1<<20)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
	_, err = NewSnapshotReader(nil).ReadSnapshotFromPayload(ctx, nil, true)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSnapshotPayloadBoundedJSONScalarsMapsAndBytes(t *testing.T) {
	writer, reader, data := payloadBoundaryFixture(t)
	data.SnapshotInfo.Name = "name-雪\n\"\\"
	data.SnapshotInfo.Description = "description\t✓"
	data.SnapshotInfo.PinExpireAtMs = map[int64]int64{10: 1000, 2: 200}
	data.SnapshotInfo.ChannelSeekPositions = []*msgpb.MsgPosition{{
		ChannelName: "channel-雪",
		MsgID:       []byte{0, 1, 0xfe, 0xff},
		MsgGroup:    "group\n",
	}}
	data.Collection.Partitions = map[string]int64{"z-partition": 9, "a-partition": 2}
	data.Collection.VirtualChannelNames = []string{"channel-雪"}

	payload, included, err := writer.PrepareSnapshotPayload(context.Background(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, included)
	require.True(t, json.Valid(payload.GetMetadataJson()))
	metadata, err := snapshotio.ParseSnapshotMetadata(payload.GetMetadataJson())
	require.NoError(t, err)
	require.Equal(t, int64(200), metadata.GetSnapshotInfo().GetPinExpireAtMs()[2])
	require.Equal(t, int64(1000), metadata.GetSnapshotInfo().GetPinExpireAtMs()[10])
	require.Equal(t, []byte{0, 1, 0xfe, 0xff}, metadata.GetSnapshotInfo().GetChannelSeekPositions()[0].GetMsgID())
	require.Equal(t, "name-雪\n\"\\", metadata.GetSnapshotInfo().GetName())

	standardJSON, err := (protojson.MarshalOptions{Multiline: true, Indent: "  ", UseProtoNames: true}).Marshal(metadata)
	require.NoError(t, err)
	var standardMetadata datapb.SnapshotMetadata
	require.NoError(t, protojson.Unmarshal(standardJSON, &standardMetadata))
	assert.True(t, proto.Equal(metadata, &standardMetadata))

	actualSize := int64(proto.Size(payload))
	exact, included, err := writer.PrepareSnapshotPayload(context.Background(), data, actualSize)
	require.NoError(t, err)
	require.True(t, included, "the exact encoded size remains eligible")
	require.Equal(t, actualSize, int64(proto.Size(exact)))
	tooSmall, included, err := writer.PrepareSnapshotPayload(context.Background(), data, actualSize-1)
	require.NoError(t, err)
	require.False(t, included)
	require.Nil(t, tooSmall)

	roundTrip, err := reader.ReadSnapshotFromPayload(context.Background(), payload, true)
	require.NoError(t, err)
	require.Equal(t, data.SnapshotInfo.GetPinExpireAtMs(), roundTrip.SnapshotInfo.GetPinExpireAtMs())
	require.Equal(t, data.SnapshotInfo.GetChannelSeekPositions()[0].GetMsgID(), roundTrip.SnapshotInfo.GetChannelSeekPositions()[0].GetMsgID())
}

func TestSnapshotPayloadReadParseFailureReleasesPermit(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{
		SegmentId:      301,
		StorageVersion: milvusstorage.StorageV2,
		Binlogs:        []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogPath: "files/insert/301"}}}},
	}}
	payload, included, err := writer.PrepareSnapshotPayload(context.Background(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, included)
	payload.Manifests[0].AvroBytes = []byte{0xff}

	reader := NewSnapshotReader(writer.chunkManager)
	_, err = reader.ReadSnapshotFromPayload(context.Background(), payload, true)
	require.Error(t, err)

	zeroCapacity := NewSnapshotReader(writer.chunkManager, WithManifestReadPermits(make(chan struct{})))
	_, err = zeroCapacity.ReadSnapshotFromPayload(context.Background(), payload, true)
	require.ErrorIs(t, err, merr.ErrServiceInternal)

	permits := make(chan struct{}, 1)
	permitted := NewSnapshotReader(writer.chunkManager, WithManifestReadPermits(permits))
	_, err = permitted.ReadSnapshotFromPayload(context.Background(), payload, true)
	require.Error(t, err)
	require.Empty(t, permits, "parse failures must release the shared permit")

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = permitted.ReadSnapshotFromPayload(canceled, payload, true)
	require.ErrorIs(t, err, context.Canceled)
}

type snapshotPayloadReadbackFailureChunkManager struct{ milvusstorage.ChunkManager }

func TestSnapshotPayloadPublishReadbackOutcomes(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	payload, included, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, included)
	writeErr := errors.New("uncertain put")
	readErr := errors.New("readback unavailable")
	for _, tc := range []struct {
		name      string
		data      []byte
		readErr   error
		confirmed bool
	}{
		{name: "matching bytes confirm write", data: payload.GetMetadataJson(), confirmed: true},
		{name: "mismatched bytes retain write error", data: []byte("different")},
		{name: "readback error retains write error", readErr: readErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cm := &snapshotPayloadReadbackFailureChunkManager{ChunkManager: writer.chunkManager}
			defer mockey.Mock((*snapshotPayloadReadbackFailureChunkManager).Write).Return(writeErr).Build().UnPatch()
			defer mockey.Mock((*snapshotPayloadReadbackFailureChunkManager).Read).Return(tc.data, tc.readErr).Build().UnPatch()
			location, err := NewSnapshotWriter(cm).PublishSnapshotPayload(t.Context(), payload)
			if tc.confirmed {
				require.NoError(t, err)
				_, expected := GetSnapshotPaths(cm.RootPath(), data.SnapshotInfo.GetCollectionId(), data.SnapshotInfo.GetId())
				require.Equal(t, expected, location)
			} else {
				require.ErrorIs(t, err, writeErr)
			}
		})
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = writer.PublishSnapshotPayload(canceled, payload)
	require.ErrorIs(t, err, context.Canceled)
}

func TestSnapshotPayloadValidationRejectsCorruptMetadata(t *testing.T) {
	writer, reader, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{
		SegmentId:      301,
		StorageVersion: milvusstorage.StorageV2,
		Binlogs:        []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogPath: "files/insert/301"}}}},
	}}
	payload, included, err := writer.PrepareSnapshotPayload(context.Background(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, included)

	tests := []struct {
		name   string
		mutate func(*datapb.SnapshotMetaKVPayload)
	}{
		{name: "reference mismatch", mutate: func(p *datapb.SnapshotMetaKVPayload) { p.SegmentIds = []int64{999} }},
		{name: "nil manifest", mutate: func(p *datapb.SnapshotMetaKVPayload) { p.Manifests[0] = nil }},
		{name: "invalid manifest id", mutate: func(p *datapb.SnapshotMetaKVPayload) { p.Manifests[0].SegmentId = 0 }},
		{name: "empty avro", mutate: func(p *datapb.SnapshotMetaKVPayload) { p.Manifests[0].AvroBytes = nil }},
		{name: "duplicate manifest", mutate: func(p *datapb.SnapshotMetaKVPayload) {
			p.Manifests = append(p.Manifests, proto.Clone(p.Manifests[0]).(*datapb.SnapshotMetaKVSegmentManifest))
		}},
		{name: "metadata format", mutate: func(p *datapb.SnapshotMetaKVPayload) {
			var m datapb.SnapshotMetadata
			require.NoError(t, protojson.Unmarshal(p.MetadataJson, &m))
			m.FormatVersion++
			p.MetadataJson, err = protojson.MarshalOptions{UseProtoNames: true}.Marshal(&m)
			require.NoError(t, err)
		}},
		{name: "metadata identity path", mutate: func(p *datapb.SnapshotMetaKVPayload) {
			var m datapb.SnapshotMetadata
			require.NoError(t, protojson.Unmarshal(p.MetadataJson, &m))
			m.SnapshotInfo.Id++
			p.MetadataJson, err = protojson.MarshalOptions{UseProtoNames: true}.Marshal(&m)
			require.NoError(t, err)
		}},
		{name: "unmatched manifest path", mutate: func(p *datapb.SnapshotMetaKVPayload) {
			var m datapb.SnapshotMetadata
			require.NoError(t, protojson.Unmarshal(p.MetadataJson, &m))
			m.ManifestList[0] = "elsewhere/301.avro"
			p.MetadataJson, err = protojson.MarshalOptions{UseProtoNames: true}.Marshal(&m)
			require.NoError(t, err)
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			candidate := proto.Clone(payload).(*datapb.SnapshotMetaKVPayload)
			tc.mutate(candidate)
			_, err := reader.ReadSnapshotFromPayload(context.Background(), candidate, true)
			require.Error(t, err)
			_, err = writer.PublishSnapshotPayload(t.Context(), candidate)
			require.Error(t, err)
		})
	}
}

func TestSnapshotPayloadPublishesLegacyJSONVerbatim(t *testing.T) {
	writer, reader, data := payloadBoundaryFixture(t)
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	compact, err := reader.ReadSnapshotFromPayload(t.Context(), payload, true)
	require.NoError(t, err)
	fingerprint, err := SnapshotFingerprint(compact)
	require.NoError(t, err)
	var indented bytes.Buffer
	require.NoError(t, json.Indent(&indented, payload.MetadataJson, "", "  "))
	payload.MetadataJson = indented.Bytes()
	legacy, err := reader.ReadSnapshotFromPayload(t.Context(), payload, true)
	require.NoError(t, err)
	legacyFingerprint, err := SnapshotFingerprint(legacy)
	require.NoError(t, err)
	require.Equal(t, fingerprint, legacyFingerprint)
	metadataPath, err := writer.PublishSnapshotPayload(t.Context(), payload)
	require.NoError(t, err)
	written, err := writer.chunkManager.Read(t.Context(), metadataPath)
	require.NoError(t, err)
	require.Equal(t, payload.MetadataJson, written)
	stored, err := reader.ReadSnapshot(t.Context(), metadataPath, true)
	require.NoError(t, err)
	storedFingerprint, err := SnapshotFingerprint(stored)
	require.NoError(t, err)
	require.Equal(t, fingerprint, storedFingerprint)
}

func TestSnapshotPayloadRejectsInconsistentFrozenInventory(t *testing.T) {
	writer, reader, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 301}, {SegmentId: 302}}
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	metadata, dir, byPath, err := validateSnapshotInlinePayload(payload, writer.chunkManager.RootPath())
	require.NoError(t, err)
	require.Len(t, byPath, len(metadata.GetManifestList()))
	for _, manifest := range payload.GetManifests() {
		path := GetSegmentManifestPath(dir, manifest.GetSegmentId())
		require.Equal(t, manifest.GetAvroBytes(), byPath[path])
	}
	for _, tc := range []struct {
		name   string
		mutate func(*datapb.SnapshotMetaKVPayload, *datapb.SnapshotMetadata)
	}{
		{"old metadata version", func(_ *datapb.SnapshotMetaKVPayload, m *datapb.SnapshotMetadata) { m.FormatVersion-- }},
		{"missing collection", func(_ *datapb.SnapshotMetaKVPayload, m *datapb.SnapshotMetadata) { m.Collection = nil }},
		{"invalid snapshot ID", func(_ *datapb.SnapshotMetaKVPayload, m *datapb.SnapshotMetadata) { m.SnapshotInfo.Id = 0 }},
		{"duplicate manifest ID", func(p *datapb.SnapshotMetaKVPayload, _ *datapb.SnapshotMetadata) {
			p.Manifests[1] = proto.Clone(p.Manifests[0]).(*datapb.SnapshotMetaKVSegmentManifest)
		}},
		{"duplicate metadata path", func(_ *datapb.SnapshotMetaKVPayload, m *datapb.SnapshotMetadata) {
			m.ManifestList[1] = m.ManifestList[0]
		}},
		{"missing protected IDs", func(p *datapb.SnapshotMetaKVPayload, m *datapb.SnapshotMetadata) {
			p.SegmentIds = nil
			m.SegmentIds = nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := proto.Clone(payload).(*datapb.SnapshotMetaKVPayload)
			m := &datapb.SnapshotMetadata{}
			require.NoError(t, protojson.Unmarshal(p.MetadataJson, m))
			tc.mutate(p, m)
			p.MetadataJson, err = protojson.Marshal(m)
			require.NoError(t, err)
			_, err = reader.ReadSnapshotFromPayload(t.Context(), p, true)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			_, err = writer.PublishSnapshotPayload(t.Context(), p)
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
		})
	}
	_, err = reader.ReadSnapshotFromPayload(t.Context(), nil, true)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	_, err = NewSnapshotWriter(nil).PublishSnapshotPayload(t.Context(), payload)
	require.ErrorIs(t, err, merr.ErrServiceInternal)
}

func TestSnapshotPayloadPublicationCancellationDrainsWrites(t *testing.T) {
	for _, count := range []int{1, 2} {
		t.Run(fmt.Sprintf("manifests_%d", count), func(t *testing.T) {
			writer, _, data := payloadBoundaryFixture(t)
			for i := 0; i < count; i++ {
				data.Segments = append(data.Segments, &datapb.SegmentDescription{SegmentId: 301 + int64(i)})
			}
			payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
			require.NoError(t, err)
			require.True(t, fits)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			writes := 0
			defer mockey.Mock((*milvusstorage.LocalChunkManager).Write).To(func(_ context.Context, key string, _ []byte) error {
				writes++
				require.True(t, strings.HasSuffix(key, ".avro"))
				cancel()
				return nil
			}).Build().UnPatch()
			_, err = writer.PublishSnapshotPayload(ctx, payload)
			require.ErrorIs(t, err, context.Canceled)
			require.Equal(t, 1, writes)
		})
	}
}

func TestSnapshotPayloadReadCancellationWhilePermitsBusy(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 301}, {SegmentId: 302}, {SegmentId: 303}, {SegmentId: 304}}
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	permits := make(chan struct{}, 1)
	permits <- struct{}{}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err = NewSnapshotReader(writer.chunkManager, WithManifestReadPermits(permits)).ReadSnapshotFromPayload(ctx, payload, true)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Len(t, permits, 1, "cancellation must not release somebody else's permit")
}

func TestSnapshotPayloadInventoryPreflight(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 1}, {SegmentId: 2}}
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1)
	require.NoError(t, err)
	require.False(t, fits)
	require.Nil(t, payload)
	_, _, fits = snapshotPayloadReferenceIDs(data, 1)
	require.False(t, fits)
	data.Segments = nil
	data.BuildIDs = []int64{1, 2}
	_, fits, err = writer.PrepareSnapshotPayload(t.Context(), data, 1)
	require.NoError(t, err)
	require.False(t, fits)
	data.BuildIDs = nil
	data.Collection.VirtualChannelNames = make([]string, 10)
	writer = NewSnapshotWriter(writer.chunkManager, WithInlineV3Metadata(true))
	_, fits, err = writer.PrepareSnapshotPayload(t.Context(), data, 10)
	require.NoError(t, err)
	require.False(t, fits)
	for _, segment := range []*datapb.SegmentDescription{
		{SegmentId: 1, IndexFiles: []*indexpb.IndexFilePathInfo{{BuildID: 11}, {BuildID: 12}}},
		{SegmentId: 1, TextIndexFiles: map[int64]*datapb.TextIndexStats{1: {BuildID: 11}, 2: {BuildID: 12}}},
		{SegmentId: 1, JsonKeyIndexFiles: map[int64]*datapb.JsonKeyStats{1: {BuildID: 11}, 2: {BuildID: 12}}},
	} {
		_, _, fits = snapshotPayloadReferenceIDs(&SnapshotData{Segments: []*datapb.SegmentDescription{segment}}, 2)
		require.False(t, fits)
	}
}

func TestSnapshotPayloadCodecFailureCannotPublishPartialContent(t *testing.T) {
	for _, failure := range []string{"marshal", "cancel segments"} {
		t.Run(failure, func(t *testing.T) {
			writer, _, data := payloadBoundaryFixture(t)
			data.Segments = []*datapb.SegmentDescription{{SegmentId: 301}}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch failure {
			case "marshal":
				defer mockey.Mock(snapshotio.MarshalSegmentManifest).Return(nil, context.DeadlineExceeded).Build().UnPatch()
			case "cancel segments":
				root := writer.chunkManager.RootPath()
				defer mockey.Mock((*milvusstorage.LocalChunkManager).RootPath).To(func() string { cancel(); return root }).Build().UnPatch()
			}
			p, fits, err := writer.PrepareSnapshotPayload(ctx, data, 1<<20)
			require.Error(t, err)
			require.Nil(t, p)
			require.False(t, fits)
		})
	}
}

func TestSnapshotPayloadParallelReadAndFailedManifestPublication(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 301}, {SegmentId: 302}, {SegmentId: 303}}
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	permits := make(chan struct{}, 2)
	read, err := NewSnapshotReader(writer.chunkManager, WithManifestReadPermits(permits)).ReadSnapshotFromPayload(t.Context(), payload, true)
	require.NoError(t, err)
	require.Len(t, read.Segments, 3)
	require.Empty(t, permits)
	writes := 0
	defer mockey.Mock((*milvusstorage.LocalChunkManager).Write).To(func(_ context.Context, key string, _ []byte) error {
		writes++
		require.True(t, strings.HasSuffix(key, ".avro"))
		return context.DeadlineExceeded
	}).Build().UnPatch()
	defer mockey.Mock((*milvusstorage.LocalChunkManager).Read).Return(nil, context.DeadlineExceeded).Build().UnPatch()
	_, err = writer.PublishSnapshotPayload(t.Context(), payload)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, 1, writes, "metadata cannot become visible after a manifest failure")
	payload.SegmentIds = append(payload.SegmentIds, 999)
	_, err = NewSnapshotReader(writer.chunkManager).ReadSnapshotFromPayload(t.Context(), payload, true)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestSnapshotPayloadLargeManifestBudget(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 301, Binlogs: []*datapb.FieldBinlog{{FieldID: 1, Binlogs: []*datapb.Binlog{{LogPath: strings.Repeat("x", 10000)}}}}}}
	for _, budget := range []int64{1, 500, 9000, 10300, 10500, 11000} {
		payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, budget)
		require.NoError(t, err)
		require.False(t, fits)
		require.Nil(t, payload)
	}
}

func TestSnapshotPayloadOversizedInlineIndexes(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	segment := &datapb.SegmentDescription{SegmentId: 301, StorageVersion: milvusstorage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1, ManifestHasIndex: proto.Bool(false), ManifestPath: packed.MarshalManifestPath("files/native", 1), TextIndexFiles: map[int64]*datapb.TextIndexStats{}}
	for id := int64(1); id <= 9; id++ {
		segment.TextIndexFiles[id] = &datapb.TextIndexStats{Files: []string{fmt.Sprintf("files/native/_stats/text_index.%d/data", id)}}
	}
	require.True(t, snapshotio.CanInlineV3Segment(segment))
	data.Segments = []*datapb.SegmentDescription{segment}
	payload, fits, err := NewSnapshotWriter(writer.chunkManager, WithInlineV3Metadata(true)).PrepareSnapshotPayload(t.Context(), data, 8)
	require.NoError(t, err)
	require.False(t, fits)
	require.Nil(t, payload)
}

func TestSnapshotPayloadEarlyByteBoundRejectsBeforeMarshal(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	segments := make([]*datapb.SegmentDescription, 0, 100)
	for id := int64(1); id <= 100; id++ {
		segments = append(segments, &datapb.SegmentDescription{
			SegmentId:      id,
			StorageVersion: milvusstorage.StorageV2,
		})
	}
	data.Segments = segments

	marshalCalled := false
	defer mockey.Mock(marshalSnapshotMetadataMessage).To(func(_ *datapb.SnapshotMetadata) ([]byte, error) {
		marshalCalled = true
		return nil, nil
	}).Build().UnPatch()

	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 512)
	require.NoError(t, err)
	require.False(t, fits)
	require.Nil(t, payload)
	require.False(t, marshalCalled, "oversized segment list must reject before protojson.Marshal")
}

func TestSnapshotPayloadPreservesIndexFilesFromManifestAndVersionRange(t *testing.T) {
	writer, reader, data := payloadBoundaryFixture(t)
	data.IndexFilesFromManifest = true
	data.BuildIDs = []int64{101}

	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	require.NotNil(t, payload)

	roundTrip, err := reader.ReadSnapshotFromPayload(t.Context(), payload, true)
	require.NoError(t, err)
	require.True(t, roundTrip.IndexFilesFromManifest, "MetaKV payload must preserve IndexFilesFromManifest")

	metaPath, err := writer.PublishSnapshotPayload(t.Context(), payload)
	require.NoError(t, err)
	published, err := reader.ReadSnapshot(t.Context(), metaPath, true)
	require.NoError(t, err)
	require.True(t, published.IndexFilesFromManifest, "materialized S3 metadata must preserve IndexFilesFromManifest")

	// Reject payload versions below SelfDescribingManifestVersion or mismatched with metadata JSON.
	badLow := proto.Clone(payload).(*datapb.SnapshotMetaKVPayload)
	badLow.FormatVersion = int32(snapshotio.SelfDescribingManifestVersion - 1)
	_, _, _, err = validateSnapshotInlinePayload(badLow, writer.chunkManager.RootPath())
	require.ErrorIs(t, err, merr.ErrDataIntegrity)

	badMismatch := proto.Clone(payload).(*datapb.SnapshotMetaKVPayload)
	badMismatch.FormatVersion = int32(SnapshotFormatVersion)
	metaMsg, err := snapshotio.ParseSnapshotMetadata(badMismatch.MetadataJson)
	require.NoError(t, err)
	metaMsg.FormatVersion = int32(snapshotio.SelfDescribingManifestVersion - 1)
	badMismatch.MetadataJson, err = marshalSnapshotMetadataMessage(metaMsg)
	require.NoError(t, err)
	_, _, _, err = validateSnapshotInlinePayload(badMismatch, writer.chunkManager.RootPath())
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

func TestPublishSnapshotPayloadSkipsExistingManifestOnRetry(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 301}, {SegmentId: 302}}
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	require.NotEmpty(t, payload.GetManifests())

	metaPath, err := writer.PublishSnapshotPayload(t.Context(), payload)
	require.NoError(t, err)
	require.NotEmpty(t, metaPath)

	// Re-publishing after partial progress must skip already-present immutable
	// segment manifest objects and only write metadata.json.
	var writtenPaths []string
	defer mockey.Mock((*milvusstorage.LocalChunkManager).Write).To(func(cm *milvusstorage.LocalChunkManager, ctx context.Context, filePath string, content []byte) error {
		writtenPaths = append(writtenPaths, filePath)
		return nil
	}).Build().UnPatch()

	retryMetaPath, err := writer.PublishSnapshotPayload(t.Context(), payload)
	require.NoError(t, err)
	require.Equal(t, metaPath, retryMetaPath)
	require.Equal(t, []string{metaPath}, writtenPaths, "already-existing segment manifests must be skipped on retry")
}

func TestSnapshotPayloadPreservesLegacyNoArtifactIndex(t *testing.T) {
	original, reader, data := payloadBoundaryFixture(t)
	writer := NewSnapshotWriter(original.chunkManager, WithInlineV3Metadata(true))
	idx := &indexpb.IndexFilePathInfo{
		SegmentID: 301, FieldID: 100, IndexID: 11, BuildID: 31, IndexName: "vec",
		IndexVersion: 2, NumRows: 1000, IndexType: "HNSW", HasArtifact: proto.Bool(false),
		IndexStorePathVersion: indexpb.IndexStorePathVersion_INDEX_STORE_PATH_VERSION_SEGMENT_ROOTED,
	}
	segment := &datapb.SegmentDescription{
		SegmentId: 301, StorageVersion: milvusstorage.StorageV3, SegmentLevel: datapb.SegmentLevel_L1,
		ManifestHasIndex: proto.Bool(false), ManifestPath: packed.MarshalManifestPath("files/native", 1),
		IndexFiles: []*indexpb.IndexFilePathInfo{idx},
	}
	data.Segments = []*datapb.SegmentDescription{segment}
	data.IndexFilesFromManifest = true
	data.SegmentIDs, data.BuildIDs = CollectSnapshotReferenceIDs(data)
	ctx := t.Context()
	require.False(t, snapshotio.CanInlineV3Segment(segment))
	payload, fits, err := writer.PrepareSnapshotPayload(ctx, data, 1<<20)
	require.NoError(t, err)
	require.True(t, fits)
	require.Len(t, payload.GetManifests(), 1)
	stored, err := reader.ReadSnapshotFromPayload(ctx, payload, true)
	require.NoError(t, err)
	require.Equal(t, []int64{31}, stored.BuildIDs)
	require.Len(t, stored.Segments, 1)
	require.Len(t, stored.Segments[0].IndexFiles, 1)
	require.Equal(t, int64(31), stored.Segments[0].IndexFiles[0].GetBuildID())
	require.Empty(t, stored.Segments[0].IndexFiles[0].GetIndexFilePaths())
}

func TestSnapshotPayloadSkipsSchemaThatCannotFit(t *testing.T) {
	writer, _, data := payloadBoundaryFixture(t)
	data.Segments = []*datapb.SegmentDescription{{SegmentId: 1}, {SegmentId: 2}}
	schemaBytes, err := snapshotio.ManifestSchemaBytes()
	require.NoError(t, err)
	marshal := mockey.Mock(marshalSnapshotMetadataMessage).Return(nil, merr.ErrServiceUnavailable).Build()
	defer marshal.UnPatch()
	payload, fits, err := writer.PrepareSnapshotPayload(t.Context(), data, schemaBytes*2-1)
	require.NoError(t, err)
	require.Nil(t, payload)
	require.False(t, fits)
	require.Zero(t, marshal.Times())
}
