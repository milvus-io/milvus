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

package walsummary

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/idempotencyview"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/localstorage"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	return NewStore(cm, "by-dev-rootcoord-dml_0_40451v0", 1)
}

// testWrite is one write's fixture in the shape a chunk stores it.
func testWrite(timeTick uint64, pks ...int64) (
	*streamingpb.VChannelSummaryIdempotencyRecord,
	*streamingpb.VChannelSummaryInsertRecord,
) {
	return &streamingpb.VChannelSummaryIdempotencyRecord{
			Key:        fmt.Sprintf("key-%d", timeTick),
			RowOffsets: []uint32{0},
		}, &streamingpb.VChannelSummaryInsertRecord{
			SourceMessageId: &commonpb.MessageID{Id: fmt.Sprintf("m%d", timeTick)},
			SourceTimetick:  timeTick,
			Ids: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}},
			},
		}
}

func TestMarshalUnmarshalChunkRoundTrip(t *testing.T) {
	records := map[string][]uint64{
		"v1": {100, 102},
		"v2": {101},
	}
	payload, footer, err := marshalChunk("p1", 7, 1, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	assert.NotNil(t, footer)
	assert.Equal(t, uint64(7), footer.GetGeneration())
	assert.Equal(t, int64(1), footer.GetTerm())
	assert.Equal(t, uint64(100), footer.GetStartTimeTick())
	assert.Equal(t, uint64(102), footer.GetEndTimetick())
	assert.Len(t, footer.GetChunks(), 2)

	decoded, decodedFooter, err := unmarshalChunk(payload)
	assert.NoError(t, err)
	assert.Equal(t, footer.GetGeneration(), decodedFooter.GetGeneration())
	assert.Len(t, decoded, 2)
	assert.Equal(t, []uint64{100, 102}, timeticks(decoded["v1"].Inserts))
	assert.Equal(t, []uint64{101}, timeticks(decoded["v2"].Inserts))
	assert.Equal(t, []int64{100}, decoded["v1"].Inserts[0].GetIds().GetIntId().GetData())
}

func TestChunkEncodingMatchesSeparateMarshal(t *testing.T) {
	sections := map[string]*ChunkSections{
		"keyed":   idempotencySections(pair(100, strings.Repeat("key", 4096), []int64{7, 8}, []uint32{0, 1})),
		"unkeyed": idempotencySections(pair(102, "", []int64{9}, nil)),
		"delete-only": {Transform: []*streamingpb.TransformLogEntry{{TimeTick: 103, Entry: &streamingpb.TransformLogEntry_Delete{Delete: &streamingpb.TransformDeleteEntry{
			Blocks: []*streamingpb.TransformDeleteBlock{{PartitionId: 10, PrimaryKeys: &schemapb.IDs{
				IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{11}}},
			}}},
		}}}}},
		"empty": {},
	}
	coverage := testRecordCoverage(sections)
	actual, footer, err := marshalChunk("p1", 7, 1, sections, coverage)
	require.NoError(t, err)
	// Reproduce the previous encoder's temporary payload + Buffer.Write path.
	// Comparing the entire object also verifies offsets, lengths and checksum.
	patch := mockey.Mock(marshalIntoBuffer).IncludeCurrentGoRoutine().To(func(buf *bytes.Buffer, msg proto.Message) ([]byte, error) {
		payload, err := marshalOptions.Marshal(msg)
		if err == nil {
			buf.Write(payload)
		}
		return payload, err
	}).Build()
	defer patch.UnPatch()
	expected, expectedFooter, err := marshalChunk("p1", 7, 1, sections, coverage)
	require.NoError(t, err)
	require.Equal(t, expected, actual)
	require.True(t, proto.Equal(expectedFooter, footer))
	decoded, _, err := unmarshalChunk(actual)
	require.NoError(t, err)
	require.Len(t, decoded, 3)
	require.Len(t, decoded["keyed"].Idempotency, 1)
	require.Empty(t, decoded["unkeyed"].Idempotency, "unkeyed sections are omitted from storage")
}

func TestMarshalIntoBufferCommitsOnlyValidEncoding(t *testing.T) {
	prefix := []byte("existing chunk prefix")
	buf := bytes.NewBuffer(append([]byte(nil), prefix...))
	msg := &streamingpb.VChannelSummaryIdempotencyRecord{Key: "first"}
	for _, key := range []string{"first", strings.Repeat("large", 4096)} {
		msg.Key = key // Size must be recomputed after changing a message.
		offset := buf.Len()
		payload, err := marshalIntoBuffer(buf, msg)
		require.NoError(t, err)
		expected, err := marshalOptions.Marshal(msg)
		require.NoError(t, err)
		require.Equal(t, expected, payload)
		require.Same(t, &buf.Bytes()[offset], &payload[0])
	}
	before := append([]byte(nil), buf.Bytes()...)
	msg.Key = "\xff" // Invalid protobuf UTF-8 cannot commit a partial section.
	payload, err := marshalIntoBuffer(buf, msg)
	require.Error(t, err)
	require.Nil(t, payload)
	require.Equal(t, before, buf.Bytes())
	require.Equal(t, prefix, buf.Bytes()[:len(prefix)])
}

func TestUnmarshalChunkCorrupted(t *testing.T) {
	records := map[string][]uint64{
		"v1": {100},
	}
	payload, _, err := marshalChunk("p1", 1, 1, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)

	cases := map[string]func([]byte) []byte{
		"short payload": func(p []byte) []byte { return p[:10] },
		"bad header": func(p []byte) []byte {
			bad := append([]byte(nil), p...)
			copy(bad, "XXXXXXXX")
			return bad
		},
		"bad footer magic": func(p []byte) []byte {
			bad := append([]byte(nil), p...)
			copy(bad[len(bad)-4:], "XXXX")
			return bad
		},
		"bad checksum": func(p []byte) []byte {
			bad := append([]byte(nil), p...)
			bad[len(bad)-8] ^= 0xff
			return bad
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := unmarshalChunk(mutate(payload))
			assert.Error(t, err)
			assert.True(t, errors.Is(err, ErrStoreCorrupted))
		})
	}
}

func TestStoreWriteReadChunk(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	records := map[string][]uint64{
		"v1": {100},
	}
	footer, _, err := store.WriteChunk(ctx, 0, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	assert.Equal(t, uint64(0), footer.GetGeneration())

	decoded, decodedFooter, err := store.ReadChunk(ctx, 0, 1)
	assert.NoError(t, err)
	assert.Equal(t, footer.GetGeneration(), decodedFooter.GetGeneration())
	assert.Equal(t, []uint64{100}, timeticks(decoded["v1"].Inserts))

	// identical rewrite is a no-op.
	_, _, err = store.WriteChunk(ctx, 0, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)

	// different content at the same generation is corruption.
	_, _, err = store.WriteChunk(ctx, 0, writeSections(map[string][]uint64{
		"v1": {101},
	}), testRecordCoverage(writeSections(map[string][]uint64{
		"v1": {101},
	})))
	assert.Error(t, err)
	assert.True(t, errors.Is(err, ErrStoreCorrupted))
}

func TestStoreWriteChunkRewriteIsIdempotent(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	records := map[string][]uint64{
		"v1": {100},
	}
	// A rewrite with identical content stays idempotent even when the stored
	// bytes differ (a retry that spans a binary upgrade re-encodes the same
	// records differently). Flip a byte in the header's reserved region, which
	// no decoder checks, so bytes differ while content matches.
	payload, _, err := marshalChunk("p1", 7, 3, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	payload[11] ^= 0xff
	assert.NoError(t, cm.Write(ctx, NewStore(cm, "p1", 3).ChunkKey(7), payload))
	_, _, err = NewStore(cm, "p1", 3).WriteChunk(ctx, 7, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)

	// An object at this key that another term wrote cannot arise -- the key
	// carries the writing term -- so it is corruption rather than a race.
	foreign, _, err := marshalChunk("p1", 7, 5, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	assert.NoError(t, cm.Write(ctx, NewStore(cm, "p1", 3).ChunkKey(7), foreign))
	_, _, err = NewStore(cm, "p1", 3).WriteChunk(ctx, 7, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.Error(t, err)
	assert.True(t, errors.Is(err, ErrStoreCorrupted))
}

func TestStoreManifestRoundTrip(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	_, found, err := store.ReadManifest(ctx)
	assert.NoError(t, err)
	assert.False(t, found)

	manifest := &streamingpb.PChannelSummaryManifest{
		Chunks: []*streamingpb.PChannelSummaryChunkIndexEntry{{
			Generation: 0,
			Term:       1,
			ObjectSize: 123,
		}},
		Coverage: &streamingpb.SummaryCoverage{Generation: 0, Term: 1},
	}
	assert.NoError(t, store.WriteManifest(ctx, manifest))

	loaded, found, err := store.ReadManifest(ctx)
	assert.NoError(t, err)
	assert.True(t, found)
	assert.Len(t, loaded.GetChunks(), 1)
	assert.Equal(t, uint64(0), loaded.GetChunks()[0].GetGeneration())
	assert.True(t, proto.Equal(manifest.Coverage, loaded.Coverage))
}

func TestStoreManifestCorrupted(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	assert.NoError(t, store.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{}))
	cm := store.chunkManager
	key := store.ManifestKey()
	payload, err := cm.Read(ctx, key)
	assert.NoError(t, err)
	payload[0] ^= 0xff
	assert.NoError(t, cm.Write(ctx, key, payload))
	_, _, err = store.ReadManifest(ctx)
	assert.Error(t, err)
	assert.True(t, errors.Is(err, ErrStoreCorrupted))
}

func TestStoreManifestInterruptedRewriteKeepsPrevious(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	previous := &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{Generation: 1, Term: 1},
	}
	require.NoError(t, store.WriteManifest(ctx, previous))
	// Unrelated writes, including Go's test action log, must remain writable
	// while the manifest failure is injected.
	logFile, err := os.Create(filepath.Join(t.TempDir(), "testlog.txt"))
	require.NoError(t, err)
	defer logFile.Close()
	// The rewrite stops halfway, as a crash or a full disk would leave it.
	manifestDir := filepath.Dir(store.ManifestKey())
	var original func(*os.File, []byte) (int, error)
	patch := mockey.Mock((*os.File).Write).Origin(&original).To(func(f *os.File, b []byte) (int, error) {
		if filepath.Dir(f.Name()) != manifestDir || !localstorage.IsTemp(f.Name()) {
			return original(f, b)
		}
		n, _ := original(f, b[:len(b)/2])
		return n, syscall.ENOSPC
	}).Build()
	defer patch.UnPatch()
	_, logErr := logFile.Write([]byte("unrelated test activity\n"))
	err = store.WriteManifest(ctx, &streamingpb.PChannelSummaryManifest{
		Coverage: &streamingpb.SummaryCoverage{Generation: 2, Term: 1},
	})
	patch.UnPatch()
	require.NoError(t, logErr)
	require.Error(t, err)
	// The manifest is the only index into the chunk set: the previous one must
	// stay readable instead of failing recovery as corrupted.
	loaded, found, err := store.ReadManifest(ctx)
	require.NoError(t, err)
	require.True(t, found)
	require.True(t, proto.Equal(previous.GetCoverage(), loaded.GetCoverage()))
}

func TestStoreProbeChunkForward(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	records := map[string][]uint64{
		"v1": {100},
	}
	_, _, err := store.WriteChunk(ctx, 1, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	_, _, err = store.WriteChunk(ctx, 2, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	// probe from generation 2 finds only generation 2.
	entries, err := store.ProbeChunkForward(ctx, 2)
	assert.NoError(t, err)
	assert.Len(t, entries, 1)
	assert.Equal(t, uint64(2), entries[0].GetGeneration())
	// A gap at 0 prevents adopting the later generations.
	entries, err = store.ProbeChunkForward(ctx, 0)
	require.NoError(t, err)
	require.Empty(t, entries)
	entries, err = store.ProbeChunkForward(ctx, 1)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	assert.Equal(t, uint64(1), entries[0].GetGeneration())
	assert.Equal(t, uint64(2), entries[1].GetGeneration())
}

func TestStoreDeleteChunk(t *testing.T) {
	store := newTestStore(t)
	ctx := context.Background()
	records := map[string][]uint64{
		"v1": {100},
	}
	_, _, err := store.WriteChunk(ctx, 0, writeSections(records), testRecordCoverage(writeSections(records)))
	assert.NoError(t, err)
	assert.NoError(t, store.DeleteChunk(ctx, 0, 1))
	_, _, err = store.ReadChunk(ctx, 0, 1)
	assert.Error(t, err)
	// deleting again is a no-op (missing object tolerated).
	assert.NoError(t, store.DeleteChunk(ctx, 0, 1))
}

func TestInheritManifest(t *testing.T) {
	previous := &streamingpb.PChannelSummaryManifest{
		Chunks:   []*streamingpb.PChannelSummaryChunkIndexEntry{{Generation: 0}},
		Coverage: &streamingpb.SummaryCoverage{Generation: 0},
	}
	discovered := []*streamingpb.PChannelSummaryChunkIndexEntry{
		{Generation: 2},
		{Generation: 1},
	}
	manifest := inheritManifest(previous, discovered)
	assert.Len(t, manifest.GetChunks(), 3)
	assert.Equal(t, uint64(0), manifest.GetChunks()[0].GetGeneration())
	assert.Equal(t, uint64(1), manifest.GetChunks()[1].GetGeneration())
	assert.Equal(t, uint64(2), manifest.GetChunks()[2].GetGeneration())
	// a discovered duplicate is skipped.
	manifest = inheritManifest(manifest, []*streamingpb.PChannelSummaryChunkIndexEntry{{Generation: 1}})
	assert.Len(t, manifest.GetChunks(), 3)
}

func TestChunkKeySanitize(t *testing.T) {
	store := newTestStore(t)
	key := store.ChunkKey(3)
	assert.Contains(t, key, "/chunks/00000000000000000003_00000000000000000001")
	manifestKey := store.ManifestKey()
	assert.Contains(t, manifestKey, "/manifest/00000000000000000001")
}

// writeSections assembles the per-vchannel sections from write fixtures.
func writeSections(writes map[string][]uint64) map[string]*ChunkSections {
	sections := make(map[string]*ChunkSections, len(writes))
	for vchannel, timeticks := range writes {
		cs := &ChunkSections{}
		for _, tt := range timeticks {
			key, insert := testWrite(tt, int64(tt))
			cs.Idempotency = append(cs.Idempotency, key)
			cs.Inserts = append(cs.Inserts, insert)
		}
		sections[vchannel] = cs
	}
	return sections
}

func timeticks(records []*streamingpb.VChannelSummaryInsertRecord) []uint64 {
	tts := make([]uint64, 0, len(records))
	for _, record := range records {
		tts = append(tts, record.GetSourceTimetick())
	}
	return tts
}

// testIdempotencyPair builds the two halves of one write, in the shape the
// chunk stores them: the key/offsets overlay and the self-sufficient insert.
func testIdempotencyPair(timeTick uint64, key string, pks []int64, rowOffsets []uint32) (
	*streamingpb.VChannelSummaryIdempotencyRecord,
	*streamingpb.VChannelSummaryInsertRecord,
) {
	insert := &streamingpb.VChannelSummaryInsertRecord{
		SourceMessageId:        &commonpb.MessageID{Id: fmt.Sprintf("m%d", timeTick)},
		SourceTimetick:         timeTick,
		LastConfirmedMessageId: &commonpb.MessageID{Id: fmt.Sprintf("lc%d", timeTick)},
	}
	if len(pks) > 0 {
		insert.Ids = &schemapb.IDs{
			IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: pks}},
		}
	}
	return &streamingpb.VChannelSummaryIdempotencyRecord{Key: key, RowOffsets: rowOffsets}, insert
}

// idempotencySections assembles a vchannel's two aligned slices from pairs.
func idempotencySections(pairs ...func() (*streamingpb.VChannelSummaryIdempotencyRecord, *streamingpb.VChannelSummaryInsertRecord)) *ChunkSections {
	sections := &ChunkSections{}
	for _, pair := range pairs {
		key, insert := pair()
		sections.Idempotency = append(sections.Idempotency, key)
		sections.Inserts = append(sections.Inserts, insert)
	}
	return sections
}

func pair(timeTick uint64, key string, pks []int64, rowOffsets []uint32) func() (*streamingpb.VChannelSummaryIdempotencyRecord, *streamingpb.VChannelSummaryInsertRecord) {
	return func() (*streamingpb.VChannelSummaryIdempotencyRecord, *streamingpb.VChannelSummaryInsertRecord) {
		return testIdempotencyPair(timeTick, key, pks, rowOffsets)
	}
}

func TestMarshalUnmarshalIdempotencySectionsRoundTrip(t *testing.T) {
	sections := map[string]*ChunkSections{
		"v1": idempotencySections(
			pair(100, "key-a", []int64{7, 8}, []uint32{0, 1}),
			pair(103, "key-b", []int64{9}, []uint32{2}),
		),
		"v2": idempotencySections(pair(102, "key-c", []int64{11}, []uint32{0})),
	}
	payload, footer, err := marshalChunk("p1", 7, 1, sections, testRecordCoverage(sections))
	require.NoError(t, err)

	// The chunk span covers every vchannel in the object, not just the first:
	// v2's single write sits between v1's two.
	assert.Equal(t, uint64(100), footer.GetStartTimeTick())
	assert.Equal(t, uint64(103), footer.GetEndTimetick())
	v2Index := vchannelChunkIndex(&streamingpb.PChannelSummaryChunkIndexEntry{Vchannels: footer.GetChunks()}, "v2")
	require.NotNil(t, v2Index)
	assert.NotNil(t, v2Index.GetInserts())
	assert.NotNil(t, v2Index.GetIdempotency())
	assert.Equal(t, uint64(102), v2Index.GetStartTimetick())

	decoded, _, err := unmarshalChunk(payload)
	require.NoError(t, err)
	require.Len(t, decoded["v1"].Inserts, 2)
	assert.Equal(t, []uint64{100, 103}, timeticks(decoded["v1"].Inserts))
	require.Len(t, decoded["v2"].Inserts, 1)

	// The consumer's own join is what turns the two sections back into records.
	records, err := idempotencyview.RecordsFromSections(decoded["v1"].Idempotency, decoded["v1"].Inserts)
	require.NoError(t, err)
	require.Len(t, records, 2)
	assert.Equal(t, "key-a", records[0].IdempotencyKey)
	assert.Equal(t, uint64(100), records[0].SourceTimeTick)
	assert.Equal(t, []uint32{0, 1}, records[0].InsertResult.GetRowOffsets())
	assert.Equal(t, []int64{7, 8}, records[0].InsertResult.GetIds().GetIntId().GetData())
	assert.Equal(t, "lc100", records[0].LastConfirmedMessageID.GetId())
}

func TestMarshalIdempotencySectionOmittedWithoutKeys(t *testing.T) {
	// A write no view remembers still needs its primary keys stored, so the
	// insert section is written; the idempotency section is not.
	sections := map[string]*ChunkSections{
		"v1": idempotencySections(pair(100, "", []int64{5}, nil)),
	}
	payload, footer, err := marshalChunk("p1", 1, 1, sections, testRecordCoverage(sections))
	require.NoError(t, err)
	require.Len(t, footer.GetChunks(), 1)
	assert.NotNil(t, footer.GetChunks()[0].GetInserts())
	assert.Nil(t, footer.GetChunks()[0].GetIdempotency())

	decoded, _, err := unmarshalChunk(payload)
	require.NoError(t, err)
	require.Len(t, decoded["v1"].Inserts, 1)
	assert.Empty(t, decoded["v1"].Idempotency)
	assert.Equal(t, []int64{5}, decoded["v1"].Inserts[0].GetIds().GetIntId().GetData())
}

func TestUnmarshalIdempotencySectionsRejectsMisalignedSections(t *testing.T) {
	// The two sections are rejoined by position. A length mismatch would pair a
	// client key with another write's primary keys, so it must be rejected
	// rather than tolerated as a partial section.
	sections := map[string]*ChunkSections{
		"v1": idempotencySections(
			pair(100, "key-a", []int64{1}, []uint32{0}),
			pair(101, "key-b", []int64{2}, []uint32{1}),
		),
	}
	payload, footer, err := marshalChunk("p1", 1, 1, sections, testRecordCoverage(sections))
	require.NoError(t, err)

	index := proto.Clone(footer.GetChunks()[0]).(*streamingpb.VChannelSummaryChunkIndex)
	index.Inserts.RecordCount = 1
	_, footerStart, err := unmarshalChunkTail(payload)
	require.NoError(t, err)
	_, err = unmarshalIdempotencySections(payload, footerStart, index)
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrStoreCorrupted))
}

// A corrupt durable tail may already be confirmed. Surface data corruption
// instead of silently discarding the confirmed WAL prefix.
func TestProbeChunkForwardStopsAtUnreadableTail(t *testing.T) {
	ctx := context.Background()
	cm := storage.NewLocalChunkManager(objectstorage.RootPath(t.TempDir()))
	store := NewStore(cm, "p1", 1)

	for _, gen := range []uint64{0, 1} {
		_, _, err := store.WriteChunk(ctx, gen, writeSections(map[string][]uint64{"v1": {100 + gen}}), testRecordCoverage(writeSections(map[string][]uint64{"v1": {100 + gen}})))
		require.NoError(t, err)
	}
	// Generation 2 is garbage; 3 is valid but sits behind it.
	require.NoError(t, cm.Write(ctx, store.ChunkKey(2), []byte("not a chunk")))
	_, _, err := store.WriteChunk(ctx, 3, writeSections(map[string][]uint64{"v1": {103}}), testRecordCoverage(writeSections(map[string][]uint64{"v1": {103}})))
	require.NoError(t, err)

	entries, err := store.ProbeChunkForward(ctx, 0)
	require.ErrorIs(t, err, ErrStoreCorrupted)
	require.Empty(t, entries)
}

// inheritManifest produces the manifest a new owner publishes: everything the
// previous one knew, plus what this recovery just learned.
func inheritManifest(
	previous *streamingpb.PChannelSummaryManifest,
	discovered []*streamingpb.PChannelSummaryChunkIndexEntry,
) *streamingpb.PChannelSummaryManifest {
	manifest := &streamingpb.PChannelSummaryManifest{}
	if previous != nil {
		manifest = proto.Clone(previous).(*streamingpb.PChannelSummaryManifest)
	}
	for _, entry := range discovered {
		recordChunk(manifest, entry)
	}
	return manifest
}
