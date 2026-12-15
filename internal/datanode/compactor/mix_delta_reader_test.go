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

package compactor

import (
	"context"
	"io"
	"maps"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/bytedance/mockey"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMixDeltaLegacyDeleteCompatibility(t *testing.T) {
	paramtable.Init()
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		for _, v2 := range []bool{false, true} {
			version := storage.StorageV1
			if v2 {
				version = storage.StorageV2
			}
			t.Run(kind.String()+map[bool]string{false: "-V1", true: "-V2"}[v2], func(t *testing.T) {
				ctx := t.Context()
				s := replayTestSchema()
				s.Fields[0].DataType = kind
				plan := &datapb.CompactionPlan{Schema: s, Channel: "p1_1v0"}
				seg := &datapb.CompactionSegmentBinlogs{SegmentID: 7, CollectionID: 1, PartitionID: 1}
				root := t.TempDir()
				cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: root}
				blobs := map[string][]byte{}
				opts := []storage.RwOption{
					storage.WithVersion(version), storage.WithStorageConfig(cfg),
					storage.WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
						var out [][]byte
						for _, p := range paths {
							out = append(out, blobs[p])
						}
						return out, nil
					}),
					storage.WithUploader(func(ctx context.Context, kvs map[string][]byte) error { maps.Copy(blobs, kvs); return nil }),
				}
				pks := []storage.PrimaryKey{storage.NewInt64PrimaryKey(12), storage.NewInt64PrimaryKey(13)}
				if kind == schemapb.DataType_VarChar {
					pks = []storage.PrimaryKey{storage.NewVarCharPrimaryKey("一直"), storage.NewVarCharPrimaryKey("data🌍")}
				}
				for i, path := range []string{filepath.Join(root, "first"), filepath.Join(root, "second")} {
					w, err := storage.NewDeltalogWriter(ctx, 1, 1, 7, int64(i+1), kind, path, opts...)
					require.NoError(t, err)
					rec, _, _, err := storage.BuildDeleteRecord(pks, [][]uint64{{310, 250}, {205, 420}}[i])
					require.NoError(t, err)
					require.NoError(t, w.Write(rec))
					rec.Release()
					require.NoError(t, w.Close())
					seg.Deltalogs = append(seg.Deltalogs, &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{{LogPath: path, EntriesNum: 2}}})
				}
				ref, err := compaction.ComposeDeleteFromDeltalogsV1(ctx, kind, seg.Deltalogs, opts...)
				require.NoError(t, err)
				require.Equal(t, map[any]uint64{pks[0].GetValue(): 310, pks[1].GetValue(): 420}, ref)
				got, err := loadMixDeltas(ctx, plan, seg, s.Fields[0], time.Now(), newUpdateProjection(s), 1<<20, opts...)
				require.NoError(t, err)
				require.Equal(t, len(ref), got.GetDeltalogDeleteCount())
				for pk, ts := range ref {
					require.True(t, got.WouldFilter(pk, ts-1, -1))
					require.False(t, got.WouldFilter(pk, ts, -1))
				}
			})
		}
	}
}

func TestUpdateReplayBuilderCapacity(t *testing.T) {
	const n = 65536
	for _, isList := range []bool{false, true} {
		name := "int64"
		if isList {
			name = "list"
		}
		t.Run(name, func(t *testing.T) {
			f := replayTestSchema().Fields[1]
			lit := replayTestAge(44).GetLiteral()
			if isList {
				f = &schemapb.FieldSchema{FieldID: 103, DataType: schemapb.DataType_Array, ElementType: schemapb.DataType_VarChar, ElementNullable: true, Nullable: true}
				lit = replayTestBinaryArray("ok").GetLiteral()
				lit.GetArrayValue().ValidData = []bool{true}
			}
			typ, err := storage.ArrowTypeForField(f)
			require.NoError(t, err)
			b := array.NewBuilder(memory.DefaultAllocator, typ)
			b.AppendNulls(n)
			base := b.NewArray()
			b.Release()
			defer base.Release()
			trace := &replayTestAllocator{Allocator: memory.DefaultAllocator}
			memory.DefaultAllocator = trace
			defer func() { memory.DefaultAllocator = trace.Allocator }()
			got, err := storage.ApplyMutationLiterals(base, f, []typeutil.Pair[int, *schemapb.UpdateLiteral]{typeutil.NewPair(n-1, lit)}, int(storage.MutationLiteralSize(lit, f)))
			memory.DefaultAllocator = trace.Allocator
			require.NoError(t, err)
			defer got.Release()
			require.Equal(t, n, got.Len())
			require.Equal(t, n-1, got.NullN())
			largest := slices.Max(trace.alloc)
			for _, r := range trace.realloc {
				largest = max(largest, r[1])
			}

			if isList {
				l := got.(*array.List)
				lo, hi := l.ValueOffsets(n - 1)
				require.EqualValues(t, 1, hi-lo)
				require.Equal(t, "ok", l.ListValues().(*array.String).Value(int(lo)))
				require.LessOrEqual(t, largest, 4*n+64)
			} else {
				require.EqualValues(t, 44, got.(*array.Int64).Value(n-1))
				require.Equal(t, 8*n, largest)
			}
		})
	}
}

type testDeltaDeleteReader struct {
	rec    *materializerTestRecord
	after  error
	served bool
	close  func()
}

func (r *testDeltaDeleteReader) Next() (storage.Record, error) {
	if r.served {
		return nil, r.after
	}
	r.served = true
	return r.rec, nil
}

func (r *testDeltaDeleteReader) Close() error {
	releaseArrowArrays(r.rec.columns)
	r.close()
	return nil
}

func TestMixDeltaDirectDispatch(t *testing.T) {
	paramtable.Init()
	s := replayTestSchema()
	plan := &datapb.CompactionPlan{Schema: s, Channel: "p1_1v0"}
	seg := &datapb.CompactionSegmentBinlogs{SegmentID: 4, PartitionID: 1, CollectionID: 1}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	p := newUpdateProjection(s)
	var events []string
	var files []*datapb.Binlog
	failed := errors.New("delete read failure")
	del := mockey.Mock(storage.NewDeltalogReader).To(func(ctx context.Context, pk schemapb.DataType, paths []string, opts ...storage.RwOption) (storage.RecordReader, error) {
		require.Len(t, paths, 1)
		file := paths[0]
		events = append(events, "open "+file)
		stop := io.EOF
		if file == "bad" {
			stop = failed
		}
		ts := int64(300)
		if file == "d2" {
			ts = 200
		}
		return &testDeltaDeleteReader{
			rec:   &materializerTestRecord{len: 2, columns: map[int64]arrow.Array{0: replayTestInt(1, 1), 1: replayTestInt(ts, ts-1)}},
			after: stop,
			close: func() { events = append(events, "close "+file) },
		}, nil
	}).Build()
	defer del.UnPatch()
	upd := mockey.Mock(storage.VisitMutationDelta).To(func(ctx context.Context, file *datapb.Binlog, scope deltacodec.Layout, proj *deltacodec.FieldProjection, config *indexpb.StorageConfig, plug *indexcgopb.StoragePluginContext, window int64, visit func(storage.MutationDelta) error) error {
		require.Same(t, p.decoder, proj)
		require.Same(t, cfg, config)
		require.EqualValues(t, 1<<20, window)
		files = append(files, file)
		events = append(events, file.LogPath)
		return visit(storage.MutationDelta{Rows: []deltacodec.Row{replayTestRow(320, []int64{2}, replayTestAge(77))}})
	}).Build()
	defer upd.UnPatch()
	load := func(ctx context.Context) (*mixDeltas, error) {
		return loadMixDeltas(ctx, plan, seg, s.Fields[0], time.Now(), p, 1<<20, storage.WithStorageConfig(cfg))
	}
	u1 := &datapb.Binlog{LogPath: "u1", UpdateKeys: 1, EntriesNum: 1}
	u2 := &datapb.Binlog{LogPath: "u2", UpdateKeys: 1, EntriesNum: 1}
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "d1"}, u1}}, {}, {Binlogs: []*datapb.Binlog{{LogPath: "d2"}, u2}}}
	d, err := load(t.Context())
	require.NoError(t, err)
	require.True(t, d.Filtered(int64(1), 270, -1))
	require.False(t, d.Filtered(int64(1), 310, -1))
	require.EqualValues(t, 320, d.updates[int64(2)][101].ts)
	require.Len(t, files, 2)
	require.Same(t, u1, files[0])
	require.Same(t, u2, files[1])
	require.Equal(t, []string{"open d1", "close d1", "u1", "open d2", "close d2", "u2"}, events)
	events = nil
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "bad"}, u2}}}
	_, err = load(t.Context())
	require.ErrorIs(t, err, failed)
	require.Equal(t, []string{"open bad", "close bad"}, events)
	events = nil
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = load(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, events)
	plan.PluginContext = []*commonpb.KeyValuePair{{Key: hookutil.CipherConfigUnsafeEZK, Value: "invalid"}}
	seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: []*datapb.Binlog{{LogPath: "d1"}}}}
	_, err = load(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"open d1", "close d1"}, events)
	seg.Deltalogs[0].Binlogs = []*datapb.Binlog{u1}
	_, err = load(t.Context())
	require.Error(t, err)
}

func TestDeltaProjectionSharedByReaders(t *testing.T) {
	paramtable.Init()
	opens, _ := observeDeltaReaders(t)
	ctx := t.Context()
	schema := replayTestSchema()
	plan := &datapb.CompactionPlan{Schema: schema, Channel: "p1_1v0"}
	projection := newUpdateProjection(schema)
	dir := t.TempDir()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
	base := deltacodec.Layout{CollectionID: 1, PartitionID: 1, VChannel: plan.Channel, PKType: schemapb.DataType_Int64}
	var plain, manifest []*datapb.Binlog
	for i, field := range []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}, {ID: 102, Type: schemapb.DataType_VarChar}} {
		l := base
		l.Fields = []deltacodec.Field{field}
		path := filepath.Join(dir, schema.Fields[i+1].Name)
		row := replayTestRow(100, []int64{10, 11}, replayTestAge(42))
		if i == 1 {
			row = replayTestRow(150, []int64{10, 12}, replayTestNull(102))
		}
		_, err := storage.WriteMutationDeltaBinlog(ctx, path, storage.MutationDelta{Layout: l, Rows: []deltacodec.Row{row}}, cfg, nil)
		require.NoError(t, err)
		plain = append(plain, &datapb.Binlog{LogPath: path, EntriesNum: 1, UpdateKeys: 2})
		manifest = append(manifest, &datapb.Binlog{LogPath: path, EntriesNum: 1})
	}
	listing := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{{Binlogs: manifest}}, nil).Build()
	defer listing.UnPatch()
	var mu sync.Mutex
	seen := map[*deltacodec.Decoder]*deltacodec.FieldProjection{}
	var origDecoder func(deltacodec.Layout, *arrow.Schema, *deltacodec.FieldProjection) (*deltacodec.Decoder, error)
	dec := mockey.Mock(deltacodec.NewDecoder).Origin(&origDecoder).To(func(l deltacodec.Layout, s *arrow.Schema, p *deltacodec.FieldProjection) (*deltacodec.Decoder, error) {
		decoder, err := origDecoder(l, s, p)
		mu.Lock()
		seen[decoder] = p
		mu.Unlock()
		return decoder, err
	}).Build()
	defer dec.UnPatch()
	const count = 8
	const window = 3 << 20
	var wg sync.WaitGroup
	var outputs [count]*mixDeltas
	var errs [count]error
	for i := range count {
		wg.Add(1)
		go func() {
			defer wg.Done()

			seg := &datapb.CompactionSegmentBinlogs{SegmentID: int64(i + 1), CollectionID: 1, PartitionID: 1}
			if i%2 == 0 {
				seg.Manifest = "fixture"
			} else {
				seg.Deltalogs = []*datapb.FieldBinlog{{Binlogs: plain}}
			}
			outputs[i], errs[i] = loadMixDeltas(ctx, plan, seg, schema.Fields[0], time.Now(), projection, window, storage.WithStorageConfig(cfg))
		}()
	}
	wg.Wait()
	for i, d := range outputs {
		require.NoError(t, errs[i])
		require.Len(t, d.updates, 3)
		require.EqualValues(t, 42, d.updates[int64(10)][101].literal.GetScalarValue().GetLongData())
		require.True(t, d.updates[int64(10)][102].literal.GetSetNull())
		require.NotContains(t, d.updates[int64(11)], int64(102))
		require.NotContains(t, d.updates[int64(12)], int64(101))
	}
	require.Len(t, *opens, 2*count)
	for _, f := range *opens {
		v := f.readBytes
		require.EqualValues(t, window, v)
	}
	require.Len(t, seen, 2*count)
	for _, p := range seen {
		require.Same(t, projection.decoder, p)
	}
	// A nil projection must fail when an UPDATE is encountered.
	for _, m := range []string{"fixture", ""} {
		seg := &datapb.CompactionSegmentBinlogs{Manifest: m, SegmentID: 42, CollectionID: 1, PartitionID: 1, Deltalogs: []*datapb.FieldBinlog{{Binlogs: plain}}}
		_, err := loadMixDeltas(ctx, plan, seg, schema.Fields[0], time.Now(), updateProjection{}, window, storage.WithStorageConfig(cfg))
		require.Error(t, err)
	}
	// The old schema-taking wrapper must still validate the second physical file.
	plain[1].UpdateKeys = 3
	err := storage.ReadMutationDelta(ctx, plain[1], base, schema, cfg, nil, func(storage.MutationDelta) error { return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
}

type deltaReaderOpen struct {
	path      string
	schema    *arrow.Schema
	readBytes int64
}

func observeDeltaReaders(t *testing.T) (*[]deltaReaderOpen, func()) {
	t.Helper()
	var mu sync.Mutex
	var opens []deltaReaderOpen
	var open func([]string, *arrow.Schema, int64, *indexpb.StorageConfig, *indexcgopb.StoragePluginContext, packed.ExternalReaderContext, ...packed.ReaderOption) (*packed.PackedReader, error)
	patch := mockey.Mock(packed.NewPackedReaderWithExtfs).Origin(&open).To(func(paths []string, schema *arrow.Schema, window int64, cfg *indexpb.StorageConfig, plugin *indexcgopb.StoragePluginContext, ext packed.ExternalReaderContext, opts ...packed.ReaderOption) (*packed.PackedReader, error) {
		mu.Lock()
		opens = append(opens, deltaReaderOpen{paths[0], schema, window})
		mu.Unlock()
		return open(paths, schema, window, cfg, plugin, ext, opts...)
	}).Build()
	stop := sync.OnceFunc(func() { patch.UnPatch() })
	t.Cleanup(stop)
	return &opens, stop
}

func TestManifestDeltaFileOrder(t *testing.T) {
	paramtable.Init()
	for _, kind := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(kind.String(), func(t *testing.T) {
			ctx := t.Context()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			s := replayTestSchema()
			pk := s.Fields[0]
			pk.DataType = kind
			plan := &datapb.CompactionPlan{Channel: "p1_1v0", Schema: s}

			seg := &datapb.CompactionSegmentBinlogs{CollectionID: 1, PartitionID: 1, SegmentID: 4, Manifest: "fixture"}
			var target storage.PrimaryKey = storage.NewInt64PrimaryKey(101)
			row := replayTestRow(600, []int64{101}, replayTestAge(80))
			if kind == schemapb.DataType_VarChar {
				target = storage.NewVarCharPrimaryKey("茶🍵")
				row.PrimaryKeys = &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"茶🍵"}}}}
			}
			path := filepath.Join(cfg.RootPath, "delete")
			w, err := storage.NewDeltalogWriter(ctx, 1, 1, 4, 10, kind, path, storage.WithVersion(storage.StorageV2), storage.WithStorageConfig(cfg))
			require.NoError(t, err)
			rec, _, _, err := storage.BuildDeleteRecord([]storage.PrimaryKey{target, target}, []uint64{500, 200})
			require.NoError(t, err)
			defer rec.Release()
			require.NoError(t, w.Write(rec))
			require.NoError(t, w.Close())
			updatePath := filepath.Join(cfg.RootPath, "update")
			layout := deltacodec.Layout{
				CollectionID: 1,
				PartitionID:  1,
				VChannel:     plan.Channel,
				PKType:       kind,
				Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
			}
			_, err = storage.WriteMutationDeltaBinlog(ctx, updatePath, storage.MutationDelta{Layout: layout, Rows: []deltacodec.Row{row}}, cfg, nil)
			require.NoError(t, err)
			del := &datapb.Binlog{LogPath: path, EntriesNum: 2}
			upd := &datapb.Binlog{LogPath: updatePath, EntriesNum: 1}
			group := &datapb.FieldBinlog{Binlogs: []*datapb.Binlog{del}}
			listing := mockey.Mock(packed.GetDeltaLogsFromManifestWithExtfs).Return([]*datapb.FieldBinlog{group}, nil).Build()
			defer listing.UnPatch()
			want, err := compaction.ComposeDeleteFromDeltalogs(ctx, kind, seg, storage.WithStorageConfig(cfg))
			require.NoError(t, err)
			require.Equal(t, map[any]uint64{target.GetValue(): 500}, want)
			for _, files := range [][]*datapb.Binlog{{del}, {upd, del}, {del, upd}, {upd}} {
				group.Binlogs = files
				d, err := loadMixDeltas(ctx, plan, seg, pk, time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(cfg))
				require.NoError(t, err)
				key := target.GetValue()
				require.Equal(t, len(files) == 2 || files[0] == del, d.Filtered(key, 499, -1))
				require.False(t, d.Filtered(key, 500, -1))
				if len(files) == 2 || files[0] == upd {
					require.EqualValues(t, 80, d.updates[key][101].literal.GetScalarValue().GetLongData())
				} else {
					require.Empty(t, d.updates)
				}
			}
			for _, bad := range [][]*datapb.Binlog{
				{{LogPath: del.LogPath, EntriesNum: 1}, {LogPath: upd.LogPath, EntriesNum: 2}},
				{{LogPath: del.LogPath, EntriesNum: 3}},
				{del, {LogPath: upd.LogPath, EntriesNum: 2}},
			} {
				group.Binlogs = bad
				_, err = loadMixDeltas(ctx, plan, seg, pk, time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(cfg))
				require.ErrorIs(t, err, merr.ErrDataIntegrity)
			}
			group.Binlogs = []*datapb.Binlog{{EntriesNum: 0}, upd}
			_, err = loadMixDeltas(ctx, plan, seg, pk, time.Now(), newUpdateProjection(plan.GetSchema()), 4<<20, storage.WithStorageConfig(cfg))
			require.NoError(t, err)
		})
	}
}
