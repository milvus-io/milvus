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
	"encoding/binary"
	"io"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func writeL0File(t *testing.T, cfg *indexpb.StorageConfig, cm ChunkManager, format string, pk PrimaryKey) string {
	t.Helper()
	path := filepath.Join(cfg.RootPath, "delta_log/1/2/3", format)
	layout := &paramtable.Get().DataNodeCfg.DeltalogFormat
	defer layout.SwapTempValue(layout.SwapTempValue(format))
	v := StorageV1
	if format == l0Packed {
		v = StorageV2
	}
	writer, err := NewDeltalogWriter(t.Context(), 1, 2, 3, 4, pk.Type(), path,
		WithVersion(v), WithStorageConfig(cfg), WithUploader(cm.MultiWrite))
	require.NoError(t, err)
	record, _, _, err := BuildDeleteRecord([]PrimaryKey{pk, pk}, []Timestamp{100, 120})
	require.NoError(t, err)
	defer record.Release()
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())
	return path
}

func TestL0DeltalogReader(t *testing.T) {
	paramtable.Init()
	ctx := t.Context()
	for _, pk := range []PrimaryKey{NewInt64PrimaryKey(-42), NewVarCharPrimaryKey("key-42")} {
		t.Run(pk.Type().String(), func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			cm := NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))
			for _, tc := range []struct{ writer, format string }{
				{"json", l0Single}, {"parquet", l0Multi}, {l0Packed, l0Packed},
			} {
				t.Run(tc.format, func(t *testing.T) {
					path := writeL0File(t, cfg, cm, tc.writer, pk)
					reads, probes := 0, 0
					options := []RwOption{
						WithVersion(StorageV3), WithStorageConfig(cfg),
						WithDeltalogReadAt(func(ctx context.Context, key string, offset, length int64) ([]byte, error) {
							probes++
							require.Equal(t, path, key)
							require.Zero(t, offset)
							require.EqualValues(t, 4, length)
							return cm.ReadAt(ctx, key, offset, length)
						}),
						WithDownloader(func(ctx context.Context, paths []string) ([][]byte, error) {
							reads++
							return cm.MultiRead(ctx, paths)
						}),
					}
					counter := metrics.L0DeltalogReadFiles.WithLabelValues(tc.format, metrics.SuccessLabel)
					before := testutil.ToFloat64(counter)
					reader, err := NewL0DeltalogReader(ctx, pk.Type(), path, options...)
					require.NoError(t, err)
					record, err := reader.Next()
					require.NoError(t, err)
					require.Equal(t, []int64{100, 120}, record.Column(1).(*array.Int64).Int64Values())
					if pk.Type() == schemapb.DataType_Int64 {
						require.Equal(t, pk.GetValue(), record.Column(0).(*array.Int64).Value(0))
					} else {
						require.Equal(t, pk.GetValue(), record.Column(0).(*array.String).Value(0))
					}
					_, err = reader.Next()
					require.ErrorIs(t, err, io.EOF)
					require.NoError(t, reader.Close())
					require.Equal(t, before+1, testutil.ToFloat64(counter))
					require.Equal(t, 1, probes)
					if tc.format == l0Packed {
						require.Zero(t, reads)
					} else {
						require.Equal(t, 1, reads)
					}

					wrongType := schemapb.DataType_Int64
					if pk.Type() == wrongType {
						wrongType = schemapb.DataType_VarChar
					}
					reader, err = NewL0DeltalogReader(ctx, wrongType, path, options...)
					if err == nil {
						_, err = reader.Next()
						require.NoError(t, reader.Close())
					}
					require.Error(t, err)
					require.NotErrorIs(t, err, io.EOF)
				})
			}
		})
	}
}

func TestL0DeltalogPackedReaderSelection(t *testing.T) {
	paramtable.Init()
	for _, pk := range []PrimaryKey{NewInt64PrimaryKey(-42), NewVarCharPrimaryKey("key-42")} {
		t.Run(pk.Type().String(), func(t *testing.T) {
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
			cm := NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))
			path := writeL0File(t, cfg, cm, l0Packed, pk)
			otherPK := schemapb.DataType_Int64
			if pk.Type() == otherPK {
				otherPK = schemapb.DataType_VarChar
			}
			wrong, err := NewL0DeltalogReader(t.Context(), otherPK, path, WithStorageConfig(cfg),
				WithDeltalogReadAt(cm.ReadAt), WithDeltalogEntries(2))
			require.NoError(t, err)
			_, err = wrong.Next()
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.NoError(t, wrong.Close())

			for _, tc := range []struct {
				name  string
				count RwOption
				ffi   bool
			}{
				{"trusted", WithDeltalogEntries(2), true},
				{"path only", nil, false},
				{"historical zero", WithDeltalogEntries(0), false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					// The caller's version alone must not select either packed API.
					opts := []RwOption{WithVersion(StorageV3), WithStorageConfig(cfg), WithDeltalogReadAt(cm.ReadAt)}
					if tc.count != nil {
						opts = append(opts, tc.count)
					}
					reader, err := NewL0DeltalogReader(t.Context(), pk.Type(), path, opts...)
					require.NoError(t, err)
					defer reader.Close()
					// A path reader also accepts WithVersion(StorageV3). Check the actual native backend.
					inner := reader.(*l0DeltalogReader).reader
					if tc.ffi {
						require.IsType(t, (*ffiPackedRecordReader)(nil), inner)
					} else {
						require.IsType(t, (*IterativeRecordReader)(nil), inner)
					}
					var got DeleteData
					err = VisitDeltalog(t.Context(), reader, pk.Type(), func(batch *DeleteBatch) error {
						batch.AppendBatchTo(&got)
						return nil
					})
					require.NoError(t, err)
					require.Equal(t, []Timestamp{100, 120}, got.Tss)
					require.Len(t, got.Pks, 2)
					for _, key := range got.Pks {
						require.Equal(t, pk.GetValue(), key.GetValue())
					}
				})
			}
		})
	}
}

// A Float64 timestamp has the same buffer layout as an Int64 timestamp.
// A projected schema alone cannot tell those two files apart.
func TestL0DeltalogPackedTimestampType(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	cm := NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))
	path := filepath.Join(cfg.RootPath, "bad-ts")
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 0, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 1, DataType: schemapb.DataType_Double},
	}}
	physical, err := ConvertToArrowSchema(schema, true)
	require.NoError(t, err)
	b := array.NewRecordBuilder(memory.DefaultAllocator, physical)
	defer b.Release()
	b.Field(0).(*array.Int64Builder).Append(42)
	b.Field(1).(*array.Float64Builder).Append(100)
	batch := NewSimpleArrowRecord(b.NewRecord(), map[int64]int{0: 0, 1: 1})
	defer batch.Release()
	writer, err := NewPackedRecordWriterWithFieldIDNames("", []string{path}, schema,
		packed.DefaultWriteBufferSize, packed.DefaultMultiPartUploadSize,
		[]storagecommon.ColumnGroup{{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{0, 1}}}, cfg, nil)
	require.NoError(t, err)
	require.NoError(t, writer.Write(batch))
	require.NoError(t, writer.Close())
	for _, entries := range []int64{0, 1} {
		reader, err := NewL0DeltalogReader(t.Context(), schemapb.DataType_Int64, path,
			WithDeltalogReadAt(cm.ReadAt), WithStorageConfig(cfg), WithDeltalogEntries(entries))
		if err == nil {
			_, err = reader.Next()
			require.NoError(t, reader.Close())
		}
		require.Error(t, err, "EntriesNum=%d", entries)
		require.NotErrorIs(t, err, io.EOF)
	}
}

func singleFieldL0Blob(t *testing.T, values ...string) []byte {
	t.Helper()
	writer := newDeltalogStreamWriter(1, 2, 3)
	_, err := writer.GetRecordWriter()
	require.NoError(t, err)
	builder := array.NewStringBuilder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendValues(values, nil)
	raw := builder.NewStringArray()
	defer raw.Release()
	require.NoError(t, writer.writeJSON(raw, nil))
	blob, err := writer.Finalize()
	require.NoError(t, err)
	return blob.Value
}

func TestL0DeltalogLegacyValidation(t *testing.T) {
	ctx := t.Context()
	good := singleFieldL0Blob(t, "42,100")
	br, err := NewBinlogReader(good)
	require.NoError(t, err)
	defer br.Close()
	eventStart := len(good) - br.buffer.Len()
	typeOffset := binary.Size(Timestamp(0))
	change := func(offset int, value byte) []byte {
		data := bytes.Clone(good)
		data[offset] = value
		return data
	}
	multi := makeParquetDeltalogBlob(t, 1, 2).Value
	wrongColumn := bytes.ReplaceAll(multi, []byte("pk"), []byte("ts"))
	require.NotEqual(t, multi, wrongColumn)
	invalidExtras := bytes.Clone(good)
	common.Endian.PutUint32(invalidExtras[eventStart-int(br.ExtraLength)-4:], math.MaxUint32)
	for name, data := range map[string][]byte{
		"short":                     good[:3],
		"unknown":                   []byte("bad!"),
		"no descriptor":             good[:4],
		"wrong descriptor":          change(4+typeOffset, byte(InsertEventType)),
		"invalid extras":            invalidExtras,
		"no event":                  good[:eventStart],
		"non delete":                change(eventStart+typeOffset, byte(InsertEventType)),
		"truncated":                 good[:len(good)-4],
		"trailing bytes":            append(bytes.Clone(good), 0),
		"wrong multi-field columns": wrongColumn,
		"bad comma key":             singleFieldL0Blob(t, "no,100"),
		"bad comma timestamp":       singleFieldL0Blob(t, "42,x"),
		"non numeric timestamp":     singleFieldL0Blob(t, `{"pkType":5,"ts":"100","pk":42}`),
		"invalid JSON":              singleFieldL0Blob(t, `{"pkType":5,"ts":100,"pk":42`),
		"wrong key":                 singleFieldL0Blob(t, `{"pkType":21,"ts":100,"pk":"42"}`),
	} {
		t.Run(name, func(t *testing.T) {
			reads := 0
			reader, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, "source",
				WithDownloader(func(context.Context, []string) ([][]byte, error) {
					reads++
					return [][]byte{data}, nil
				}))
			if err == nil {
				err = VisitDeltalog(ctx, reader, schemapb.DataType_Int64, func(*DeleteBatch) error {
					t.Fatal("corrupt file yielded deletes")
					return nil
				})
				require.NoError(t, reader.Close())
			}
			require.ErrorIs(t, err, merr.ErrDataIntegrity)
			require.Equal(t, 1, reads)
		})
	}
}

func TestL0DeltalogFailureAfterBatch(t *testing.T) {
	ctx := t.Context()
	rows := slices.Repeat([]string{"42,100"}, 1024)
	blob := singleFieldL0Blob(t, append(rows, "invalid")...)
	reads, seen := 0, 0
	reader, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, "source", WithDownloader(
		func(context.Context, []string) ([][]byte, error) {
			reads++
			return [][]byte{blob}, nil
		}))
	require.NoError(t, err)
	err = VisitDeltalog(ctx, reader, schemapb.DataType_Int64, func(batch *DeleteBatch) error {
		require.Nil(t, batch.raw)
		require.EqualValues(t, 42, batch.Pks[0].GetValue())
		require.EqualValues(t, 100, batch.Tss[0])
		seen += len(batch.Pks)
		return nil
	})
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, reader.Close())
	require.Equal(t, 1024, seen)
	require.Equal(t, 1, reads)
}

func TestL0DeltalogProbeFailure(t *testing.T) {
	for _, cause := range []error{merr.WrapErrIoKeyNotFound("missing"), context.Canceled, io.ErrUnexpectedEOF} {
		counter := metrics.L0DeltalogReadFiles.WithLabelValues(l0Unknown, metrics.FailLabel)
		before := testutil.ToFloat64(counter)
		reader, err := NewL0DeltalogReader(t.Context(), schemapb.DataType_Int64, "source",
			WithDeltalogReadAt(func(context.Context, string, int64, int64) ([]byte, error) {
				return []byte("PAR1"), cause
			}),
			WithDownloader(func(context.Context, []string) ([][]byte, error) {
				t.Fatal("probe failure must not open another reader")
				return nil, nil
			}))
		require.ErrorIs(t, err, cause)
		require.Nil(t, reader)
		require.Equal(t, before+1, testutil.ToFloat64(counter))
	}
}

func TestL0DeltalogProbeBoundaries(t *testing.T) {
	read := WithDeltalogReadAt(func(context.Context, string, int64, int64) ([]byte, error) {
		t.Fatal("invalid metadata must fail before accessing storage")
		return nil, nil
	})
	for _, tc := range []struct {
		path  string
		count int64
	}{
		{"", 1}, {"file", -1},
	} {
		_, err := NewL0DeltalogReader(t.Context(), schemapb.DataType_Int64, tc.path, read, WithDeltalogEntries(tc.count))
		require.ErrorIs(t, err, merr.ErrDataIntegrity)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, "file", WithDeltalogEntries(1),
		WithDeltalogReadAt(func(context.Context, string, int64, int64) ([]byte, error) {
			cancel()
			return []byte("PAR1"), nil
		}))
	require.ErrorIs(t, err, context.Canceled)
}

func TestL0DeltalogCountAndOwnership(t *testing.T) {
	ctx := t.Context()
	value := singleFieldL0Blob(t, "42,100")
	open := func(count int64) (RecordReader, error) {
		return NewL0DeltalogReader(ctx, schemapb.DataType_Int64, "source", WithDeltalogEntries(count),
			WithDownloader(func(context.Context, []string) ([][]byte, error) {
				return [][]byte{value}, nil
			}))
	}
	_, err := open(2)
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	r, err := open(1)
	require.NoError(t, err)
	rec, err := r.Next()
	require.NoError(t, err)
	rec.Retain()
	defer rec.Release()
	require.NoError(t, r.Close())
	require.NoError(t, r.Close())
	require.EqualValues(t, 42, rec.Column(0).(*array.Int64).Value(0))

	value = makeParquetDeltalogBlob(t, 0, 0).Value
	r, err = open(0)
	require.NoError(t, err)
	_, err = r.Next()
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, r.Close())
}

// The historical writer left physical column names empty. V2 can read it,
// so the same object distinguishes a hard FFI error from a decoder retry.
func TestL0DeltalogNoFallbackToPathReader(t *testing.T) {
	ctx := t.Context()
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	path := filepath.Join(cfg.RootPath, "unnamed")
	schema := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{
		{FieldID: 0, DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		{FieldID: 1, DataType: schemapb.DataType_Int64},
	}}
	writer, err := NewPackedRecordWriter("", []string{path}, schema, packed.DefaultWriteBufferSize,
		packed.DefaultMultiPartUploadSize, []storagecommon.ColumnGroup{{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{0, 1}}}, cfg, nil)
	require.NoError(t, err)
	record, _, _, err := BuildDeleteRecord([]PrimaryKey{NewInt64PrimaryKey(42)}, []Timestamp{100})
	require.NoError(t, err)
	defer record.Release()
	require.NoError(t, writer.Write(record))
	require.NoError(t, writer.Close())

	// Existing target-segment reads remain path-based.
	target, err := NewDeltalogReader(ctx, schemapb.DataType_Int64, []string{path},
		WithStorageConfig(cfg), WithVersion(StorageV3))
	require.NoError(t, err)
	got, err := target.Next()
	require.NoError(t, err)
	require.EqualValues(t, 42, got.Column(0).(*array.Int64).Value(0))
	require.NoError(t, target.Close())

	cm := NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))
	reader, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, path,
		WithStorageConfig(cfg), WithDeltalogReadAt(cm.ReadAt), WithDeltalogEntries(1))
	if err == nil {
		_, err = reader.Next()
		require.NoError(t, reader.Close())
	}
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
}

func TestL0DeltalogNoDecoderRetry(t *testing.T) {
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	cm := NewLocalChunkManager(objectstorage.RootPath(cfg.RootPath))
	ctx := t.Context()
	path := writeL0File(t, cfg, cm, l0Packed, NewInt64PrimaryKey(42))
	downloader := WithDownloader(func(context.Context, []string) ([][]byte, error) {
		t.Fatal("packed error reached the Legacy downloader")
		return nil, nil
	})
	opts := []RwOption{WithDeltalogReadAt(cm.ReadAt), WithStorageConfig(cfg), downloader}
	reader, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, path, append(opts, WithDeltalogEntries(3))...)
	require.NoError(t, err)
	_, err = reader.Next()
	require.NoError(t, err)
	_, err = reader.Next()
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.NoError(t, reader.Close())

	// Simulate a transport error after consuming the first real FFI batch.
	r, err := NewL0DeltalogReader(ctx, schemapb.DataType_Int64, path, append(opts, WithDeltalogEntries(2))...)
	require.NoError(t, err)
	l0 := r.(*l0DeltalogReader)
	require.IsType(t, (*ffiPackedRecordReader)(nil), l0.reader)
	failures, seen := 0, 0
	l0.reader = &IterativeRecordReader{cur: l0.reader, iterate: func() (RecordReader, error) {
		failures++
		return nil, io.ErrUnexpectedEOF
	}}
	err = VisitDeltalog(ctx, r, schemapb.DataType_Int64, func(batch *DeleteBatch) error {
		seen += len(batch.Pks)
		return nil
	})
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, err = r.Next()
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	require.Equal(t, 1, failures)
	require.Equal(t, 2, seen)
	require.NoError(t, r.Close())

	r, err = NewL0DeltalogReader(ctx, schemapb.DataType_Int64, path, opts...)
	require.NoError(t, err)
	stop := merr.WrapErrServiceUnavailableMsg("visitor failed")
	calls := 0
	err = VisitDeltalog(ctx, r, schemapb.DataType_Int64, func(*DeleteBatch) error {
		calls++
		return stop
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, 1, calls)
	require.NoError(t, r.Close())

	payload, err := cm.Read(ctx, path)
	require.NoError(t, err)
	require.NoError(t, cm.Write(ctx, path, payload[:len(payload)-4]))
	r, err = NewL0DeltalogReader(ctx, schemapb.DataType_Int64, path, opts...)
	require.NoError(t, err)
	_, err = r.Next()
	require.Error(t, err)
	require.NotErrorIs(t, err, io.EOF)
	require.NoError(t, r.Close())
}
