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
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage/deltacodec"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/messagespb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestReadMutationDeltaFile(t *testing.T) {
	paramtable.Init()
	for _, pkType := range []schemapb.DataType{schemapb.DataType_Int64, schemapb.DataType_VarChar} {
		t.Run(pkType.String(), func(t *testing.T) {
			dir := t.TempDir()
			cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: dir}
			path := filepath.Join(dir, "update")
			keys := &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20}}}}
			if pkType == schemapb.DataType_VarChar {
				keys.IdField = &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"x", "y"}}}
			}
			l := deltacodec.Layout{
				CollectionID: 100,
				VChannel:     "p1_100v0",
				PartitionID:  -1,
				PKType:       pkType,
				Fields: []deltacodec.Field{
					{ID: 101, Type: schemapb.DataType_Timestamptz, Nullable: true},
					{
						ID:              102,
						Type:            schemapb.DataType_Array,
						Element:         schemapb.DataType_Int64,
						ElementNullable: proto.Bool(true),
					},
				},
			}
			scalar := &messagespb.UpdateAssignment{
				FieldId: 101,
				Literal: &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_ScalarValue{ScalarValue: &schemapb.ValueField{Data: &schemapb.ValueField_TimestamptzData{TimestamptzData: 123456789}}},
				},
			}
			array := &messagespb.UpdateAssignment{
				FieldId: 102,
				Literal: &schemapb.UpdateLiteral{
					Value: &schemapb.UpdateLiteral_ArrayValue{
						ArrayValue: &schemapb.ScalarField{
							Data:      &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: []int64{35, 0}}},
							ValidData: []bool{true, false},
						},
					},
				},
			}
			rows := []deltacodec.Row{
				{
					TimeTick:    math.MaxUint64,
					Operation:   deltacodec.Update,
					PrimaryKeys: keys,
					Assignments: []*messagespb.UpdateAssignment{scalar, array},
				},
				{
					TimeTick:    100,
					Operation:   deltacodec.Update,
					PrimaryKeys: keys,
					Assignments: []*messagespb.UpdateAssignment{{FieldId: 101, Literal: &schemapb.UpdateLiteral{Value: &schemapb.UpdateLiteral_SetNull{SetNull: true}}}},
				},
			}
			_, err := WriteMutationDeltaBinlog(t.Context(), path, MutationDelta{Layout: l, Rows: rows}, cfg, nil)
			require.NoError(t, err)
			reader, err := packed.NewPackedReader([]string{path}, nil, deltaWriteBufferSize, cfg, nil)
			require.NoError(t, err)
			discovered := reader.Schema()
			require.NoError(t, reader.Close())
			version, ok := discovered.Metadata().GetValue("delta_format_version")
			require.True(t, ok)
			require.Equal(t, "1", version)
			// The existing explicit-schema path must still read the same file.
			reader, err = packed.NewPackedReader([]string{path}, discovered, deltaWriteBufferSize, cfg, nil)
			require.NoError(t, err)
			rec, err := reader.ReadNext()
			require.NoError(t, err)
			require.EqualValues(t, len(rows), rec.NumRows())
			require.NoError(t, reader.Close())

			schema := &schemapb.CollectionSchema{
				Fields: []*schemapb.FieldSchema{
					{FieldID: 101, DataType: schemapb.DataType_Timestamptz},
					{
						FieldID:         102,
						DataType:        schemapb.DataType_Array,
						ElementType:     schemapb.DataType_Int64,
						ElementNullable: true,
					},
				},
				Properties: []*commonpb.KeyValuePair{{Key: "max_field_id", Value: "102"}},
			}
			meta := &datapb.Binlog{LogPath: path, EntriesNum: 2, UpdateKeys: 4}
			var got []deltacodec.Row
			require.ErrorContains(t, ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { return nil }), "NULL assignment")
			schema.Fields[0].Nullable = true
			meta.TimestampFrom, meta.TimestampTo = 100, math.MaxUint64-1
			require.ErrorIs(t, ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { t.Fatal("invalid batch delivered"); return nil }), merr.ErrDataIntegrity)
			meta.TimestampTo = math.MaxUint64
			visitErr := merr.WrapErrServiceUnavailableMsg("failed to consume delta")
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { return visitErr })
			require.ErrorIs(t, err, visitErr)
			for _, bad := range []*datapb.Binlog{{LogPath: path, EntriesNum: 3, UpdateKeys: 4}, {LogPath: path, EntriesNum: 2, UpdateKeys: 5}} {
				require.ErrorContains(t, ReadMutationDelta(t.Context(), bad, l, schema, cfg, nil, func(MutationDelta) error { return nil }), "expected")
			}
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(d MutationDelta) error { got = append(got, d.Rows...); return nil })
			require.NoError(t, err)
			require.Len(t, got, 2)
			require.Equal(t, rows[0].TimeTick, got[0].TimeTick)
			require.True(t, proto.Equal(keys, got[0].PrimaryKeys))
			require.True(t, proto.Equal(scalar, got[0].Assignments[0]))
			require.True(t, proto.Equal(array, got[0].Assignments[1]))
			require.True(t, got[1].Assignments[0].GetLiteral().GetSetNull())
			ctx, cancel := context.WithCancel(t.Context())
			err = ReadMutationDelta(ctx, meta, l, schema, cfg, nil, func(MutationDelta) error { cancel(); return nil })
			require.ErrorIs(t, err, context.Canceled)
			schema.Fields = nil
			called := false
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { called = true; return nil })
			require.NoError(t, err)
			require.False(t, called)
			for _, tc := range []struct {
				from, to uint64
				invalid  bool
			}{
				{100, math.MaxUint64, false}, {101, 0, true}, {0, math.MaxUint64 - 1, true}, {100, 99, true}, {0, 0, false},
			} {
				meta.TimestampFrom, meta.TimestampTo = tc.from, tc.to
				err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { t.Fatal("dropped row was delivered"); return nil })
				if tc.invalid {
					require.ErrorIs(t, err, merr.ErrDataIntegrity)
					require.ErrorContains(t, err, "timestamp")
				} else {
					require.NoError(t, err)
				}
			}
			meta.TimestampFrom, meta.TimestampTo = 0, 0
			schema.Properties[0].Value = "101"
			err = ReadMutationDelta(t.Context(), meta, l, schema, cfg, nil, func(MutationDelta) error { return nil })
			require.ErrorIs(t, err, merr.ErrCollectionSchemaVersionNotReady)
			err = ReadMutationDelta(t.Context(), &datapb.Binlog{LogPath: path + "missing"}, l, schema, cfg, nil, func(MutationDelta) error { return nil })
			require.Error(t, err)
		})
	}
}

func TestL0EmptyUpdateEOF(t *testing.T) {
	l := deltacodec.Layout{
		CollectionID: 1,
		PartitionID:  1,
		VChannel:     "p_1v0",
		PKType:       schemapb.DataType_Int64,
		Fields:       []deltacodec.Field{{ID: 101, Type: schemapb.DataType_Int64}},
	}
	stored, err := l.Schema()
	require.NoError(t, err)
	md := arrow.MetadataFrom(map[string]string{"delta_format_version": "1"})
	stored = arrow.NewSchema(stored.Fields(), &md)
	task := &schemapb.CollectionSchema{Fields: []*schemapb.FieldSchema{{FieldID: 101, DataType: schemapb.DataType_Int64}}}
	defer mockey.Mock(packed.NewPackedReader).Return(&packed.PackedReader{}, nil).Build().UnPatch()
	defer mockey.Mock((*packed.PackedReader).Schema).Return(stored).Build().UnPatch()
	err = ReadMutationDelta(t.Context(), &datapb.Binlog{LogPath: "empty", EntriesNum: 1, UpdateKeys: 2}, l, task, &indexpb.StorageConfig{}, nil, func(MutationDelta) error { t.Fatal("unexpected batch"); return nil })
	require.ErrorIs(t, err, merr.ErrDataIntegrity)
	require.ErrorContains(t, err, "0 rows and 0 keys")
}

func TestReadMutationDeltaInvalidInput(t *testing.T) {
	ctx := t.Context()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	scope := deltacodec.Layout{CollectionID: 1, PartitionID: 1, VChannel: "p_1v0", PKType: schemapb.DataType_Int64}
	file := &datapb.Binlog{LogPath: "unopened"}
	cfg := &indexpb.StorageConfig{StorageType: "local", RootPath: t.TempDir()}
	visit := func(MutationDelta) error {
		t.Fatal("unexpected batch")
		return nil
	}
	require.ErrorIs(t, VisitMutationDelta(canceled, file, scope, nil, cfg, nil, 1024, visit), context.Canceled)
	require.ErrorContains(t, VisitMutationDelta(ctx, file, scope, nil, cfg, nil, 1024, visit), "requires task schema")
	scope.PartitionID = 0
	require.ErrorIs(t, VisitMutationDelta(ctx, file, scope, nil, cfg, nil, 1024, visit), merr.ErrDataIntegrity)
}
