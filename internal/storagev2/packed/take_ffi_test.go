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

package packed

import (
	"math"
	"path"
	"testing"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestFFITakeReader(t *testing.T) {
	paramtable.Init()
	pt := paramtable.Get()
	pt.Save(pt.CommonCfg.StorageType.Key, "local")
	dir := t.TempDir()
	pt.Save(pt.LocalStorageCfg.Path.Key, dir)
	t.Cleanup(func() {
		pt.Reset(pt.CommonCfg.StorageType.Key)
		pt.Reset(pt.LocalStorageCfg.Path.Key)
	})

	const (
		numRows = 500
		dim     = 16
	)

	schema := arrow.NewSchema([]arrow.Field{
		{
			Name:     "100",
			Type:     arrow.PrimitiveTypes.Int64,
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"100"}),
		},
		{
			Name:     "101",
			Type:     &arrow.FixedSizeBinaryType{ByteWidth: dim * 4},
			Nullable: false,
			Metadata: arrow.NewMetadata([]string{ArrowFieldIdMetadataKey}, []string{"101"}),
		},
	}, nil)

	b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
	defer b.Release()
	pkB := b.Field(0).(*array.Int64Builder)
	vecB := b.Field(1).(*array.FixedSizeBinaryBuilder)
	expectedVecs := make([][]byte, numRows)
	for i := 0; i < numRows; i++ {
		pkB.Append(int64(1000 + i))
		vb := make([]byte, dim*4)
		for d := 0; d < dim; d++ {
			common.Endian.PutUint32(vb[d*4:], math.Float32bits(float32(i*dim+d)))
		}
		expectedVecs[i] = vb
		vecB.Append(vb)
	}
	rec := b.NewRecord()
	defer rec.Release()

	basePath := path.Join(dir, "ffi_take_test/1")
	storageConfig := &indexpb.StorageConfig{
		RootPath:    dir,
		StorageType: "local",
	}
	columnGroups := []storagecommon.ColumnGroup{
		{Columns: []int{0}, GroupID: storagecommon.DefaultShortColumnGroupID},
		{Columns: []int{1}, GroupID: 1},
	}

	pw, err := NewFFIPackedWriter(basePath, schema, columnGroups, storageConfig, nil)
	require.NoError(t, err)
	require.NoError(t, pw.WriteRecordBatch(rec))
	out, err := pw.Close()
	require.NoError(t, err)
	defer out.Destroy()

	manifest, err := CommitManifestUpdates(MarshalManifestPath(basePath, 0), storageConfig,
		&ManifestUpdates{NewFiles: out})
	require.NoError(t, err)

	// Project only vector column "101" and take sparse indices.
	vecOnlySchema := arrow.NewSchema([]arrow.Field{schema.Field(1)}, nil)
	tr, err := NewFFITakeReader(manifest, vecOnlySchema, []string{"101"}, storageConfig, ExternalSpecContext{})
	require.NoError(t, err)
	defer tr.Close()

	indices := []int64{0, 7, 42, 199, 499}
	recs, err := tr.Take(indices, 2)
	require.NoError(t, err)

	gotPos := 0
	for _, r := range recs {
		require.Equal(t, int64(1), r.NumCols())
		col := r.Column(0).(*array.FixedSizeBinary)
		for row := 0; row < int(r.NumRows()); row++ {
			idx := indices[gotPos]
			require.Equal(t, expectedVecs[idx], col.Value(row))
			gotPos++
		}
		r.Release()
	}
	require.Equal(t, len(indices), gotPos)
}
