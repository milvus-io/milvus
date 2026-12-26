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

package lance

import (
	"context"
	"io"
	"math"
	"strings"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/cockroachdb/errors"
	"github.com/samber/lo"
	"go.uber.org/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/externalspec/specutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// NumRowsAndBytes estimates the row size from the first sampleBytes of decoded
// data, or from the first fragments with sampleRows rows when they hold less. The
// rows are thrown away, so it does not read a whole buffer, and it does not open
// the other fragments, which milvus-storage opens one after another.
const (
	sampleBytes = 1 << 20
	sampleRows  = 1024
)

// reader imports a range of the rows of one fixed version of a Lance dataset. It
// reads them through milvus-storage's lance-table format, which opens the pinned
// version, skips deleted rows and streams record batches; no data is staged in a
// temporary file.
type reader struct {
	ctx         context.Context
	schema      *schemapb.CollectionSchema
	datasetPath string
	bufferSize  int
	fields      []*schemapb.FieldSchema // Milvus fields read from Lance columns of the same name

	// inner is nil when the range has no row.
	inner *packed.FFIPackedReader
	// totalRows is the number of rows in the range.
	totalRows int64
	// openedRows is how many of these rows inner reads, and readRows how many it has
	// returned.
	openedRows, readRows int64
	// pending is a batch Size already read; the next Read returns it.
	pending  *storage.InsertData
	fileSize *atomic.Int64
}

// NewReader reads the rows of source, which Split assigned to one import file of
// a dataset at version.
//
// Without an external source the dataset is in Milvus's storage, which
// storageConfig describes. With one, the dataset is a key in that external
// bucket, whose ChunkManager is cm, and is read with its credentials. The explore
// manifest is always in Milvus's storage.
func NewReader(
	ctx context.Context,
	cm storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	version uint64,
	source *internalpb.LanceImportSource,
	bufferSize int,
	storageConfig *indexpb.StorageConfig,
	external *ExternalSource,
) (*reader, error) {
	return newReader(ctx, cm, schema, version, source, bufferSize, storageConfig, external, false)
}

// newReader opens only the first fragments of the range when sample is set.
func newReader(
	ctx context.Context,
	cm storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	version uint64,
	source *internalpb.LanceImportSource,
	bufferSize int,
	storageConfig *indexpb.StorageConfig,
	external *ExternalSource,
	sample bool,
) (*reader, error) {
	if err := checkSchema(schema); err != nil {
		return nil, err
	}
	if source == nil {
		return nil, merr.WrapErrServiceInternalMsg("the lance dataset was not split before it is read")
	}
	extfs, err := externalSpecContext(external, source.GetDatasetPath(), version)
	if err != nil {
		return nil, err
	}
	rows := packed.RowRange{Begin: source.GetRowBegin(), End: source.GetRowEnd()}
	fragments, err := packed.ReadLanceFragments(source.GetExploreManifestPath(), rows, version, storageConfig)
	if err != nil {
		return nil, err
	}

	r := &reader{
		ctx:         ctx,
		schema:      schema,
		datasetPath: source.GetDatasetPath(),
		bufferSize:  bufferSize,
		totalRows:   rows.End - rows.Begin,
		fileSize:    atomic.NewInt64(0),
	}
	if len(fragments) == 0 {
		return r, nil
	}
	// The source may have stopped answering since the split. Milvus's own storage has
	// just answered with the manifest.
	if external != nil {
		if err := checkDataset(ctx, cm, source.GetDatasetPath()); err != nil {
			return nil, err
		}
	}
	// The collection schema decides what to read; the dataset only tells which
	// of those columns it has. Every fragment of a version has the version's
	// schema, so any fragment answers for the dataset.
	provided, err := packed.FindFragmentColumns(ctx, columnNames(schema.GetFields()), specutil.FormatLanceTable, fragments[0], storageConfig, extfs)
	if err != nil {
		return nil, openErr(err)
	}
	r.fields = lo.Filter(schema.GetFields(), func(field *schemapb.FieldSchema, _ int) bool {
		return provided.Contain(field.GetName())
	})
	if len(r.fields) == 0 {
		return nil, merr.WrapErrImportFailedMsg("lance dataset has no column of the collection")
	}
	if sample {
		fragments = sampleFragments(fragments)
	}
	for _, fragment := range fragments {
		r.openedRows += fragment.RowCount
	}
	columns := columnNames(r.fields)
	// A nil Arrow schema makes milvus-storage return Lance's native column types.
	r.inner, err = packed.NewFFIPackedReaderWithFragments(
		columns,
		specutil.FormatLanceTable,
		fragments,
		nil,
		columns,
		int64(bufferSize),
		storageConfig,
		nil,
		extfs,
	)
	if err != nil {
		return nil, openErr(err)
	}
	if err := checkColumns(schema, r.inner.Schema()); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// sampleFragments returns the first fragments that have sampleRows rows together.
func sampleFragments(fragments []packed.Fragment) []packed.Fragment {
	rows := int64(0)
	for i, fragment := range fragments {
		rows += fragment.RowCount
		if rows >= sampleRows {
			return fragments[:i+1]
		}
	}
	return fragments
}

// NumRowsAndBytes returns the row count of source and its estimated decoded size
// without scanning it: the row count comes from the split, the size from one
// sampled batch (see Size). Import preimport uses it the way it uses parquet's
// footer.
func NumRowsAndBytes(
	ctx context.Context,
	cm storage.ChunkManager,
	schema *schemapb.CollectionSchema,
	version uint64,
	source *internalpb.LanceImportSource,
	storageConfig *indexpb.StorageConfig,
	external *ExternalSource,
) (int64, int64, error) {
	r, err := newReader(ctx, cm, schema, version, source, sampleBytes, storageConfig, external, true)
	if err != nil {
		return 0, 0, err
	}
	defer r.Close()
	size, err := r.Size()
	return r.totalRows, size, err
}

// checkSchema rejects a collection that no Lance dataset can be imported into,
// before the storage is touched.
func checkSchema(schema *schemapb.CollectionSchema) error {
	if schema == nil {
		return merr.WrapErrServiceInternalMsg("lance import: collection schema is nil")
	}
	if len(schema.GetStructArrayFields()) > 0 {
		return merr.WrapErrImportFailedMsg("lance import does not support struct array fields yet")
	}
	return nil
}

func columnNames(fields []*schemapb.FieldSchema) []string {
	names := make([]string, 0, len(fields))
	for _, field := range fields {
		names = append(names, field.GetName())
	}
	return names
}

// openErr makes the error of a dataset that milvus-storage cannot open final for
// import V3, unless it is marked transient. V3 repeats a task without a limit when
// it does not know the cause of a native error, and such a dataset would keep the
// job waiting for ever.
func openErr(err error) error {
	if errors.Is(err, merr.ErrSegcore) {
		return merr.WrapErrStorage(err, "failed to open the lance dataset")
	}
	return err
}

// storageFailures are the names of errors of milvus-storage (ExtendStatusCode) that mean
// the storage failed during a read. The first stands for all it counts as transient, such
// as StorageTransientThrottling. The second is what it makes of a lost or refused
// connection and of an HTTP 500, which can pass as well.
var storageFailures = []string{"StorageTransient", "AwsErrorNonRetryable"}

// readErr lets import V3 run the task again when the storage failed during a read. The
// Arrow C interface passes on only an errno and the text of the error, so the text has to
// tell. When the outage lasts, the next run meets it before it opens the dataset, where
// the class of the error is known. Any other error, such as one of damaged data, fails the
// job.
func readErr(err error) error {
	if lo.SomeBy(storageFailures, func(name string) bool { return strings.Contains(err.Error(), name) }) {
		return merr.Mark(err, packed.ErrLoonTransient)
	}
	return err
}

// Read returns the next rows, about bufferSize bytes, or io.EOF when every
// row of the range has been read.
func (r *reader) Read() (*storage.InsertData, error) {
	if r.pending != nil {
		data := r.pending
		r.pending = nil
		return data, nil
	}
	return r.read()
}

func (r *reader) read() (*storage.InsertData, error) {
	if r.inner == nil {
		return nil, io.EOF
	}
	insertData, err := storage.NewInsertDataBuilder(r.schema).WithFunctionOutputFields().WithMemoryTracking().Build()
	if err != nil {
		return nil, err
	}
	rows := 0
	for {
		if err := r.ctx.Err(); err != nil {
			return nil, err
		}
		rec, err := r.inner.ReadNext()
		if errors.Is(err, io.EOF) {
			if r.readRows != r.openedRows {
				return nil, merr.WrapErrImportFailedMsg("read %d rows of lance dataset %s instead of %d: it must not change during an import",
					r.readRows, r.datasetPath, r.openedRows)
			}
			break
		}
		if err != nil {
			return nil, readErr(err)
		}
		// rec is owned by the stream and released on the next ReadNext, so
		// appendRecord copies every value out of it.
		if err := appendRecord(insertData, r.schema, r.fields, rec); err != nil {
			return nil, err
		}
		rows += int(rec.NumRows())
		r.readRows += rec.NumRows()
		// As in the other readers, the batch also counts the function outputs
		// Milvus generates from it after the read, such as embeddings.
		if common.ReadBatchFull(r.schema, insertData, r.bufferSize) {
			break
		}
	}
	if rows == 0 {
		return nil, io.EOF
	}
	common.RemoveUnpopulatedFunctionOutputFields(r.schema, insertData)
	return insertData, nil
}

// Size estimates the decoded size of the range: its row count times the average
// row size of the first batch. Preimport checks maxImportFileSizeInGB against it.
// The files under the dataset directory cannot answer this, because Lance keeps
// the files of every version there. Size reads that batch ahead, and the next Read
// returns it, so no row is read twice.
func (r *reader) Size() (int64, error) {
	if size := r.fileSize.Load(); size != 0 {
		return size, nil
	}
	if r.totalRows == 0 {
		return 0, nil
	}
	if r.pending == nil {
		data, err := r.read()
		if errors.Is(err, io.EOF) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		r.pending = data
	}
	rows := r.pending.GetRowNum()
	if rows == 0 {
		return 0, nil
	}
	avgRowSize := float64(r.pending.GetMemorySize()) / float64(rows)
	size := int64(math.Ceil(avgRowSize * float64(r.totalRows)))
	r.fileSize.Store(size)
	return size, nil
}

func (r *reader) Close() {
	if r.inner == nil {
		return
	}
	if err := r.inner.Close(); err != nil {
		mlog.Warn(r.ctx, "close lance reader failed", mlog.String("path", r.datasetPath), mlog.Err(err))
	}
	r.inner = nil
}

// columnIndex finds the Lance column of field in rec.
func columnIndex(rec arrow.Record, field *schemapb.FieldSchema) (int, error) {
	indices := rec.Schema().FieldIndices(field.GetName())
	if len(indices) != 1 {
		return 0, merr.WrapErrImportFailedMsg(
			"lance dataset must have exactly one column named '%s', found %d", field.GetName(), len(indices))
	}
	return indices[0], nil
}
