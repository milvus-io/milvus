package storage

import (
	"context"
	"io"
	"path"
	"strconv"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/apache/arrow/go/v17/arrow/memory/mallocator"
	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const ImportFragmentFormatParquet = "parquet"

// ImportFragmentReaderSpec is the storage-layer description of one immutable
// Import V3 fragment.  The Import proto is deliberately not referenced here:
// DataNode validates the wire FragmentRef and then passes only the fields the
// packed reader needs.
type ImportFragmentReaderSpec struct {
	Path         string
	Rows         int64
	LogicalBytes int64
}

// importFragmentRecordReader adds the Import contract that the packed FFI
// reader itself cannot check: cancellation and an exact logical row count.
// Sort-order validation remains in storage.MergeSort, at the point where the
// keys are already decoded and compared.
type importFragmentRecordReader struct {
	ctx          context.Context
	reader       RecordReader
	expectedRows int64
	readRows     int64
	finished     bool
}

var _ RecordReader = (*importFragmentRecordReader)(nil)

func (r *importFragmentRecordReader) Next() (Record, error) {
	if err := r.ctx.Err(); err != nil {
		return nil, err
	}
	if r.finished {
		return nil, io.EOF
	}
	rec, err := r.reader.Next()
	if err == io.EOF {
		r.finished = true
		if r.readRows != r.expectedRows {
			return nil, merr.WrapErrDataIntegrityMsg(
				"import fragment row count mismatch: expected=%d actual=%d", r.expectedRows, r.readRows)
		}
		return nil, io.EOF
	}
	if err != nil {
		return nil, err
	}
	if rec == nil {
		return nil, merr.WrapErrDataIntegrityMsg("import fragment reader returned a nil record without EOF")
	}
	r.readRows += int64(rec.Len())
	if r.readRows > r.expectedRows {
		return nil, merr.WrapErrDataIntegrityMsg(
			"import fragment row count exceeds manifest: expected=%d actual=%d", r.expectedRows, r.readRows)
	}
	return rec, nil
}

func (r *importFragmentRecordReader) Close() error {
	if r == nil || r.reader == nil {
		return nil
	}
	return r.reader.Close()
}

type RecordReader interface {
	// Next returns a record borrowed from the reader and valid until the next
	// Next or Close. Callers retaining it longer must Retain and Release it.
	Next() (Record, error)
	Close() error
}

// RecordIterator overlaps processing a record with one call to Next.
// The caller owns the reader and must release the iterator before closing it.
type RecordIterator struct {
	reader  RecordReader
	current Record
	pending *conc.Future[Record]
}

func NewRecordIterator(reader RecordReader) *RecordIterator {
	return &RecordIterator{reader: reader, pending: conc.Go(reader.Next)}
}

// Next borrows the current record until the next advance or Release.
// Only the consumer starts another read, even if the pending read finishes early.
func (it *RecordIterator) Next() (Record, error) {
	if it.pending == nil {
		return nil, io.EOF
	}
	rec, err := it.advance()
	if err != nil {
		return nil, err
	}
	rec.Retain()
	it.current = rec
	it.pending = conc.Go(it.reader.Next)
	return rec, nil
}

func (it *RecordIterator) advance() (Record, error) {
	rec, err := it.pending.Await()
	it.pending = nil
	if it.current != nil {
		it.current.Release()
		it.current = nil
	}
	return rec, err
}

func (it *RecordIterator) Release() {
	// An unconsumed result is still owned by the reader.
	if it.pending != nil {
		_, _ = it.advance()
	}
}

// NewInsertDataRecordReader materializes one normalized InsertData batch as a
// RecordReader. It is used by Import V3 to feed the existing storage.Sort
// implementation without introducing a second sorting path.
func NewInsertDataRecordReader(data *InsertData, schema *schemapb.CollectionSchema) (RecordReader, error) {
	if data == nil || schema == nil {
		return nil, merr.WrapErrServiceInternalMsg("insert data or schema is nil")
	}
	if data.GetRowNum() == 0 {
		return &IterativeRecordReader{iterate: func() (RecordReader, error) { return nil, io.EOF }}, nil
	}
	record, err := NewSelectedRecord(data, schema, nil, false)
	if err != nil {
		return nil, err
	}
	return NewSingleRecordReader(record), nil
}

// NewSelectedRecord gathers source rows directly into independently owned
// Arrow buffers. A nil selection includes all rows in their original order.
func NewSelectedRecord(data *InsertData, schema *schemapb.CollectionSchema, rows []int, fieldIDs bool) (Record, error) {
	arrowSchema, err := ConvertToArrowSchema(schema, fieldIDs)
	if err != nil {
		return nil, err
	}
	builder := array.NewRecordBuilder(mallocator.NewMallocator(), arrowSchema)
	defer builder.Release()
	if err := buildRecord(builder, data, schema, rows); err != nil {
		return nil, err
	}
	field2Col := make(map[FieldID]int)
	for i, field := range typeutil.GetAllFieldSchemas(schema) {
		field2Col[field.GetFieldID()] = i
	}
	return NewSimpleArrowRecord(builder.NewRecord(), field2Col), nil
}

// NewSingleRecordReader takes ownership of record until EOF or Close.
func NewSingleRecordReader(record Record) RecordReader {
	return &singleRecordReader{record: record}
}

type singleRecordReader struct {
	record Record
	read   bool
}

func (r *singleRecordReader) Next() (Record, error) {
	if r.read || r.record == nil {
		// Next invalidates the previous record. A sorter that retained it can
		// now release the input as soon as the reordered columns are ready.
		_ = r.Close()
		return nil, io.EOF
	}
	r.read = true
	return r.record, nil
}

func (r *singleRecordReader) Close() error {
	if r.record != nil {
		r.record.Release()
		r.record = nil
	}
	return nil
}

type packedRecordReader struct {
	reader    *packed.PackedReader
	field2Col map[FieldID]int
}

var _ RecordReader = (*packedRecordReader)(nil)

type ffiPackedRecordReader struct {
	reader    *packed.FFIPackedReader
	field2Col map[FieldID]int
}

var _ RecordReader = (*ffiPackedRecordReader)(nil)

func (pr *packedRecordReader) Next() (Record, error) {
	rec, err := pr.reader.ReadNext()
	if err != nil {
		return nil, err
	}
	return NewSimpleArrowRecord(rec, pr.field2Col), nil
}

func (pr *packedRecordReader) Close() error {
	if pr == nil || pr.reader == nil {
		return nil
	}
	return pr.reader.Close()
}

func (pr *ffiPackedRecordReader) Next() (Record, error) {
	rec, err := pr.reader.ReadNext()
	if err != nil {
		return nil, err
	}
	return NewSimpleArrowRecord(rec, pr.field2Col), nil
}

func (pr *ffiPackedRecordReader) Close() error {
	if pr == nil || pr.reader == nil {
		return nil
	}
	return pr.reader.Close()
}

func newPackedRecordReader(
	paths []string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	externalReader packed.ExternalReaderContext,
	opts ...packed.ReaderOption,
) (*packedRecordReader, error) {
	arrowSchema, err := ConvertToArrowSchema(schema, true)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "convert collection schema [%s] to arrow schema", schema.Name)
	}
	field2Col := make(map[FieldID]int)
	allFields := typeutil.GetAllFieldSchemas(schema)
	for i, field := range allFields {
		field2Col[field.FieldID] = i
	}
	reader, err := packed.NewPackedReaderWithExtfs(paths, arrowSchema, bufferSize, storageConfig, storagePluginContext, externalReader, opts...)
	if err != nil {
		return nil, err
	}
	return &packedRecordReader{
		reader:    reader,
		field2Col: field2Col,
	}, nil
}

func newFFIPackedRecordReaderFromFragments(
	fragments []packed.Fragment,
	format string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	externalReader packed.ExternalReaderContext,
) (*ffiPackedRecordReader, error) {
	arrowSchema, err := ConvertToArrowSchema(schema, true)
	if err != nil {
		return nil, merr.WrapErrParameterInvalid("convert collection schema [%s] to arrow schema error: %s", schema.Name, err.Error())
	}
	field2Col := make(map[FieldID]int)
	allFields := typeutil.GetAllFieldSchemas(schema)
	columns := make([]string, 0, len(allFields))
	for i, field := range allFields {
		field2Col[field.FieldID] = i
		columns = append(columns, strconv.FormatInt(field.FieldID, 10))
	}
	reader, err := packed.NewFFIPackedReaderWithFragments(
		columns,
		format,
		fragments,
		arrowSchema,
		columns,
		bufferSize,
		storageConfig,
		storagePluginContext,
		externalReader,
	)
	if err != nil {
		return nil, err
	}
	return &ffiPackedRecordReader{
		reader:    reader,
		field2Col: field2Col,
	}, nil
}

// NewImportFragmentRecordReader opens exactly one immutable packed fragment.
// It performs only cheap descriptor validation before opening the object.
func NewImportFragmentRecordReader(
	ctx context.Context,
	spec ImportFragmentReaderSpec,
	schema *schemapb.CollectionSchema,
	option ...RwOption,
) (RecordReader, error) {
	if ctx == nil {
		return nil, merr.WrapErrImportSysFailedMsg("import fragment reader context is nil")
	}
	if spec.Path == "" {
		return nil, merr.WrapErrImportSysFailedMsg("import fragment path is empty")
	}
	if spec.Rows <= 0 {
		return nil, merr.WrapErrImportSysFailedMsg("invalid import fragment rows=%d", spec.Rows)
	}
	if schema == nil {
		return nil, merr.WrapErrImportSysFailedMsg("import fragment schema is nil")
	}

	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	// Import V3 fragments are always produced by the packed writer.  The
	// storage version controls the final segment writer, not this temporary
	// object reader, so validate only the fields needed by the FFI reader.
	if rwOptions.storageConfig == nil {
		return nil, merr.WrapErrImportSysFailedMsg("storage config is nil for import fragment reader")
	}

	reader, err := newFFIPackedRecordReaderFromFragments(
		[]packed.Fragment{{
			FilePath: spec.Path,
			StartRow: 0,
			EndRow:   spec.Rows,
			RowCount: spec.Rows,
		}},
		ImportFragmentFormatParquet,
		schema,
		rwOptions.bufferSize,
		rwOptions.storageConfig,
		rwOptions.pluginContext,
		rwOptions.externalReader,
	)
	if err != nil {
		return nil, err
	}
	return &importFragmentRecordReader{
		ctx:          ctx,
		reader:       reader,
		expectedRows: spec.Rows,
	}, nil
}

func NewRecordReaderFromManifest(manifest string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	option ...RwOption,
) (RecordReader, error) {
	return NewManifestReader(manifest, schema, bufferSize, storageConfig, storagePluginContext, option...)
}

var _ RecordReader = (*IterativeRecordReader)(nil)

type IterativeRecordReader struct {
	cur     RecordReader
	iterate func() (RecordReader, error)
}

// Close implements RecordReader.
func (ir *IterativeRecordReader) Close() error {
	if ir.cur != nil {
		return ir.cur.Close()
	}
	return nil
}

func (ir *IterativeRecordReader) Next() (rec Record, err error) {
	defer func() {
		if x := recover(); x != nil {
			rec, err = nil, merr.WrapErrServiceInternalMsg("internal error recovered: %v", x)
		}
	}()
	if ir.cur == nil {
		r, err := ir.iterate()
		if err != nil {
			return nil, err
		}
		ir.cur = r
	}
	rec, err = ir.cur.Next()
	if err == io.EOF {
		closeErr := ir.cur.Close()
		if closeErr != nil {
			return nil, closeErr
		}
		// Clear cur before iterating: iterate() returns a typed-nil reader
		// (e.g. a nil *packedRecordReader boxed into the RecordReader
		// interface) together with an error when opening the next chunk
		// fails, e.g. a binlog object is missing in object storage. Assigning
		// that to ir.cur would leave a non-nil interface holding a nil pointer,
		// and the deferred Close() would then dereference it and panic. Only
		// publish the reader once iterate() succeeds.
		ir.cur = nil
		next, iterErr := ir.iterate()
		if iterErr != nil {
			return nil, iterErr
		}
		ir.cur = next
		rec, err = ir.cur.Next()
	}
	return rec, err
}

// newPackedChunksRecordReader reads the packed chunks at paths in order. Callers
// that opted into WithParallelChunkRead get several chunks read at once;
// everyone else gets the serial reader, unchanged.
func newPackedChunksRecordReader(
	ctx context.Context,
	paths [][]string,
	schema *schemapb.CollectionSchema,
	options *rwOptions,
	storagePluginContext *indexcgopb.StoragePluginContext,
) RecordReader {
	concurrency := options.chunkReadConcurrency
	if concurrency <= 1 {
		return newIterativePackedRecordReader(paths, schema, options.bufferSize, options.storageConfig, storagePluginContext, options.externalReader)
	}
	workers := max(1, min(len(paths), concurrency))
	bufferSize := max(int64(1), options.bufferSize/int64(workers))
	return newParallelChunkRecordReader(ctx, len(paths), concurrency, func(chunk int) (RecordReader, error) {
		reader, err := newPackedRecordReader(paths[chunk], schema, bufferSize, options.storageConfig,
			storagePluginContext, options.externalReader, packed.WithEagerPrebuffer())
		if err != nil {
			return nil, err
		}
		return reader, nil
	})
}

func newIterativePackedRecordReader(
	paths [][]string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	externalReader packed.ExternalReaderContext,
) *IterativeRecordReader {
	chunk := 0
	return &IterativeRecordReader{
		iterate: func() (RecordReader, error) {
			if chunk >= len(paths) {
				return nil, io.EOF
			}
			currentPaths := paths[chunk]
			chunk++
			return newPackedRecordReader(currentPaths, schema, bufferSize, storageConfig, storagePluginContext, externalReader)
		},
	}
}

type ManifestReader struct {
	fieldBinlogs []*datapb.FieldBinlog
	manifest     string
	reader       manifestArrowReader

	bufferSize           int64
	arrowSchema          *arrow.Schema
	schema               *schemapb.CollectionSchema
	schemaHelper         *typeutil.SchemaHelper
	field2Col            map[FieldID]int
	storageConfig        *indexpb.StorageConfig
	storagePluginContext *indexcgopb.StoragePluginContext
	externalSpecContext  packed.ExternalSpecContext
	textColumnConfigs    []packed.TextColumnConfig

	neededColumns     []string
	resolveTextLob    bool
	milvusTableSource bool
}

type manifestArrowReader interface {
	ReadNext() (arrow.Record, error)
	Close() error
}

// NewManifestReaderFromBinlogs creates a ManifestReader from binlogs
func NewManifestReaderFromBinlogs(fieldBinlogs []*datapb.FieldBinlog,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
) (*ManifestReader, error) {
	arrowSchema, err := ConvertToArrowSchema(schema, false)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "convert collection schema [%s] to arrow schema", schema.Name)
	}
	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return nil, err
	}
	field2Col := make(map[FieldID]int)
	allFields := typeutil.GetAllFieldSchemas(schema)
	neededColumns := make([]string, 0, len(allFields))
	for i, field := range allFields {
		field2Col[field.FieldID] = i
		neededColumns = append(neededColumns, field.Name)
	}
	prr := &ManifestReader{
		fieldBinlogs:         fieldBinlogs,
		bufferSize:           bufferSize,
		arrowSchema:          arrowSchema,
		schema:               schema,
		schemaHelper:         schemaHelper,
		field2Col:            field2Col,
		storageConfig:        storageConfig,
		storagePluginContext: storagePluginContext,

		neededColumns: neededColumns,
	}

	err = prr.init()
	if err != nil {
		return nil, err
	}

	return prr, nil
}

func NewManifestReader(manifest string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	option ...RwOption,
) (*ManifestReader, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}

	return NewManifestReaderWithExtfs(
		manifest,
		schema,
		bufferSize,
		storageConfig,
		storagePluginContext,
		rwOptions.externalReader,
		option...,
	)
}

// NewManifestReaderWithExtfs opens a manifest with external filesystem
// properties injected for source manifests referenced by external collections.
func NewManifestReaderWithExtfs(
	manifest string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	extfs packed.ExternalSpecContext,
	option ...RwOption,
) (*ManifestReader, error) {
	return newManifestReader(manifest, schema, bufferSize, storageConfig, storagePluginContext, extfs, nil, option...)
}

// NewTextDecodedManifestReader opens a manifest through milvus-storage's
// SegmentReader so TEXT reference columns are resolved through source-specific
// LOB paths and returned as logical UTF8 strings.
func NewTextDecodedManifestReader(
	manifest string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	textColumnConfigs []packed.TextColumnConfig,
) (*ManifestReader, error) {
	return newManifestReader(manifest, schema, bufferSize, storageConfig, nil, packed.ExternalSpecContext{}, textColumnConfigs)
}

func newManifestReader(
	manifest string,
	schema *schemapb.CollectionSchema,
	bufferSize int64,
	storageConfig *indexpb.StorageConfig,
	storagePluginContext *indexcgopb.StoragePluginContext,
	extfs packed.ExternalSpecContext,
	textColumnConfigs []packed.TextColumnConfig,
	option ...RwOption,
) (*ManifestReader, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	// milvus-storage SegmentReader resolves TEXT LOB values, but its current C
	// API has no key-retriever plugin context. Reject this exact combination so
	// the caller never silently drops a source key. CMEK sources without
	// TEXT/LOB stay on PackedReader, which accepts storagePluginContext below.
	if rwOptions.resolveTextLob && storagePluginContext != nil {
		return nil, merr.WrapErrOperationNotSupportedMsg(
			"CMEK-protected StorageV3 import does not support TEXT/LOB fields",
		)
	}
	columnResolver := typeutil.NewStorageColumnResolver(schema, typeutil.WithStorageColumnExternalSpec(extfs.Spec))
	arrowSchema, err := ConvertToArrowSchemaWithNameResolver(
		schema,
		true,
		columnResolver.ManifestStoredColumnName,
	)
	if err != nil {
		return nil, merr.WrapErrSerializationFailed(err, "convert collection schema [%s] to arrow schema", schema.Name)
	}

	// The packed reader consumes internal TEXT columns as physical binary LOB
	// references. SegmentReader is the logical reader and requires UTF8 TEXT so
	// it can resolve those references before returning Arrow records. External
	// source coercion remains in the external-source normalization path.
	if len(textColumnConfigs) == 0 && !rwOptions.resolveTextLob &&
		(!typeutil.IsExternalCollection(schema) || columnResolver.IsMilvusTable()) {
		arrowSchema = overrideTextFieldsToBinaryByFields(
			columnResolver.ManifestStoredFields(),
			arrowSchema,
		)
	}

	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	if err != nil {
		return nil, err
	}
	field2Col := make(map[FieldID]int)
	allFields := typeutil.GetAllFieldSchemas(schema)
	neededColumns := make([]string, 0, len(allFields))
	for _, field := range allFields {
		columnName, ok := columnResolver.ManifestStoredColumnName(field)
		if !ok {
			continue
		}
		field2Col[field.FieldID] = len(neededColumns)
		neededColumns = append(neededColumns, columnName)
	}
	prr := &ManifestReader{
		manifest:             manifest,
		bufferSize:           bufferSize,
		arrowSchema:          arrowSchema,
		schema:               schema,
		schemaHelper:         schemaHelper,
		field2Col:            field2Col,
		storageConfig:        storageConfig,
		storagePluginContext: storagePluginContext,
		externalSpecContext:  extfs,
		textColumnConfigs:    textColumnConfigs,

		neededColumns:     neededColumns,
		resolveTextLob:    rwOptions.resolveTextLob,
		milvusTableSource: rwOptions.milvusTableSource,
	}

	err = prr.init()
	if err != nil {
		return nil, err
	}

	return prr, nil
}

func (mr *ManifestReader) init() error {
	if mr.resolveTextLob {
		basePath, _, err := packed.UnmarshalManifestPath(mr.manifest)
		if err != nil {
			return merr.Wrap(err, "failed to parse manifest path for TEXT LOB resolution")
		}

		textColumns := make([]packed.TextColumnConfig, 0)
		for _, field := range typeutil.GetAllFieldSchemas(mr.schema) {
			if field.GetDataType() != schemapb.DataType_Text {
				continue
			}
			if _, ok := mr.field2Col[field.GetFieldID()]; !ok {
				continue
			}
			textColumns = append(textColumns, packed.TextColumnConfig{
				FieldID:     field.GetFieldID(),
				LobBasePath: path.Join(path.Dir(basePath), "lobs", strconv.FormatInt(field.GetFieldID(), 10)),
			})
		}

		// Share the upstream logical reader with compaction; only the source
		// LOB path derivation is specific to snapshot import.
		mr.textColumnConfigs = textColumns
	}
	if len(mr.textColumnConfigs) > 0 {
		reader, err := packed.NewFFISegmentReader(mr.manifest, mr.arrowSchema, mr.neededColumns,
			mr.bufferSize, mr.storageConfig, mr.textColumnConfigs)
		if err != nil {
			return err
		}
		mr.reader = reader
		return nil
	}
	newReader := packed.NewFFIPackedReader
	if mr.milvusTableSource {
		newReader = packed.NewMilvusTableSourceFFIPackedReader
	}
	reader, err := newReader(mr.manifest, mr.arrowSchema, mr.neededColumns,
		mr.bufferSize,
		mr.storageConfig,
		mr.storagePluginContext,
		mr.externalSpecContext,
	)
	if err != nil {
		return err
	}
	mr.reader = reader
	return nil
}

func (mr *ManifestReader) Next() (Record, error) {
	rec, err := mr.reader.ReadNext()
	if err != nil {
		return nil, err
	}
	return NewSimpleArrowRecord(rec, mr.field2Col), nil
}

func (mr *ManifestReader) Close() error {
	if mr.reader != nil {
		err := mr.reader.Close()
		mr.reader = nil
		return err
	}
	return nil
}

// ChunkedBlobsReader returns a chunk composed of blobs, or io.EOF if no more data
type ChunkedBlobsReader func() ([]*Blob, error)

type CompositeBinlogRecordReader struct {
	fields  map[FieldID]*schemapb.FieldSchema
	structs map[FieldID]*schemapb.StructArrayFieldSchema
	// stored is the set of field IDs the segment physically stores, including
	// fields that are no longer in the schema.
	stored  map[FieldID]struct{}
	index   map[FieldID]int16
	brs     []*BinlogReader
	rrs     []array.RecordReader
	current Record
}

var _ RecordReader = (*CompositeBinlogRecordReader)(nil)

func (crr *CompositeBinlogRecordReader) Next() (Record, error) {
	crr.releaseCurrent()

	recs := make([]arrow.Array, len(crr.fields))
	releaseRecsOnError := true
	defer func() {
		if releaseRecsOnError {
			for _, rec := range recs {
				if rec != nil {
					rec.Release()
				}
			}
		}
	}()
	nonExistingFields := make([]*schemapb.FieldSchema, 0)
	nRows := 0
	sawRecord, sawEOF := false, false
	for _, f := range crr.fields {
		idx := crr.index[f.FieldID]
		if crr.rrs[idx] != nil {
			if ok := crr.rrs[idx].Next(); !ok {
				if err := crr.rrs[idx].Err(); err != nil && !errors.Is(err, io.EOF) {
					return nil, merr.WrapErrDataIntegrity(err, "read V1 insert binlog field %d", f.FieldID)
				}
				sawEOF = true
				continue
			}
			sawRecord = true
			r := crr.rrs[idx].Record()
			recs[idx] = r.Column(0)
			recs[idx].Retain()
			if nRows == 0 {
				nRows = int(r.NumRows())
			}
			if nRows != int(r.NumRows()) {
				return nil, merr.WrapErrServiceInternalMsg("number of rows mismatch for field %d", f.FieldID)
			}
		} else {
			nonExistingFields = append(nonExistingFields, f)
		}
	}
	// Inspect every present reader before declaring EOF, so a
	// later reader's non-EOF error takes precedence regardless of map iteration.
	if sawEOF && sawRecord {
		return nil, merr.WrapErrDataIntegrityMsg("field readers reached EOF at different positions")
	}
	if sawEOF {
		return nil, io.EOF
	}
	for _, f := range nonExistingFields {
		var arr arrow.Array
		var err error
		if st := crr.structs[f.GetFieldID()]; st != nil {
			sibling := pickStructSibling(st, func(id int64) bool {
				idx, ok := crr.index[id]
				return ok && recs[idx] != nil
			})
			switch {
			case sibling != nil && f.GetElementNullable():
				arr, err = GenerateNullElementsArrayFromSibling(f, recs[crr.index[sibling.GetFieldID()]], sibling, nRows)
			case sibling == nil:
				err = checkStructProviderNotDropped(st, f, crr.stored)
			}
		}
		if arr == nil && err == nil {
			arr, err = GenerateEmptyArrayFromSchema(f, nRows)
		}
		if err != nil {
			return nil, err
		}
		recs[crr.index[f.FieldID]] = arr
	}
	releaseRecsOnError = false
	crr.current = &compositeRecord{
		index: crr.index,
		recs:  recs,
	}
	return crr.current, nil
}

func (crr *CompositeBinlogRecordReader) Close() error {
	crr.releaseCurrent()

	if crr.brs != nil {
		for _, er := range crr.brs {
			if er != nil {
				er.Close()
			}
		}
	}
	if crr.rrs != nil {
		for _, rr := range crr.rrs {
			if rr != nil {
				rr.Release()
			}
		}
	}
	return nil
}

func (crr *CompositeBinlogRecordReader) releaseCurrent() {
	if crr.current != nil {
		crr.current.Release()
		crr.current = nil
	}
}

// NewAbsentFieldFillRecordReader completes a partial record to full read-schema
// width the way V1's CompositeBinlogRecordReader does: every read-schema field NOT
// physically present (FieldID not in presentFields) is filled from its schema
// default or with nulls. An element-nullable struct child inherits a present
// sibling's row validity and element counts. Other absent fields retain the
// GenerateEmptyArrayFromSchema behavior. Present columns pass through from inner.
// This gives the packed StorageV3 manifest reader the same default-for-absent
// semantic the V1 binlog reader already applies, so it stops presenting declared
// defaults as NULL (issue #52771). presentFields is the physically-present field
// set -- self-sourced from the manifest, or supplied by a caller that already
// computed it (compaction via WithPresentFields). Returns inner unchanged when
// nothing is absent.
func NewAbsentFieldFillRecordReader(inner RecordReader, neededSchema *schemapb.CollectionSchema, presentFields map[FieldID]struct{}) RecordReader {
	fill := make([]*schemapb.FieldSchema, 0)
	structs := make(map[FieldID]*schemapb.StructArrayFieldSchema)
	for _, st := range neededSchema.GetStructArrayFields() {
		for _, child := range st.GetFields() {
			structs[child.GetFieldID()] = st
		}
	}
	for _, f := range typeutil.GetAllFieldSchemas(neededSchema) {
		if _, present := presentFields[f.GetFieldID()]; present {
			continue
		}
		fill = append(fill, f)
	}
	if len(fill) == 0 {
		return inner
	}
	return &absentFieldFillRecordReader{inner: inner, fill: fill, structs: structs, present: presentFields}
}

type absentFieldFillRecordReader struct {
	inner   RecordReader
	fill    []*schemapb.FieldSchema
	structs map[FieldID]*schemapb.StructArrayFieldSchema
	present map[FieldID]struct{}
	cur     *absentFilledRecord
}

var _ RecordReader = (*absentFieldFillRecordReader)(nil)

func (r *absentFieldFillRecordReader) Next() (Record, error) {
	r.releaseCur()
	base, err := r.inner.Next()
	if err != nil {
		return nil, err
	}
	computed := make(map[FieldID]arrow.Array, len(r.fill))
	for _, f := range r.fill {
		var arr arrow.Array
		var genErr error
		if st := r.structs[f.GetFieldID()]; st != nil {
			sibling := pickStructSibling(st, func(id int64) bool {
				_, ok := r.present[id]
				return ok
			})
			switch {
			case sibling != nil && f.GetElementNullable():
				arr, genErr = GenerateNullElementsArrayFromSibling(f, base.Column(sibling.GetFieldID()), sibling, base.Len())
			case sibling == nil:
				genErr = checkStructProviderNotDropped(st, f, r.present)
			}
		}
		if arr == nil && genErr == nil {
			arr, genErr = GenerateEmptyArrayFromSchema(f, base.Len())
		}
		if genErr != nil {
			for _, a := range computed {
				a.Release()
			}
			return nil, genErr
		}
		computed[f.GetFieldID()] = arr
	}
	base.Retain()
	r.cur = &absentFilledRecord{base: base, computed: computed}
	return r.cur, nil
}

func (r *absentFieldFillRecordReader) releaseCur() {
	if r.cur == nil {
		return
	}
	r.cur.Release()
	r.cur = nil
}

func (r *absentFieldFillRecordReader) Close() error {
	r.releaseCur()
	if r.inner == nil {
		return nil
	}
	return r.inner.Close()
}

// absentFilledRecord overlays filled columns onto base (the present columns). It
// owns a retained ref on base plus the filled arrays; Release drops both, so the
// wrapping reader frees them by releasing this record on its next Next/Close.
type absentFilledRecord struct {
	base     Record
	computed map[FieldID]arrow.Array
}

var _ Record = (*absentFilledRecord)(nil)

func (r *absentFilledRecord) Column(i FieldID) arrow.Array {
	if col, ok := r.computed[i]; ok {
		return col
	}
	return r.base.Column(i)
}

func (r *absentFilledRecord) TryColumn(i FieldID) (arrow.Array, bool) {
	if col, ok := r.computed[i]; ok {
		return col, true
	}
	return TryRecordColumn(r.base, i)
}

func (r *absentFilledRecord) Len() int { return r.base.Len() }

func (r *absentFilledRecord) Retain() {
	r.base.Retain()
	for _, col := range r.computed {
		col.Retain()
	}
}

func (r *absentFilledRecord) Release() {
	r.base.Release()
	for _, col := range r.computed {
		col.Release()
	}
}
