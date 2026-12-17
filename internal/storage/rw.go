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
	"encoding/base64"
	"fmt"
	"io"
	"sort"

	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/allocator"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	StorageV1 = storagecommon.StorageV1
	StorageV2 = storagecommon.StorageV2
	StorageV3 = storagecommon.StorageV3
)

type (
	downloaderFn func(ctx context.Context, paths []string) ([][]byte, error)
	uploaderFn   func(ctx context.Context, kvs map[string][]byte) error
)

// rwOp is enum alias for rwOption op field.
type rwOp int32

const (
	OpWrite rwOp = 0
	OpRead  rwOp = 1
)

type rwOptions struct {
	version             int64
	op                  rwOp
	bufferSize          int64
	parallelChunkRead   ParallelChunkRead
	downloader          downloaderFn
	uploader            uploaderFn
	multiPartUploadSize int64
	columnGroups        []storagecommon.ColumnGroup
	collectionID        int64
	storageConfig       *indexpb.StorageConfig
	neededFields        typeutil.Set[int64]
	useLoonFFI          bool
	pluginContext       *indexcgopb.StoragePluginContext
	// pluginContextSet distinguishes an explicit plaintext source from
	// destination-schema fallback.
	pluginContextSet  bool
	textColumnConfigs []packed.TextColumnConfig // TEXT column configurations for REWRITE_ALL mode
	textRefsAsBinary  bool                      // TEXT columns already contain encoded LOB refs and should be copied as-is
	resolveTextLob    bool                      // decode manifest TEXT LOB refs into ordinary UTF8 values
	externalReader    packed.ExternalReaderContext
	writerFormat      string
	presentFields     map[FieldID]struct{} // reader: caller-known physically-present field IDs, skips a manifest re-read
	uniformFields     map[FieldID]struct{} // reader: extra field IDs that must appear at the same column position in every file of their column group
	pkStatsConfig     *PkStatsConfig
	readUpdateDelta   func(*packed.PackedReader) error
}

func (o *rwOptions) validate() error {
	switch o.version {
	case StorageV1:
		if o.op == OpWrite && o.uploader == nil {
			return merr.WrapErrServiceInternal("uploader is nil for writer")
		}
		if o.op == OpRead && o.downloader == nil {
			return merr.WrapErrServiceInternal("downloader is nil for v1 reader")
		}
	case StorageV2, StorageV3:
		if o.storageConfig == nil {
			return merr.WrapErrServiceInternal("storage config is nil")
		}
	default:
		return merr.WrapErrServiceInternalMsg("unsupported storage version %d", o.version)
	}
	return nil
}

type RwOption func(*rwOptions)

func DefaultWriterOptions() *rwOptions {
	return &rwOptions{
		version:             StorageV1,
		bufferSize:          packed.DefaultWriteBufferSize,
		multiPartUploadSize: packed.DefaultMultiPartUploadSize,
		op:                  OpWrite,
	}
}

func DefaultReaderOptions() *rwOptions {
	return &rwOptions{
		bufferSize: packed.DefaultReadBufferSize,
		op:         OpRead,
	}
}

func WithCollectionID(collID int64) RwOption {
	return func(options *rwOptions) {
		options.collectionID = collID
	}
}

func WithVersion(version int64) RwOption {
	return func(options *rwOptions) {
		options.version = version
	}
}

func WithBufferSize(bufferSize int64) RwOption {
	return func(options *rwOptions) {
		options.bufferSize = bufferSize
	}
}

// ParallelChunkRead configures WithParallelChunkRead.
type ParallelChunkRead struct {
	// Concurrency is how many chunks are read at once. <= 1 keeps the serial
	// reader, with the buffer size of WithBufferSize, exactly as without this
	// option.
	Concurrency int
	// BufferSize is the size of one read round of a chunk. It applies only to
	// the parallel reader. <= 0 means packed.DefaultReadBufferSize: the packed
	// reader treats a non-positive size as unlimited, which would make one
	// round the whole chunk.
	BufferSize int64
}

// WithParallelChunkRead makes a StorageV2/V3 binlog reader read up to
// Concurrency chunks at once, still delivering records in order.
//
// Memory, on top of what the caller keeps:
//   - Decoded records: the reader does not wait for the caller, so up to the
//     whole input may be decoded before the first record is consumed. Use this
//     option only when the caller materializes its input anyway, such as a sort.
//   - Raw file bytes: each in-flight chunk holds one read round, at most
//     BufferSize, until the round is replaced or the chunk is closed. The total
//     is up to Concurrency * BufferSize, and never more than the raw input.
//
// Only the binlog reader of NewBinlogRecordReader uses this option. Readers of
// StorageV1 data and manifest readers ignore it, including its BufferSize.
func WithParallelChunkRead(p ParallelChunkRead) RwOption {
	return func(options *rwOptions) {
		options.parallelChunkRead = p
	}
}

func WithMultiPartUploadSize(multiPartUploadSize int64) RwOption {
	return func(options *rwOptions) {
		options.multiPartUploadSize = multiPartUploadSize
	}
}

func WithDownloader(downloader func(ctx context.Context, paths []string) ([][]byte, error)) RwOption {
	return func(options *rwOptions) {
		options.downloader = downloader
	}
}

func WithUploader(uploader func(ctx context.Context, kvs map[string][]byte) error) RwOption {
	return func(options *rwOptions) {
		options.uploader = uploader
	}
}

func WithColumnGroups(columnGroups []storagecommon.ColumnGroup) RwOption {
	return func(options *rwOptions) {
		options.columnGroups = columnGroups
	}
}

func WithStorageConfig(storageConfig *indexpb.StorageConfig) RwOption {
	return func(options *rwOptions) {
		options.storageConfig = storageConfig
	}
}

// GetStorageConfig extracts the storage config from the given options.
func GetStorageConfig(option ...RwOption) *indexpb.StorageConfig {
	opts := DefaultReaderOptions()
	for _, opt := range option {
		opt(opts)
	}
	return opts.storageConfig
}

func WithNeededFields(neededFields typeutil.Set[int64]) RwOption {
	return func(options *rwOptions) {
		options.neededFields = neededFields
	}
}

func WithExternalReaderContext(externalReader packed.ExternalReaderContext) RwOption {
	return func(options *rwOptions) {
		options.externalReader = externalReader
	}
}

// WithPresentFields lets a caller that already knows a segment's physically-present
// field IDs hand them to NewManifestRecordReader, so it skips re-deriving them via
// packed.GetManifestFieldIDs (a redundant manifest open on the compaction path).
func WithPresentFields(present map[FieldID]struct{}) RwOption {
	return func(options *rwOptions) {
		options.presentFields = present
	}
}

// WithUniformFields marks extra field IDs that must appear at the same column
// position in every file of their column group (or in none) when scanning
// packed binlog footers.
func WithUniformFields(fields map[FieldID]struct{}) RwOption {
	return func(options *rwOptions) {
		options.uniformFields = fields
	}
}

func WithUseLoonFFI(useLoonFFI bool) RwOption {
	return func(options *rwOptions) {
		options.useLoonFFI = useLoonFFI
	}
}

// WithPluginContext supplies an already-resolved storage encryption context.
// For manifest readers, calling it with nil explicitly marks a plaintext
// source and disables fallback to the destination schema's CMEK properties.
func WithPluginContext(pluginContext *indexcgopb.StoragePluginContext) RwOption {
	return func(options *rwOptions) {
		options.pluginContext = pluginContext
		options.pluginContextSet = true
	}
}

// WithTextColumnConfigs sets TEXT column configurations for REWRITE_ALL mode during compaction.
// when TEXT columns need to be rewritten (hole ratio >= threshold), this option enables
// the writer to expand TEXT LOB references and write to new LOB files.
func WithTextColumnConfigs(configs []packed.TextColumnConfig) RwOption {
	return func(options *rwOptions) {
		options.textColumnConfigs = configs
	}
}

// WithTextRefsAsBinary is for manifest compaction paths that preserve existing
// TEXT LOB references. The input TEXT columns are already encoded binary refs,
// so the plain packed writer should use the physical binary schema.
func WithTextRefsAsBinary() RwOption {
	return func(options *rwOptions) {
		options.textRefsAsBinary = true
	}
}

// WithResolveTextLob makes a manifest reader resolve internal TEXT LOB
// references into ordinary UTF8 values. It is opt-in because compaction paths
// need the physical binary references for reuse and rewrite strategies.
func WithResolveTextLob() RwOption {
	return func(options *rwOptions) {
		options.resolveTextLob = true
	}
}

func WithWriterFormat(format string) RwOption {
	return func(options *rwOptions) {
		options.writerFormat = format
	}
}

func WithPkStatsConfig(config PkStatsConfig) RwOption {
	return func(options *rwOptions) {
		options.pkStatsConfig = &config
	}
}

func makeBlobsReader(ctx context.Context, binlogs []*datapb.FieldBinlog, downloader downloaderFn) (ChunkedBlobsReader, error) {
	if len(binlogs) == 0 {
		return func() ([]*Blob, error) {
			return nil, io.EOF
		}, nil
	}
	sort.Slice(binlogs, func(i, j int) bool {
		return binlogs[i].FieldID < binlogs[j].FieldID
	})
	for _, binlog := range binlogs {
		sort.Slice(binlog.Binlogs, func(i, j int) bool {
			return binlog.Binlogs[i].LogID < binlog.Binlogs[j].LogID
		})
	}
	nChunks := len(binlogs[0].Binlogs)
	chunks := make([][]string, nChunks) // i is chunkid, j is fieldid
	missingChunks := lo.Map(binlogs, func(binlog *datapb.FieldBinlog, _ int) int {
		return nChunks - len(binlog.Binlogs)
	})
	for i := range nChunks {
		chunks[i] = make([]string, 0, len(binlogs))
		for j, binlog := range binlogs {
			if i >= missingChunks[j] {
				idx := i - missingChunks[j]
				chunks[i] = append(chunks[i], binlog.Binlogs[idx].LogPath)
			}
		}
	}
	// verify if the chunks order is correct.
	// the zig-zag order should have a (strict) increasing order on logids.
	// lastLogID := int64(-1)
	// for _, paths := range chunks {
	// 	lastFieldID := int64(-1)
	// 	for _, path := range paths {
	// 		_, _, _, fieldID, logID, ok := metautil.ParseInsertLogPath(path)
	// 		if !ok {
	// 			return nil, merr.WrapErrIoFailedReason(fmt.Sprintf("malformed log path %s", path))
	// 		}
	// 		if fieldID < lastFieldID {
	// 			return nil, merr.WrapErrIoFailedReason(fmt.Sprintf("unaligned log path %s, fieldID %d less than lastFieldID %d", path, fieldID, lastFieldID))
	// 		}
	// 		if logID < lastLogID {
	// 			return nil, merr.WrapErrIoFailedReason(fmt.Sprintf("unaligned log path %s, logID %d less than lastLogID %d", path, logID, lastLogID))
	// 		}
	// 		lastLogID = logID
	// 		lastFieldID = fieldID
	// 	}
	// }

	chunkPos := 0
	return func() ([]*Blob, error) {
		if chunkPos >= nChunks {
			return nil, io.EOF
		}

		vals, err := downloader(ctx, chunks[chunkPos])
		if err != nil {
			return nil, err
		}
		blobs := make([]*Blob, 0, len(vals))
		for i := range vals {
			blobs = append(blobs, &Blob{
				Key:   chunks[chunkPos][i],
				Value: vals[i],
			})
		}
		chunkPos++
		return blobs, nil
	}, nil
}

func NewBinlogRecordReader(ctx context.Context, binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema, option ...RwOption) (rr RecordReader, err error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}

	binlogReaderOpts, pluginContext := binlogReaderEncryption(schema, rwOptions)
	switch rwOptions.version {
	case StorageV1:
		var blobsReader ChunkedBlobsReader
		blobsReader, err = makeBlobsReader(ctx, binlogs, rwOptions.downloader)
		if err != nil {
			return nil, err
		}
		// A caller that filtered binlogs (V1 compaction keeps only the read
		// schema's fields) passes the segment's complete stored field set, so
		// the struct fill can see sub-fields that were dropped since.
		stored := rwOptions.presentFields
		if stored == nil {
			stored = make(map[FieldID]struct{}, len(binlogs))
			for _, fb := range binlogs {
				stored[fb.GetFieldID()] = struct{}{}
			}
		}
		rr = newIterativeCompositeBinlogRecordReaderWithStored(schema, rwOptions.neededFields, stored, blobsReader, binlogReaderOpts...)
	case StorageV2, StorageV3:
		if len(binlogs) <= 0 {
			return nil, io.EOF
		}
		sort.Slice(binlogs, func(i, j int) bool {
			return binlogs[i].GetFieldID() < binlogs[j].GetFieldID()
		})

		binlogLists := lo.Map(binlogs, func(fieldBinlog *datapb.FieldBinlog, _ int) []*datapb.Binlog {
			return fieldBinlog.GetBinlogs()
		})
		paths := make([][]string, len(binlogLists[0]))
		for _, binlogs := range binlogLists {
			for j, binlog := range binlogs {
				logPath := binlog.GetLogPath()
				paths[j] = append(paths[j], logPath)
			}
		}
		// StorageV2/V3 binlog: read only the physically present columns, then
		// fill absent fields with their declared default (or null) like V1, and
		// absent element-nullable struct sub-fields with N null elements taken
		// from a present sibling. The packed engine would instead turn an absent
		// column into null rows, silently changing a struct's element count.
		if rwOptions.externalReader.Source != "" {
			if present, ok := binlogFieldIDSet(binlogs); ok {
				readSchema, ferr := filterSchemaToPresentFields(schema, present)
				if ferr != nil {
					return nil, ferr
				}
				rr = newPackedChunksRecordReader(ctx, paths, readSchema, rwOptions, pluginContext)
				rr = NewAbsentFieldFillRecordReader(rr, schema, present)
				break
			}
			// External sources keep presence from ChildFields only.
			for _, st := range schema.GetStructArrayFields() {
				for _, child := range st.GetFields() {
					if child.GetElementNullable() {
						return nil, merr.WrapErrDataIntegrityMsg("cannot read struct field %q with element-nullable sub-field %q from external packed binlogs without ChildFields", st.GetName(), child.GetName())
					}
				}
			}
			rr = newPackedChunksRecordReader(ctx, paths, schema, rwOptions, pluginContext)
			break
		}
		present := rwOptions.presentFields
		if present == nil {
			present, err = packedBinlogPresentFields(ctx, binlogs, schema, rwOptions, pluginContext)
			if err != nil {
				return nil, err
			}
		}
		readSchema, ferr := filterSchemaToPresentFields(schema, present)
		if ferr != nil {
			return nil, ferr
		}
		rr = newPackedChunksRecordReader(ctx, paths, readSchema, rwOptions, pluginContext)
		rr = NewAbsentFieldFillRecordReader(rr, schema, present)
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported storage version %d", rwOptions.version)
	}
	if err != nil {
		return nil, err
	}
	return rr, nil
}

func NewManifestRecordReader(ctx context.Context, manifestPath string, neededSchema *schemapb.CollectionSchema, option ...RwOption) (rr RecordReader, err error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}
	// WithResolveTextLob selects milvus-storage SegmentReader, whose current C
	// API cannot receive the source backup's key-retriever context. Reject the
	// explicit source key here even when cluster encryption is disabled; letting
	// it fall through would silently discard the key before opening the backup.
	// CMEK sources without TEXT/LOB use PackedReader and remain supported.
	if rwOptions.resolveTextLob && rwOptions.pluginContext != nil {
		return nil, merr.WrapErrOperationNotSupportedMsg(
			"CMEK-protected StorageV3 import does not support TEXT/LOB fields",
		)
	}

	var pluginContext *indexcgopb.StoragePluginContext
	// In snapshot-source import, neededSchema describes the destination
	// collection. WithPluginContext marks that the source context has already
	// been resolved, including an explicit nil for a plaintext source, so target
	// CMEK properties are never reused to read the source. Destination encryption
	// is applied independently by the import write path.
	if !rwOptions.resolveTextLob && (rwOptions.pluginContextSet || hookutil.IsClusterEncryptionEnabled()) {
		if rwOptions.pluginContextSet {
			pluginContext = rwOptions.pluginContext
		} else {
			ez := hookutil.GetEzByCollProperties(neededSchema.GetProperties(), rwOptions.collectionID)
			if ez != nil {
				unsafe := hookutil.GetCipher().GetUnsafeKey(ez.EzID, ez.CollectionID)
				if len(unsafe) > 0 {
					pluginContext = &indexcgopb.StoragePluginContext{
						EncryptionZoneId: ez.EzID,
						CollectionId:     ez.CollectionID,
						EncryptionKey:    base64.StdEncoding.EncodeToString(unsafe),
					}
				}
			}
		}
	}
	// External-source reads (e.g. parquet) are not milvus manifests carrying
	// default-aware internal field IDs and are out of scope for #52771; keep the
	// original pass-through. An internal manifest reads only its physically-present
	// columns, then fills every absent read-schema field with its schema default
	// (or null) so declared defaults are not presented as NULL, matching V1.
	if rwOptions.externalReader.Source != "" {
		return NewRecordReaderFromManifest(manifestPath, neededSchema, rwOptions.bufferSize,
			rwOptions.storageConfig, pluginContext, option...)
	}
	present := rwOptions.presentFields
	if present == nil {
		present, err = packed.GetManifestFieldIDs(manifestPath, rwOptions.storageConfig)
		if err != nil {
			return nil, err
		}
	}
	presentSchema, err := filterSchemaToPresentFields(neededSchema, present)
	if err != nil {
		return nil, err
	}
	inner, err := NewRecordReaderFromManifest(manifestPath, presentSchema,
		rwOptions.bufferSize, rwOptions.storageConfig, pluginContext, option...)
	if err != nil {
		return nil, err
	}
	return NewAbsentFieldFillRecordReader(inner, neededSchema, present), nil
}

// NewTextDecodedManifestRecordReader resolves persisted TEXT references through
// source-specific LOB paths and returns logical UTF8 columns. It is intended for
// compaction that must rewrite LOB payloads into a different partition namespace.
func NewTextDecodedManifestRecordReader(
	_ context.Context,
	manifestPath string,
	neededSchema *schemapb.CollectionSchema,
	textColumnConfigs []packed.TextColumnConfig,
	option ...RwOption,
) (RecordReader, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}
	present := rwOptions.presentFields
	if present == nil {
		var err error
		present, err = packed.GetManifestFieldIDs(manifestPath, rwOptions.storageConfig)
		if err != nil {
			return nil, err
		}
	}
	presentSchema, err := filterSchemaToPresentFields(neededSchema, present)
	if err != nil {
		return nil, err
	}
	inner, err := NewTextDecodedManifestReader(
		manifestPath,
		presentSchema,
		rwOptions.bufferSize,
		rwOptions.storageConfig,
		textColumnConfigs,
	)
	if err != nil {
		return nil, err
	}
	return NewAbsentFieldFillRecordReader(inner, neededSchema, present), nil
}

// filterSchemaToPresentFields returns a copy of schema keeping only the fields
// (and struct sub-fields) whose FieldID is physically present, so the packed
// reader is asked to read only stored columns; absent fields are then filled by
// NewAbsentFieldFillRecordReader rather than null-synthesized by the engine.
// A partially present struct retains its stored children so the wrapper can
// derive the missing children's element counts from a sibling.
func filterSchemaToPresentFields(schema *schemapb.CollectionSchema, present map[FieldID]struct{}) (*schemapb.CollectionSchema, error) {
	out := proto.Clone(schema).(*schemapb.CollectionSchema)
	fields := out.Fields[:0]
	for _, f := range out.Fields {
		if _, ok := present[f.GetFieldID()]; ok {
			fields = append(fields, f)
		}
	}
	out.Fields = fields
	structs := out.StructArrayFields[:0]
	for _, st := range out.StructArrayFields {
		children := st.Fields[:0]
		for _, f := range st.GetFields() {
			if _, ok := present[f.GetFieldID()]; ok {
				children = append(children, f)
			}
		}
		st.Fields = children
		if len(children) > 0 {
			structs = append(structs, st)
		}
	}
	out.StructArrayFields = structs
	return out, nil
}

// binlogReaderEncryption returns the decryption options of a binlog reader:
// the V1 blob reader options and the plugin context of the packed readers.
func binlogReaderEncryption(schema *schemapb.CollectionSchema, rwOptions *rwOptions) ([]BinlogReaderOption, *indexcgopb.StoragePluginContext) {
	if rwOptions.pluginContextSet {
		return nil, rwOptions.pluginContext
	}
	if !hookutil.IsClusterEncryptionEnabled() {
		return nil, nil
	}
	ez := hookutil.GetEzByCollProperties(schema.GetProperties(), rwOptions.collectionID)
	if ez == nil {
		return nil, nil
	}
	blobOptions := []BinlogReaderOption{WithReaderDecryptionContext(ez.EzID, ez.CollectionID)}
	key := hookutil.GetCipher().GetUnsafeKey(ez.EzID, ez.CollectionID)
	if len(key) == 0 {
		return blobOptions, nil
	}
	return blobOptions, &indexcgopb.StoragePluginContext{
		EncryptionZoneId: ez.EzID,
		CollectionId:     ez.CollectionID,
		EncryptionKey:    base64.StdEncoding.EncodeToString(key),
	}
}

// PackedBinlogPresentFields returns the field IDs physically stored in the
// StorageV2/V3 packed binlogs of one segment; see packedBinlogPresentFields.
// The binlogs must carry their log paths.
func PackedBinlogPresentFields(ctx context.Context, binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema, option ...RwOption) (map[FieldID]struct{}, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	_, pluginContext := binlogReaderEncryption(schema, rwOptions)
	return packedBinlogPresentFields(ctx, binlogs, schema, rwOptions, pluginContext)
}

// packedBinlogPresentFields returns the field IDs physically stored in the
// packed binlogs of one segment. FieldBinlog.ChildFields is used when every
// FieldBinlog carries it. Binlogs written by 2.6.0/2.6.1, and binlogs rebuilt by
// import, carry none and key FieldID by column group, so the PARQUET:field_id
// of every column is read from each file's footer instead (metadata only, one
// read per file) and the union is returned: a column a later file of the group
// gained is still read, and older files are null-filled by the packed engine,
// as with ChildFields. That null fill would turn an element-nullable struct
// sub-field into null rows, so such a sub-field must be in every file of its
// group or in none.
func packedBinlogPresentFields(ctx context.Context, binlogs []*datapb.FieldBinlog, schema *schemapb.CollectionSchema,
	options *rwOptions, pluginContext *indexcgopb.StoragePluginContext,
) (map[FieldID]struct{}, error) {
	if present, ok := binlogFieldIDSet(binlogs); ok {
		return present, nil
	}
	uniformFields := make(map[FieldID]struct{}, len(options.uniformFields))
	for _, st := range schema.GetStructArrayFields() {
		for _, child := range st.GetFields() {
			if child.GetElementNullable() {
				uniformFields[child.GetFieldID()] = struct{}{}
			}
		}
	}
	for fieldID := range options.uniformFields {
		uniformFields[fieldID] = struct{}{}
	}
	present := make(map[FieldID]struct{})
	for _, fb := range binlogs {
		if children := fb.GetChildFields(); len(children) > 0 {
			for _, child := range children {
				present[child] = struct{}{}
			}
			continue
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		paths := lo.Map(fb.GetBinlogs(), func(binlog *datapb.Binlog, _ int) string {
			return binlog.GetLogPath()
		})
		if len(paths) == 0 {
			continue
		}
		perFile, err := packed.GetPackedFileFieldIDs(paths, options.storageConfig, pluginContext)
		if err != nil {
			return nil, merr.Wrapf(err, "read field ids from packed binlog footers of column group %d", fb.GetFieldID())
		}
		if len(perFile) != len(paths) {
			return nil, merr.WrapErrDataIntegrityMsg(
				"packed binlog footer scan returned %d field inventories for %d files of column group %d",
				len(perFile), len(paths), fb.GetFieldID())
		}
		files := make(map[FieldID]int)
		positions := make(map[FieldID]int)
		for fileIdx, fieldIDs := range perFile {
			if len(fieldIDs) == 0 {
				return nil, merr.WrapErrDataIntegrityMsg(
					"packed binlog file %s in column group %d contains no physical fields", paths[fileIdx], fb.GetFieldID())
			}
			seen := make(map[FieldID]struct{}, len(fieldIDs))
			for colIdx, fieldID := range fieldIDs {
				if _, dup := seen[fieldID]; dup {
					return nil, merr.WrapErrDataIntegrityMsg(
						"packed binlog file %s in column group %d contains duplicate field %d",
						paths[fileIdx], fb.GetFieldID(), fieldID)
				}
				seen[fieldID] = struct{}{}
				present[fieldID] = struct{}{}
				files[fieldID]++
				if _, uniform := options.uniformFields[fieldID]; uniform {
					if prev, ok := positions[fieldID]; ok && prev != colIdx {
						return nil, merr.WrapErrDataIntegrityMsg(
							"field %d is at column %d in %s but column %d in an earlier file of column group %d",
							fieldID, colIdx, paths[fileIdx], prev, fb.GetFieldID())
					}
					positions[fieldID] = colIdx
				}
			}
		}
		for fieldID, count := range files {
			if _, ok := uniformFields[fieldID]; ok && count != len(paths) {
				return nil, merr.WrapErrDataIntegrityMsg(
					"field %d is stored in %d of %d files of column group %d",
					fieldID, count, len(paths), fb.GetFieldID())
			}
		}
	}
	return present, nil
}

// binlogFieldIDSet returns the physically-present field IDs of a StorageV2/V3
// binlog segment, taken from each FieldBinlog's ChildFields (the column group's
// member field IDs, written by the flush/compaction writers). Presence is reliable
// ONLY when every FieldBinlog carries ChildFields; binlogs written by 2.6.0/2.6.1
// and import-reconstructed binlogs key FieldID by column-group ID and set no
// ChildFields, so the second return value is then false.
func binlogFieldIDSet(binlogs []*datapb.FieldBinlog) (map[FieldID]struct{}, bool) {
	present := make(map[FieldID]struct{}, len(binlogs))
	for _, fb := range binlogs {
		children := fb.GetChildFields()
		if len(children) == 0 {
			return nil, false
		}
		for _, child := range children {
			present[child] = struct{}{}
		}
	}
	return present, true
}

func NewBinlogRecordWriter(ctx context.Context, collectionID, partitionID, segmentID UniqueID,
	schema *schemapb.CollectionSchema, allocator allocator.Interface, chunkSize uint64, maxRowNum int64,
	option ...RwOption,
) (BinlogRecordWriter, error) {
	rwOptions := DefaultWriterOptions()
	option = append(option, WithCollectionID(collectionID))
	for _, opt := range option {
		opt(rwOptions)
	}

	if err := rwOptions.validate(); err != nil {
		return nil, err
	}
	if rwOptions.version == StorageV1 {
		if err := ValidateStorageV1InsertWritableSchema(schema); err != nil {
			return nil, err
		}
	}

	blobsWriter := func(blobs []*Blob) error {
		kvs := make(map[string][]byte, len(blobs))
		for _, blob := range blobs {
			kvs[blob.Key] = blob.Value
		}
		return rwOptions.uploader(ctx, kvs)
	}

	opts := []StreamWriterOption{}
	pluginContext := rwOptions.pluginContext
	if ez := hookutil.GetEzByCollProperties(schema.GetProperties(), collectionID); ez != nil {
		if rwOptions.version == StorageV1 {
			cipher := hookutil.GetCipher()
			if cipher == nil {
				return nil, merr.Wrapf(merr.ErrServiceUnavailable, "cipher plugin is unavailable for collection %d", collectionID)
			}
			encryptor, edek, err := cipher.GetEncryptor(ez.EzID, ez.CollectionID)
			if err != nil {
				return nil, err
			}
			opts = append(opts, GetEncryptionOptions(ez.EzID, edek, encryptor)...)
		} else if pluginContext == nil || pluginContext.GetEncryptionKey() == "" {
			// A valid in-flight context may finish without another key lookup.
			// An absent context for an encrypted target must never mean plaintext.
			var err error
			pluginContext, err = hookutil.GetCollectionPluginContext(schema.GetProperties(), collectionID)
			if err != nil {
				return nil, err
			}
		}
	}
	switch rwOptions.version {
	case StorageV1:
		rootPath := rwOptions.storageConfig.GetRootPath()
		return newCompositeBinlogRecordWriter(collectionID, partitionID, segmentID, schema,
			blobsWriter, allocator, chunkSize, rootPath, maxRowNum, opts...)
	case StorageV2:
		return newPackedBinlogRecordWriter(collectionID, partitionID, segmentID, schema,
			blobsWriter, allocator, maxRowNum,
			rwOptions.bufferSize, rwOptions.multiPartUploadSize, rwOptions.columnGroups,
			rwOptions.storageConfig,
			pluginContext,
			rwOptions.writerFormat,
			rwOptions.pkStatsConfig,
		)
	case StorageV3:
		// if TEXT column configs are provided, use the text writer with TEXT column support
		if len(rwOptions.textColumnConfigs) > 0 {
			return NewPackedTextManifestRecordWriter(collectionID, partitionID, segmentID, schema,
				blobsWriter, allocator, maxRowNum,
				rwOptions.bufferSize, rwOptions.multiPartUploadSize, rwOptions.columnGroups,
				rwOptions.storageConfig,
				rwOptions.textColumnConfigs,
				pluginContext,
				rwOptions.writerFormat,
				rwOptions.pkStatsConfig,
			)
		}
		return newPackedManifestRecordWriter(collectionID, partitionID, segmentID, schema,
			blobsWriter, allocator, maxRowNum,
			rwOptions.bufferSize, rwOptions.multiPartUploadSize, rwOptions.columnGroups,
			rwOptions.storageConfig,
			pluginContext,
			rwOptions.textRefsAsBinary,
			rwOptions.writerFormat,
			rwOptions.pkStatsConfig,
		)
	}
	return nil, merr.WrapErrServiceInternalMsg("unsupported storage version %d", rwOptions.version)
}

func NewDeltalogWriter(
	ctx context.Context,
	collectionID, partitionID, segmentID, logID UniqueID,
	pkType schemapb.DataType,
	path string,
	option ...RwOption,
) (RecordWriter, error) {
	rwOptions := DefaultWriterOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}
	switch rwOptions.version {
	case StorageV1:
		return NewLegacyDeltalogWriter(collectionID, partitionID, segmentID, logID, pkType, rwOptions.uploader, path)
	case StorageV2:
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				{
					FieldID:      0,
					DataType:     pkType,
					IsPrimaryKey: true,
				},
				{
					FieldID:  1,
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		bucketName := rwOptions.storageConfig.BucketName
		return NewPackedRecordWriter(bucketName, []string{path}, schema,
			rwOptions.bufferSize, rwOptions.multiPartUploadSize,
			[]storagecommon.ColumnGroup{{GroupID: 0, Columns: []int{0, 1}, Fields: []int64{0, common.TimeStampField}}},
			rwOptions.storageConfig, nil)
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported storage version %d", rwOptions.version)
	}
}

// WithUpdateDeltaHandler consumes UPDATE files in a mixed manifest. The
// handler borrows the reader for the duration of the call.
func WithUpdateDeltaHandler(consume func(*packed.PackedReader) error) RwOption {
	return func(o *rwOptions) { o.readUpdateDelta = consume }
}

func NewDeltalogReader(
	ctx context.Context,
	pkType schemapb.DataType,
	paths []string,
	option ...RwOption,
) (RecordReader, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}

	pkField := &schemapb.FieldSchema{
		FieldID:      0,
		DataType:     pkType,
		IsPrimaryKey: true,
	}

	switch rwOptions.version {
	case StorageV1:
		return NewLegacyDeltalogReader(ctx, pkField, rwOptions.downloader, paths)
	case StorageV2, StorageV3:
		pathPos := 0
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				pkField,
				{
					FieldID:  common.TimeStampField,
					Name:     "ts",
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		return &IterativeRecordReader{
			iterate: func() (RecordReader, error) {
				for {
					// Honor cancellation between native reads, including after the last file.
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					if pathPos >= len(paths) {
						return nil, io.EOF
					}
					path := paths[pathPos]
					pathPos++
					if rwOptions.readUpdateDelta == nil {
						return newPackedRecordReader([]string{path}, schema, rwOptions.bufferSize, rwOptions.storageConfig,
							rwOptions.pluginContext, rwOptions.externalReader)
					}
					reader, err := rwOptions.openManifestDelta(path, pkField)
					if err != nil {
						return nil, merr.Wrapf(err, "reading manifest delta %s", path)
					}
					if reader != nil {
						return reader, nil
					}
				}
			},
		}, nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported storage version %d", rwOptions.version)
	}
}

// NewDeltalogReaderFromBinlogs opens StorageV2/V3 deltalogs while preserving
// each binlog's EntriesNum. StorageV3 FFI readers need those row counts to
// build column groups with stable start/end row offsets.
func NewDeltalogReaderFromBinlogs(
	ctx context.Context,
	pkType schemapb.DataType,
	binlogs []*datapb.Binlog,
	option ...RwOption,
) (RecordReader, error) {
	rwOptions := DefaultReaderOptions()
	for _, opt := range option {
		opt(rwOptions)
	}
	if err := rwOptions.validate(); err != nil {
		return nil, err
	}

	pkField := &schemapb.FieldSchema{
		FieldID:      0,
		DataType:     pkType,
		IsPrimaryKey: true,
	}

	switch rwOptions.version {
	case StorageV1:
		paths := make([]string, 0, len(binlogs))
		for _, binlog := range binlogs {
			if binlog == nil || binlog.GetLogPath() == "" {
				continue
			}
			paths = append(paths, binlog.GetLogPath())
		}
		return NewLegacyDeltalogReader(ctx, pkField, rwOptions.downloader, paths)
	case StorageV2, StorageV3:
		// Unlike NewDeltalogReader, this path builds the FFI reader from all
		// fragments up front rather than iterating file-by-file, so there is
		// no per-file boundary to check ctx at; ctx is accepted for signature
		// symmetry with the V1 branch above but does not bound this call.
		fragments, err := buildDeltalogFragmentsFromBinlogs(binlogs)
		if err != nil {
			return nil, err
		}
		if len(fragments) == 0 {
			return &IterativeRecordReader{
				iterate: func() (RecordReader, error) {
					return nil, io.EOF
				},
			}, nil
		}
		schema := &schemapb.CollectionSchema{
			Fields: []*schemapb.FieldSchema{
				pkField,
				{
					FieldID:  common.TimeStampField,
					Name:     "ts",
					DataType: schemapb.DataType_Int64,
				},
			},
		}
		return newFFIPackedRecordReaderFromFragments(
			fragments,
			"parquet",
			schema,
			rwOptions.bufferSize,
			rwOptions.storageConfig,
			nil,
			rwOptions.externalReader,
		)
	default:
		return nil, merr.WrapErrServiceInternal(fmt.Sprintf("unsupported storage version %d", rwOptions.version))
	}
}

func buildDeltalogFragmentsFromBinlogs(binlogs []*datapb.Binlog) ([]packed.Fragment, error) {
	fragments := make([]packed.Fragment, 0, len(binlogs))
	var offset int64
	for _, binlog := range binlogs {
		if binlog == nil {
			continue
		}
		path := binlog.GetLogPath()
		if path == "" {
			return nil, merr.WrapErrServiceInternal("deltalog binlog path is empty")
		}
		entriesNum := binlog.GetEntriesNum()
		if entriesNum <= 0 {
			return nil, merr.WrapErrServiceInternal(fmt.Sprintf("deltalog %s has non-positive entries num %d", path, entriesNum))
		}
		end := offset + entriesNum
		fragments = append(fragments, packed.Fragment{
			FilePath: path,
			StartRow: offset,
			EndRow:   end,
			RowCount: entriesNum,
		})
		offset = end
	}
	return fragments, nil
}
