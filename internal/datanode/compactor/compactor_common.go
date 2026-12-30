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
	"maps"
	"sort"
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/pingcap/failpoint"
	"github.com/samber/lo"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/compaction"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/datanode/util"
	"github.com/milvus-io/milvus/internal/metastore/kv/binlog"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/internal/util/pklookupfixture"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/clusterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const compactionBatchSize = 100

// compactionTargetSegmentSize returns the plan's target output segment size in
// bytes, falling back to DataCoord.SegmentMaxSize when the plan omits it.
func compactionTargetSegmentSize(plan *datapb.CompactionPlan) int64 {
	return taskcost.SegmentBasis(plan.GetMaxSize())
}

// Cluster can resolve encryption from the collection schema even when
// the plan carries no explicit storage plugin context.
func encryptedCompaction(plan *datapb.CompactionPlan) bool {
	_, encrypted := hookutil.ParseEzIDFromProperties(plan.GetSchema().GetProperties())
	return encrypted || len(plan.GetPluginContext()) > 0
}

// compactionReadBasis returns the I/O basis supplied by DataCoord. Admission
// can include other resident data, such as a scalar clustering histogram.
// Older plans use the input size capped at the output target, or the target
// alone if the input size is unknown.
func compactionReadBasis(plan *datapb.CompactionPlan) int64 {
	if basis := plan.GetReadBasisBytes(); basis > 0 {
		return basis
	}
	targetSize := compactionTargetSegmentSize(plan)
	var totalBinlogBytes int64
	for _, seg := range plan.GetSegmentBinlogs() {
		size := taskcost.BinlogBytes(seg.GetFieldBinlogs())
		if size <= 0 {
			totalBinlogBytes = 0
			break
		}
		if size >= targetSize-totalBinlogBytes {
			return targetSize
		}
		totalBinlogBytes += size
	}
	if input := taskcost.InputBytes(totalBinlogBytes, plan.GetTotalRows(), plan.GetSchema()); input > 0 {
		return min(input, targetSize)
	}
	return targetSize
}

// compactionTextIndexes owns the build plan for sorted outputs. On rotation
// only resident columns are ready. Storage-backed fields need the final LOB
// manifest, which becomes available after all source rows have been counted.
type compactionTextIndexes struct {
	cm                        storage.ChunkManager
	plan                      *datapb.CompactionPlan
	params                    compaction.Params
	collectionID, partitionID int64
	fields                    []*schemapb.FieldSchema
	reusable                  []*schemapb.FieldSchema
	columns                   util.SortedTextColumns
	pending                   map[int64]map[int64]*datapb.TextIndexStats
	elapsed                   time.Duration
}

func newCompactionTextIndexes(cm storage.ChunkManager, plan *datapb.CompactionPlan, params compaction.Params, collectionID, partitionID int64) *compactionTextIndexes {
	indexes := &compactionTextIndexes{
		cm:           cm,
		plan:         plan,
		params:       params,
		collectionID: collectionID,
		partitionID:  partitionID,
		fields:       util.TextIndexFields(plan.GetSchema()),
		reusable:     util.ReusableTextFields(plan.GetSchema()),
	}
	failpoint.Inject("deferPKLookupText", func(value failpoint.Value) {
		if pklookupfixture.DeferText(value, collectionID) {
			indexes.fields = nil
			indexes.reusable = nil
		}
	})
	return indexes
}

func (t *compactionTextIndexes) build(ctx context.Context, segment *datapb.CompactionSegment, fields []*schemapb.FieldSchema, columns util.SortedTextColumns) (map[int64]*datapb.TextIndexStats, error) {
	if len(fields) == 0 {
		return nil, ctx.Err()
	}
	plugin, err := hookutil.GetCPluginContext(t.plan.GetPluginContext(), t.collectionID)
	if err != nil {
		return nil, err
	}
	build := util.FieldIndexBuild{
		IndexSource: util.IndexSource{
			StorageVersion: segment.GetStorageVersion(),
			Manifest:       segment.GetManifest(),
			InsertLogs:     segment.GetInsertLogs(),
			StorageConfig:  t.params.StorageConfig,
			CollectionID:   t.collectionID,
			PartitionID:    t.partitionID,
			SegmentID:      segment.GetSegmentID(),
			PluginContext:  plugin,
		},
		Schema:         t.plan.GetSchema(),
		Resources:      t.plan.GetFileResources(),
		BuildID:        t.plan.GetPlanID(),
		Rows:           segment.GetNumOfRows(),
		ScalarVersion:  t.plan.GetCurrentScalarIndexVersion(),
		MemoryBytes:    t.params.TaskMemoryBytes,
		ReadBasisBytes: compactionReadBasis(t.plan),
	}
	return build.BuildText(ctx, t.cm, fields, columns)
}

func (t *compactionTextIndexes) capture(record storage.Record) {
	for _, field := range t.reusable {
		id := field.GetFieldID()
		t.columns.Append(id, record.Column(id))
	}
}

func (t *compactionTextIndexes) buildResident(ctx context.Context, segment *datapb.CompactionSegment) error {
	columns := t.columns
	defer columns.Release()
	if segment.GetNumOfRows() == 0 {
		return nil
	}
	var ready []*schemapb.FieldSchema
	for _, field := range t.fields {
		if len(columns[field.GetFieldID()]) > 0 {
			ready = append(ready, field)
		}
	}
	if len(ready) == 0 {
		return nil
	}
	start := time.Now()
	stats, err := t.build(ctx, segment, ready, columns)
	t.elapsed += time.Since(start)
	if err != nil {
		return err
	}
	if t.pending == nil {
		t.pending = make(map[int64]map[int64]*datapb.TextIndexStats)
	}
	t.pending[segment.GetSegmentID()] = stats
	return nil
}

// finish publishes all fields together, after the LOB manifest is final.
func (t *compactionTextIndexes) finish(ctx context.Context, segment *datapb.CompactionSegment, columns util.SortedTextColumns) error {
	id := segment.GetSegmentID()
	resident := t.pending[id]
	fields := t.fields
	if len(resident) > 0 {
		fields = nil
		for _, field := range t.fields {
			if resident[field.GetFieldID()] == nil {
				fields = append(fields, field)
			}
		}
	}
	stats, err := t.build(ctx, segment, fields, columns)
	if err != nil {
		return err
	}
	if stats == nil {
		stats = resident
	} else {
		maps.Copy(stats, resident)
	}
	if segment.GetManifest() != "" && len(stats) > 0 {
		entries := packed.TextIndexStatEntries(stats, t.plan.GetCurrentScalarIndexVersion())
		manifest, err := packed.AddStatsToManifest(segment.GetManifest(), t.params.StorageConfig, entries)
		if err != nil {
			return merr.Wrap(err, "failed to add text index stats to manifest")
		}
		segment.Manifest = manifest
	}
	segment.TextStatsLogs = stats
	delete(t.pending, id)
	return nil
}

// V1 readers do not share compaction's schema-reconciliation contract, so filter physical fields before opening them.
func newCompactionSegmentRecordReader(ctx context.Context, segment *datapb.CompactionSegmentBinlogs, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig, opts ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
	existingFields, err := compactionSegmentStorageFields(ctx, segment, schema, storageConfig)
	if err != nil {
		return nil, nil, err
	}
	return newCompactionSegmentRecordReaderWithFields(ctx, segment, schema, storageConfig, existingFields, opts...)
}

func resolveSegmentClusterFieldIDWithHint(schema *schemapb.CollectionSchema, segment *datapb.CompactionSegmentBinlogs, planFieldID int64) int64 {
	if len(segment.GetVectorClusterLogs()) > 0 && segment.GetVectorClusterLogs()[0].GetFieldID() > 0 {
		return segment.GetVectorClusterLogs()[0].GetFieldID()
	}
	if f := clustering.ResolveExistingClusteringKeyFieldByID(schema, planFieldID); f != nil {
		return f.GetFieldID()
	}
	return 0
}

type (
	specialClusterGroupCtxKey struct{}
	clusterKeyFieldHintCtxKey struct{}
)

func withSpecialClusterGroupID(ctx context.Context, specialGroupID int64) context.Context {
	if specialGroupID <= 0 {
		return ctx
	}
	return context.WithValue(ctx, specialClusterGroupCtxKey{}, specialGroupID)
}

func withClusterKeyFieldHint(ctx context.Context, fieldID int64) context.Context {
	if fieldID <= 0 {
		return ctx
	}
	return context.WithValue(ctx, clusterKeyFieldHintCtxKey{}, fieldID)
}

func specialClusterGroupIDFromCtx(ctx context.Context) int64 {
	if ctx == nil {
		return 0
	}
	if v, ok := ctx.Value(specialClusterGroupCtxKey{}).(int64); ok {
		return v
	}
	return 0
}

func clusterKeyFieldHintFromCtx(ctx context.Context) int64 {
	if ctx == nil {
		return 0
	}
	if v, ok := ctx.Value(clusterKeyFieldHintCtxKey{}).(int64); ok {
		return v
	}
	return 0
}

func hasVectorClusterOwnershipWithHint(schema *schemapb.CollectionSchema, segment *datapb.CompactionSegmentBinlogs, planFieldID int64) bool {
	if !clusterutil.HasClusterOwnership(segment) {
		return false
	}
	fieldID := resolveSegmentClusterFieldIDWithHint(schema, segment, planFieldID)
	field := typeutil.GetField(schema, fieldID)
	if field == nil {
		return len(segment.GetVectorClusterLogs()) > 0
	}
	return clusterutil.IsVectorClusterDataType(field.GetDataType())
}

func hasNormalVectorClusterOwnershipWithHint(schema *schemapb.CollectionSchema, segment *datapb.CompactionSegmentBinlogs, specialGroupID, planFieldID int64) bool {
	if segment == nil {
		return false
	}
	if specialGroupID > 0 && segment.GetClusterGroupId() == specialGroupID {
		return false
	}
	return hasVectorClusterOwnershipWithHint(schema, segment, planFieldID)
}

func attachCompactionClusterRows(ctx context.Context, segment *datapb.CompactionSegmentBinlogs, schema *schemapb.CollectionSchema, reader storage.RecordReader, openErr error, opts []storage.RwOption) (storage.RecordReader, error) {
	if openErr != nil {
		return nil, openErr
	}
	hintFieldID := clusterKeyFieldHintFromCtx(ctx)
	if !hasNormalVectorClusterOwnershipWithHint(schema, segment, specialClusterGroupIDFromCtx(ctx), hintFieldID) {
		return reader, nil
	}
	clusterFieldID := resolveSegmentClusterFieldIDWithHint(schema, segment, hintFieldID)
	if clusterFieldID <= 0 || segment.GetClusterGroupId() <= 0 {
		reader.Close()
		return nil, merr.WrapErrDataIntegrityMsg("incomplete cluster ownership on compaction segment %d", segment.GetSegmentID())
	}
	cfg := storage.GetStorageConfig(opts...)
	root := cfg.GetRootPath()
	base := ""
	if manifest := segment.GetManifest(); manifest != "" {
		var err error
		base, _, err = packed.UnmarshalManifestPath(manifest)
		if err != nil {
			reader.Close()
			return nil, err
		}
	}
	paths, rows, err := packed.NewStatsResolver(segment.GetManifest(), cfg).
		WithVectorClusterLogs(segment.GetVectorClusterLogs()).
		VectorClusterLogs(clusterFieldID, root, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID())
	if err != nil {
		reader.Close()
		return nil, err
	}
	if !metautil.MatchesVectorClusterLogPaths(root, base, segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), clusterFieldID, paths) {
		reader.Close()
		return nil, merr.WrapErrDataIntegrityMsg("foreign row statistics for segment %d", segment.GetSegmentID())
	}
	wrapped, err := storage.WithVectorClusterLogReader(ctx, reader, clusterFieldID, segment.GetClusterGroupId(), paths, rows, opts...)
	if err != nil {
		reader.Close()
	}
	return wrapped, err
}

func newTextDecodedCompactionSegmentRecordReader(
	ctx context.Context,
	segment *datapb.CompactionSegmentBinlogs,
	schema *schemapb.CollectionSchema,
	storageConfig *indexpb.StorageConfig,
	textColumnConfigs []packed.TextColumnConfig,
	opts ...storage.RwOption,
) (storage.RecordReader, map[int64]struct{}, error) {
	if segment.GetManifest() == "" || len(textColumnConfigs) == 0 {
		return newCompactionSegmentRecordReader(ctx, segment, schema, storageConfig, opts...)
	}
	existingFields, err := compactionSegmentStorageFields(ctx, segment, schema, storageConfig)
	if err != nil {
		return nil, nil, err
	}
	readSchema := compactionReadSchema(schema, existingFields)
	reader, err := storage.NewTextDecodedManifestRecordReader(
		ctx,
		segment.GetManifest(),
		readSchema,
		textColumnConfigs,
		append(opts, storage.WithPresentFields(existingFields))...,
	)
	reader, err = attachCompactionClusterRows(ctx, segment, schema, reader, err, opts)
	return reader, existingFields, err
}

func compactionSegmentStorageFields(ctx context.Context, segment *datapb.CompactionSegmentBinlogs, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig) (map[int64]struct{}, error) {
	if segment.GetManifest() != "" {
		return packed.GetManifestFieldIDs(segment.GetManifest(), storageConfig)
	}
	if segment.GetStorageVersion() == storage.StorageV1 {
		return compactionSegmentBinlogFields(segment), nil
	}
	// Packed binlogs written by 2.6.0/2.6.1 carry no ChildFields and key FieldID
	// by column group; the stored fields then come from the file footers.
	fieldBinlogs := make([]*datapb.FieldBinlog, 0, len(segment.GetFieldBinlogs()))
	for _, fieldBinlog := range lo.Compact(segment.GetFieldBinlogs()) {
		fieldBinlogs = append(fieldBinlogs, proto.Clone(fieldBinlog).(*datapb.FieldBinlog))
	}
	rootPath := ""
	if storageConfig != nil {
		rootPath = storageConfig.GetRootPath()
	}
	if err := binlog.DecompressBinLogWithRootPath(rootPath, storage.InsertBinlog,
		segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), fieldBinlogs); err != nil {
		return nil, err
	}
	return storage.PackedBinlogPresentFields(ctx, fieldBinlogs, schema,
		storage.WithCollectionID(segment.GetCollectionID()),
		storage.WithStorageConfig(storageConfig))
}

// compactionSegmentBinlogFields returns the fields of StorageV1 binlogs, whose
// FieldID is the field id.
func compactionSegmentBinlogFields(segment *datapb.CompactionSegmentBinlogs) map[int64]struct{} {
	fields := make(map[int64]struct{})
	for _, fieldBinlog := range segment.GetFieldBinlogs() {
		if len(fieldBinlog.GetChildFields()) == 0 {
			fields[fieldBinlog.GetFieldID()] = struct{}{}
			continue
		}
		for _, childFieldID := range fieldBinlog.GetChildFields() {
			fields[childFieldID] = struct{}{}
		}
	}
	return fields
}

func collectionSchemaFields(schema *schemapb.CollectionSchema) map[int64]struct{} {
	fields := make(map[int64]struct{}, typeutil.GetTotalFieldsNum(schema))
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		fields[field.GetFieldID()] = struct{}{}
	}
	return fields
}

func droppedSchemaFieldIDs(schema *schemapb.CollectionSchema, existingFields map[int64]struct{}) []int64 {
	targetFields := collectionSchemaFields(schema)
	dropped := make([]int64, 0)
	for fieldID := range existingFields {
		if fieldID < common.StartOfUserFieldID {
			continue
		}
		if _, ok := targetFields[fieldID]; !ok {
			dropped = append(dropped, fieldID)
		}
	}
	sort.Slice(dropped, func(i, j int) bool { return dropped[i] < dropped[j] })
	return dropped
}

func newCompactionSegmentRecordReaderWithFields(ctx context.Context, segment *datapb.CompactionSegmentBinlogs, schema *schemapb.CollectionSchema, storageConfig *indexpb.StorageConfig, existingFields map[int64]struct{}, opts ...storage.RwOption) (storage.RecordReader, map[int64]struct{}, error) {
	readSchema := compactionReadSchema(schema, existingFields)

	if segment.GetManifest() != "" {
		// existingFields is already the manifest's physically-present field set
		// (compactionSegmentStorageFields called GetManifestFieldIDs on the same
		// manifest); hand it over so the reader does not re-open the manifest.
		reader, err := storage.NewManifestRecordReader(ctx, segment.GetManifest(), readSchema,
			append(opts, storage.WithPresentFields(existingFields))...)
		reader, err = attachCompactionClusterRows(ctx, segment, schema, reader, err, opts)
		return reader, existingFields, err
	}

	// Keep the complete packed path vector: V2 file metadata addresses column
	// groups by path index, and the packed reader projects readSchema internally.
	// V1 binlogs are independent per-field files and must still be filtered because
	// its reader does not safely ignore blobs whose field is absent from readSchema.
	fieldBinlogs := lo.Compact(segment.GetFieldBinlogs())
	if segment.GetStorageVersion() == storage.StorageV1 {
		fieldBinlogs = filterV1CompactionFieldBinlogs(fieldBinlogs, collectionSchemaFields(readSchema))
	}
	rootPath := ""
	if storageConfig != nil {
		rootPath = storageConfig.GetRootPath()
	}
	if err := binlog.DecompressBinLogWithRootPath(rootPath, storage.InsertBinlog,
		segment.GetCollectionID(), segment.GetPartitionID(), segment.GetSegmentID(), fieldBinlogs); err != nil {
		return nil, nil, err
	}

	// existingFields is the segment's physically-present field set. Packed
	// readers use it instead of reading the footers again; the V1 reader,
	// whose binlogs were filtered to the read schema above, uses it to see
	// struct sub-fields that were dropped since the segment was written.
	opts = append(opts, storage.WithPresentFields(existingFields))
	reader, err := storage.NewBinlogRecordReader(ctx, fieldBinlogs, readSchema, opts...)
	reader, err = attachCompactionClusterRows(ctx, segment, schema, reader, err, opts)
	return reader, existingFields, err
}

func compactionReadSchema(schema *schemapb.CollectionSchema, existingFields map[int64]struct{}) *schemapb.CollectionSchema {
	if schema == nil {
		return nil
	}
	readSchema := proto.Clone(schema).(*schemapb.CollectionSchema)

	fields := make([]*schemapb.FieldSchema, 0, len(readSchema.GetFields()))
	for _, field := range readSchema.GetFields() {
		if compactionFieldReadable(field, existingFields) {
			fields = append(fields, field)
		}
	}
	readSchema.Fields = fields

	// Keep all struct children in the logical read schema. The storage reader
	// projects the present subset and fills eligible missing children from it.
	return readSchema
}

// compactionFieldReadable keeps a field in the read schema when it is
// physically present, or when the reader layer can synthesize it (absent
// ordinary fields are reader-filled with default/null). Only function outputs
// missing from storage are excluded: storage cannot synthesize them and the
// RecordMaterializer computes them instead.
func compactionFieldReadable(field *schemapb.FieldSchema, existingFields map[int64]struct{}) bool {
	if _, ok := existingFields[field.GetFieldID()]; ok {
		return true
	}
	return !field.GetIsFunctionOutput()
}

// validateSchemaBumpIntegrity checks the persisted schema against the physical
// field set during schema-bump preflight. Function output ownership is
// represented both by FunctionSchema.OutputFieldIds and
// FieldSchema.IsFunctionOutput, so the two representations must agree and each
// output field must have exactly one owning function.
// Missing children in a partially present struct must be element-nullable.
// Function outputs are top-level fields by schema contract.
func validateSchemaBumpIntegrity(schema *schemapb.CollectionSchema, existingFields map[int64]struct{}) (map[int64]struct{}, error) {
	declaredFunctionOutputs := make(map[int64]struct{})
	outputOwners := make(map[int64]int)
	topLevelFields := make(map[int64]*schemapb.FieldSchema, len(schema.GetFields()))
	for _, field := range schema.GetFields() {
		topLevelFields[field.GetFieldID()] = field
	}

	for functionIndex, functionSchema := range schema.GetFunctions() {
		for _, outputFieldID := range functionSchema.GetOutputFieldIds() {
			if ownerIndex, duplicate := outputOwners[outputFieldID]; duplicate {
				if ownerIndex == functionIndex {
					return nil, merr.WrapErrDataIntegrityMsg(
						"function %s declares output field %d more than once",
						functionSchema.GetName(), outputFieldID)
				}
				return nil, merr.WrapErrDataIntegrityMsg(
					"function output field %d is declared by both function %s and function %s",
					outputFieldID, schema.GetFunctions()[ownerIndex].GetName(), functionSchema.GetName())
			}
			outputOwners[outputFieldID] = functionIndex
			declaredFunctionOutputs[outputFieldID] = struct{}{}
			field, ok := topLevelFields[outputFieldID]
			if !ok {
				if typeutil.GetField(schema, outputFieldID) != nil {
					return nil, merr.WrapErrDataIntegrityMsg(
						"function %s output field %d must be a top-level field",
						functionSchema.GetName(), outputFieldID)
				}
				return nil, merr.WrapErrDataIntegrityMsg(
					"function %s output field %d not found in persisted schema",
					functionSchema.GetName(), outputFieldID)
			}
			if !field.GetIsFunctionOutput() {
				return nil, merr.WrapErrDataIntegrityMsg(
					"function %s output field %d is not marked as a function output",
					functionSchema.GetName(), outputFieldID)
			}
		}
	}

	for _, field := range schema.GetFields() {
		if !field.GetIsFunctionOutput() {
			continue
		}
		if _, hasProducer := declaredFunctionOutputs[field.GetFieldID()]; !hasProducer {
			return nil, merr.WrapErrDataIntegrityMsg(
				"function output field %d has no producing function", field.GetFieldID())
		}
	}

	for _, structField := range schema.GetStructArrayFields() {
		presentChildren := 0
		missingRequired := false
		for _, childField := range structField.GetFields() {
			if childField.GetIsFunctionOutput() {
				return nil, merr.WrapErrDataIntegrityMsg(
					"struct array field %d child field %d cannot be a function output",
					structField.GetFieldID(), childField.GetFieldID())
			}
			if _, present := existingFields[childField.GetFieldID()]; present {
				presentChildren++
			} else if !childField.GetElementNullable() {
				missingRequired = true
			}
		}
		if presentChildren != 0 && missingRequired {
			return nil, merr.WrapErrDataIntegrityMsg(
				"struct array field %d is partially present: %d of %d children exist",
				structField.GetFieldID(), presentChildren, len(structField.GetFields()))
		}
	}

	return declaredFunctionOutputs, nil
}

func filterV1CompactionFieldBinlogs(fieldBinlogs []*datapb.FieldBinlog, readFields map[int64]struct{}) []*datapb.FieldBinlog {
	filtered := make([]*datapb.FieldBinlog, 0, len(fieldBinlogs))
	for _, fieldBinlog := range fieldBinlogs {
		if fieldBinlog == nil {
			continue
		}
		if _, ok := readFields[fieldBinlog.GetFieldID()]; ok {
			filtered = append(filtered, fieldBinlog)
		}
	}
	return filtered
}

type EntityFilter struct {
	deletedPkTs map[interface{}]typeutil.Timestamp // pk2ts
	ttl         int64                              // nanoseconds
	currentTime time.Time

	expiredCount int
	deletedCount int
}

func newEntityFilter(deletedPkTs map[interface{}]typeutil.Timestamp, ttl int64, currTime time.Time) *EntityFilter {
	if deletedPkTs == nil {
		deletedPkTs = make(map[interface{}]typeutil.Timestamp)
	}
	return &EntityFilter{
		deletedPkTs: deletedPkTs,
		ttl:         ttl,
		currentTime: currTime,
	}
}

func (filter *EntityFilter) Filtered(pk any, ts typeutil.Timestamp) bool {
	if filter.isEntityDeleted(pk, ts) {
		filter.deletedCount++
		return true
	}

	// Filtering expired entity
	if filter.isEntityExpired(ts) {
		filter.expiredCount++
		return true
	}
	return false
}

func (filter *EntityFilter) GetExpiredCount() int {
	return filter.expiredCount
}

func (filter *EntityFilter) GetDeletedCount() int {
	return filter.deletedCount
}

func (filter *EntityFilter) GetDeltalogDeleteCount() int {
	return len(filter.deletedPkTs)
}

func (filter *EntityFilter) GetMissingDeleteCount() int {
	diff := filter.GetDeltalogDeleteCount() - filter.GetDeletedCount()
	if diff <= 0 {
		diff = 0
	}
	return diff
}

func (filter *EntityFilter) isEntityDeleted(pk interface{}, pkTs typeutil.Timestamp) bool {
	if deleteTs, ok := filter.deletedPkTs[pk]; ok {
		// insert task and delete task has the same ts when upsert
		// here should be < instead of <=
		// to avoid the upsert data to be deleted after compact
		if pkTs < deleteTs {
			return true
		}
	}
	return false
}

func (filter *EntityFilter) isEntityExpired(entityTs typeutil.Timestamp) bool {
	// entity expire is not enabled if duration <= 0
	if filter.ttl <= 0 {
		return false
	}
	entityTime, _ := tsoutil.ParseTS(entityTs)

	// this dur can represents 292 million years before or after 1970, enough for milvus
	// ttl calculation
	dur := filter.currentTime.UnixMilli() - entityTime.UnixMilli()

	// filter.ttl is nanoseconds
	return filter.ttl/int64(time.Millisecond) <= dur
}

func getTTLFieldID(schema *schemapb.CollectionSchema) int64 {
	ttlFieldName := ""
	for _, pair := range schema.GetProperties() {
		if pair.GetKey() == common.CollectionTTLFieldKey {
			ttlFieldName = pair.GetValue()
			break
		}
	}
	if ttlFieldName == "" {
		return -1
	}
	for _, field := range schema.GetFields() {
		if field.GetName() == ttlFieldName && field.GetDataType() == schemapb.DataType_Timestamptz {
			return field.GetFieldID()
		}
	}
	return -1
}

// readCompactionScalarValue extracts a single row value from an Arrow scalar column,
// preserving null and default-value semantics for PK, TTL, and scalar clustering keys.
func readCompactionScalarValue(column arrow.Array, field *schemapb.FieldSchema, row int) (any, error) {
	if column == nil {
		return nil, merr.WrapErrServiceInternalMsg("missing required column for field %d in compaction", field.GetFieldID())
	}
	if column.IsNull(row) {
		if !field.GetNullable() && field.GetDefaultValue() != nil {
			return storage.GetDefaultValue(field), nil
		}
		return nil, nil
	}
	switch column := column.(type) {
	case *array.Boolean:
		return column.Value(row), nil
	case *array.Int8:
		return column.Value(row), nil
	case *array.Int16:
		return column.Value(row), nil
	case *array.Int32:
		return column.Value(row), nil
	case *array.Int64:
		return column.Value(row), nil
	case *array.Float32:
		return column.Value(row), nil
	case *array.Float64:
		return column.Value(row), nil
	case *array.String:
		return column.Value(row), nil
	default:
		return nil, merr.WrapErrServiceInternalMsg("unsupported compaction scalar column %T", column)
	}
}
