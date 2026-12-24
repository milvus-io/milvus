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
	"io"
	"math"
	"slices"
	"strings"

	"github.com/apache/arrow/go/v17/arrow/array"
	"github.com/cockroachdb/errors"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/retry"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// ManifestStatsColumnGroup describes one physical column group from a StorageV3
// manifest when recomputing Statistics in a single scan pass.
type ManifestStatsColumnGroup struct {
	Format        string
	FieldIDs      []int64
	FallbackBytes int64
}

// ManifestStatsInput supplies the copied StorageV3 manifest metadata needed by
// ComputeManifestSegmentStats.
type ManifestStatsInput struct {
	ManifestPath       string
	Schema             *schemapb.CollectionSchema
	StorageConfig      *indexpb.StorageConfig
	PluginContext      *indexcgopb.StoragePluginContext
	CollectionID       int64
	BufferSize         int64
	ColumnGroups       []ManifestStatsColumnGroup
	DeltaFiles         []string
	StatsBlobSize      int64
	InsertFileCount    int64
	DeltaFileCount     int64
	FallbackDeltaRows  int64
	FallbackDeltaBytes int64
}

// ComputeManifestSegmentStats scans the physically materialized columns and
// delta files of a StorageV3 segment once to reconstruct exact datapb.Statistics
// (uncompressed insert/group/delta sizes, timestamp bounds & quantiles, per-field
// null counts, VectorArray valid element counts, formats, and load resources).
// Used when restoring legacy pre-Stats snapshots so restore does not depend on
// potentially stale protobuf FieldBinlog arrays.
func ComputeManifestSegmentStats(ctx context.Context, input ManifestStatsInput) (*datapb.Statistics, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if input.ManifestPath == "" {
		return nil, merr.WrapErrParameterInvalidMsg("manifest path is required to recompute segment stats")
	}
	if input.Schema == nil {
		return nil, merr.WrapErrParameterInvalidMsg("collection schema is required to recompute segment stats")
	}

	bufferSize := input.BufferSize
	if bufferSize <= 0 {
		bufferSize = packed.DefaultReadBufferSize
	}

	pluginContext := input.PluginContext
	if pluginContext == nil {
		_, pluginContext = binlogReaderEncryption(input.Schema, &rwOptions{collectionID: input.CollectionID})
	}
	stats := &datapb.Statistics{}

	if len(input.ColumnGroups) > 0 || input.InsertFileCount > 0 {
		if err := computeManifestInsertStats(ctx, input, bufferSize, pluginContext, stats); err != nil {
			return nil, err
		}
	}

	if input.StatsBlobSize > 0 {
		stats.StatsBinlogSize = capStatsSize(stats.GetInsertBinlogSize(), 0, input.StatsBlobSize)
	}

	if len(input.DeltaFiles) > 0 || input.DeltaFileCount > 0 {
		if err := computeManifestDeltaStats(ctx, input, bufferSize, pluginContext, stats); err != nil {
			return nil, err
		}
	}

	return stats, nil
}

func computeManifestInsertStats(
	ctx context.Context,
	input ManifestStatsInput,
	bufferSize int64,
	pluginContext *indexcgopb.StoragePluginContext,
	stats *datapb.Statistics,
) error {
	present, err := resolveManifestPresentFields(input)
	if err != nil {
		return err
	}

	fullSchema := ensureSystemFieldsForStats(input.Schema)
	presentSchema, err := filterSchemaToPresentFields(fullSchema, present)
	if err != nil {
		return err
	}

	allPresentFields := typeutil.GetAllFieldSchemas(presentSchema)
	presentSchemaFieldIDs := make(map[int64]struct{}, len(allPresentFields))
	fieldBytes := make(map[int64]int64, len(allPresentFields))
	missing := make(map[int64]bool)
	nullCounts := make(map[int64]int64, len(allPresentFields))
	for _, field := range allPresentFields {
		fID := field.GetFieldID()
		presentSchemaFieldIDs[fID] = struct{}{}
		nullCounts[fID] = 0
	}

	var (
		validElementCounts  map[int64]int64
		validElementUnknown map[int64]struct{}
		tsFrom              uint64 = math.MaxUint64
		tsTo                uint64
		tsSketch            timestampQuantileSketch
	)

	if len(allPresentFields) > 0 {
		var opts []RwOption
		// Native SegmentReader does not accept StoragePluginContext and rejects
		// CMEK keys with ErrOperationNotSupported, so only resolve TEXT LOBs
		// when no encryption context is active.
		if pluginContext == nil && slices.ContainsFunc(allPresentFields, func(field *schemapb.FieldSchema) bool {
			return field.GetDataType() == schemapb.DataType_Text
		}) {
			opts = append(opts, WithResolveTextLob())
		}
		reader, err := NewRecordReaderFromManifest(
			input.ManifestPath,
			presentSchema,
			bufferSize,
			input.StorageConfig,
			pluginContext,
			opts...,
		)
		if err != nil {
			return merr.Wrap(err, "failed to open manifest reader for stats recomputation")
		}
		closed := false
		defer func() {
			if !closed {
				_ = reader.Close()
			}
		}()

		for {
			if err := ctx.Err(); err != nil {
				return err
			}
			rec, err := reader.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				return merr.Wrap(err, "failed to read manifest batch for stats recomputation")
			}
			for _, field := range allPresentFields {
				fID := field.GetFieldID()
				col, ok := TryRecordColumn(rec, fID)
				if !ok || col == nil {
					missing[fID] = true
					continue
				}
				nullCounts[fID] += int64(col.NullN())
				colBytes := calculateActualDataSize(col)
				if colBytes > math.MaxInt64 {
					fieldBytes[fID] = math.MaxInt64
				} else {
					fieldBytes[fID] = addSaturatedInt64Val(fieldBytes[fID], int64(colBytes))
				}
			}
			validElementCounts, validElementUnknown = CollectVectorArrayValidElements(
				presentSchema,
				rec,
				validElementCounts,
				validElementUnknown,
			)
			if rawTS, ok := TryRecordColumn(rec, common.TimeStampField); ok {
				if tsCol, ok := rawTS.(*array.Int64); ok && tsCol != nil {
					for i := 0; i < tsCol.Len(); i++ {
						if tsCol.IsNull(i) {
							continue
						}
						v := tsCol.Value(i)
						if v < 0 {
							continue
						}
						u := uint64(v)
						if u < tsFrom {
							tsFrom = u
						}
						if u > tsTo {
							tsTo = u
						}
						tsSketch.add(v)
					}
				}
			}
		}

		closed = true
		if err := reader.Close(); err != nil {
			return merr.Wrap(err, "failed to close manifest reader after stats recomputation")
		}
	}

	if input.InsertFileCount > 0 {
		stats.InsertBinlogCount = input.InsertFileCount
	}
	if len(nullCounts) > 0 {
		stats.NullCounts = nullCounts
	}
	if len(validElementCounts) > 0 {
		stats.ValidElementCounts = validElementCounts
	}
	if tsFrom != math.MaxUint64 {
		stats.TimestampFrom = tsFrom
	}
	stats.TimestampTo = tsTo
	stats.TimestampQuantiles = tsSketch.quantiles(tsTo)

	var totalInsertBytes int64
	if len(input.ColumnGroups) > 0 {
		formatSet := make(map[string]struct{}, len(input.ColumnGroups))
		groups := make([]*datapb.ColumnGroupStatistics, 0, len(input.ColumnGroups))
		allGroupsComplete := true
		for i, cg := range input.ColumnGroups {
			if f := strings.TrimSpace(cg.Format); f != "" {
				formatSet[f] = struct{}{}
			}
			var groupBytes int64
			var sizes map[int64]int64
			if len(cg.FieldIDs) > 1 {
				sizes = make(map[int64]int64, len(cg.FieldIDs))
			}
			if len(cg.FieldIDs) > 0 {
				allFieldsRead := true
				for _, fID := range cg.FieldIDs {
					if _, ok := presentSchemaFieldIDs[fID]; !ok {
						allFieldsRead = false
						sizes = nil
						continue
					}
					// Only publish a breakdown from a complete scan. A fallback
					// file size cannot be attributed to individual fields.
					n, measured := fieldBytes[fID]
					if !measured || missing[fID] || n >= math.MaxInt64-groupBytes {
						sizes = nil
					} else if sizes != nil {
						sizes[fID] = n
					}
					addSaturatedInt64(&groupBytes, n)
				}
				if !allFieldsRead && cg.FallbackBytes > groupBytes {
					groupBytes = cg.FallbackBytes
				}
			} else {
				groupBytes = cg.FallbackBytes
			}
			addSaturatedInt64(&totalInsertBytes, groupBytes)
			if len(cg.FieldIDs) == 0 || groupBytes <= 0 {
				allGroupsComplete = false
				continue
			}
			fieldIDs := slices.Clone(cg.FieldIDs)
			slices.Sort(fieldIDs)
			groups = append(groups, &datapb.ColumnGroupStatistics{
				GroupId:          int64(i),
				FieldIds:         fieldIDs,
				MemorySize:       groupBytes,
				FieldMemorySizes: sizes,
			})
		}
		if len(formatSet) > 0 {
			formats := make([]string, 0, len(formatSet))
			for f := range formatSet {
				formats = append(formats, f)
			}
			slices.Sort(formats)
			stats.Formats = formats
		}
		if allGroupsComplete && len(groups) == len(input.ColumnGroups) {
			stats.LoadResource = &datapb.LoadResourceStatistics{ColumnGroups: groups}
		}
	} else {
		for _, n := range fieldBytes {
			addSaturatedInt64(&totalInsertBytes, n)
		}
	}

	if totalInsertBytes > 0 {
		stats.InsertBinlogSize = capStatsSize(0, 0, totalInsertBytes)
	}
	return nil
}

func computeManifestDeltaStats(
	ctx context.Context,
	input ManifestStatsInput,
	bufferSize int64,
	pluginContext *indexcgopb.StoragePluginContext,
	stats *datapb.Statistics,
) error {
	deltaCount := int64(len(input.DeltaFiles))
	if input.DeltaFileCount > deltaCount {
		deltaCount = input.DeltaFileCount
	}
	stats.DeltaBinlogCount = deltaCount

	fallback := func() {
		if input.FallbackDeltaRows > 0 {
			stats.DeleteNumRows = input.FallbackDeltaRows
		}
		if input.FallbackDeltaBytes > 0 {
			stats.DeltaBinlogSize = capStatsSize(stats.GetInsertBinlogSize(), stats.GetStatsBinlogSize(), input.FallbackDeltaBytes)
		}
	}

	if len(input.DeltaFiles) == 0 {
		fallback()
		return nil
	}

	pkField, err := typeutil.GetPrimaryFieldSchema(input.Schema)
	if err != nil || pkField == nil {
		fallback()
		return nil
	}

	var (
		deleteRows  int64
		deltaBytes  int64
		deltaTsFrom uint64
		deltaTsTo   uint64
	)

	err = retry.Do(ctx, func() error {
		var scanErr error
		deleteRows, deltaBytes, deltaTsFrom, deltaTsTo, scanErr = scanManifestDeltas(
			ctx, input, pkField.GetDataType(), bufferSize, pluginContext,
		)
		if scanErr == nil {
			return nil
		}
		if ctx.Err() != nil {
			return retry.Unrecoverable(ctx.Err())
		}
		if isRetryableDeltaStatsErr(scanErr) {
			return scanErr
		}
		return retry.Unrecoverable(scanErr)
	}, retry.Attempts(3))
	if err != nil {
		if errors.Is(err, merr.ErrOperationNotSupported) || errors.Is(err, merr.ErrServiceUnimplemented) {
			mlog.Warn(ctx, "delta reader unsupported for stats recomputation, falling back to manifest delta metadata",
				mlog.String("manifestPath", input.ManifestPath),
				mlog.Err(err))
			fallback()
			return nil
		}
		return err
	}

	if deleteRows > 0 {
		stats.DeleteNumRows = deleteRows
	} else if input.FallbackDeltaRows > 0 {
		stats.DeleteNumRows = input.FallbackDeltaRows
	}
	if deltaBytes > 0 {
		stats.DeltaBinlogSize = capStatsSize(stats.GetInsertBinlogSize(), stats.GetStatsBinlogSize(), deltaBytes)
	} else if input.FallbackDeltaBytes > 0 {
		stats.DeltaBinlogSize = capStatsSize(stats.GetInsertBinlogSize(), stats.GetStatsBinlogSize(), input.FallbackDeltaBytes)
	}
	if deltaTsFrom != math.MaxUint64 {
		stats.DeltaTimestampFrom = deltaTsFrom
	}
	stats.DeltaTimestampTo = deltaTsTo
	return nil
}

func scanManifestDeltas(
	ctx context.Context,
	input ManifestStatsInput,
	pkType schemapb.DataType,
	bufferSize int64,
	pluginContext *indexcgopb.StoragePluginContext,
) (deleteRows, deltaBytes int64, deltaTsFrom, deltaTsTo uint64, err error) {
	deltaTsFrom = math.MaxUint64
	reader, err := NewDeltalogReader(
		ctx,
		pkType,
		input.DeltaFiles,
		WithVersion(StorageV3),
		WithStorageConfig(input.StorageConfig),
		WithBufferSize(bufferSize),
		WithPluginContext(pluginContext),
	)
	if err != nil {
		return 0, 0, math.MaxUint64, 0, err
	}
	closed := false
	defer func() {
		if !closed {
			_ = reader.Close()
		}
	}()

	for {
		if err := ctx.Err(); err != nil {
			return 0, 0, math.MaxUint64, 0, err
		}
		rec, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, 0, math.MaxUint64, 0, err
		}
		addSaturatedInt64(&deleteRows, int64(rec.Len()))
		if pkCol, ok := TryRecordColumn(rec, 0); ok && pkCol != nil {
			n := calculateActualDataSize(pkCol)
			if n > math.MaxInt64 {
				deltaBytes = math.MaxInt64
			} else {
				addSaturatedInt64(&deltaBytes, int64(n))
			}
		}
		if tsCol, ok := TryRecordColumn(rec, common.TimeStampField); ok && tsCol != nil {
			n := calculateActualDataSize(tsCol)
			if n > math.MaxInt64 {
				deltaBytes = math.MaxInt64
			} else {
				addSaturatedInt64(&deltaBytes, int64(n))
			}
			if tsArr, ok := tsCol.(*array.Int64); ok {
				for i := 0; i < tsArr.Len(); i++ {
					if tsArr.IsNull(i) {
						continue
					}
					v := tsArr.Value(i)
					if v < 0 {
						continue
					}
					u := uint64(v)
					if u < deltaTsFrom {
						deltaTsFrom = u
					}
					if u > deltaTsTo {
						deltaTsTo = u
					}
				}
			}
		}
	}

	closed = true
	if err := reader.Close(); err != nil {
		return 0, 0, math.MaxUint64, 0, err
	}
	return deleteRows, deltaBytes, deltaTsFrom, deltaTsTo, nil
}

func isRetryableDeltaStatsErr(err error) bool {
	return merr.IsRetryableErr(err) ||
		merr.IsCanceledOrTimeout(err) ||
		errors.Is(err, packed.ErrLoonTransient)
}

func resolveManifestPresentFields(input ManifestStatsInput) (map[FieldID]struct{}, error) {
	if len(input.ColumnGroups) > 0 {
		allNamed := true
		present := make(map[FieldID]struct{})
		for _, cg := range input.ColumnGroups {
			if len(cg.FieldIDs) == 0 {
				allNamed = false
				break
			}
			for _, fID := range cg.FieldIDs {
				present[fID] = struct{}{}
			}
		}
		if allNamed && len(present) > 0 {
			return present, nil
		}
	}
	return packed.GetManifestFieldIDs(input.ManifestPath, input.StorageConfig)
}

func ensureSystemFieldsForStats(schema *schemapb.CollectionSchema) *schemapb.CollectionSchema {
	cloned := proto.Clone(schema).(*schemapb.CollectionSchema)
	var hasRowID, hasTS bool
	for _, f := range cloned.GetFields() {
		switch f.GetFieldID() {
		case common.RowIDField:
			hasRowID = true
		case common.TimeStampField:
			hasTS = true
		}
	}
	if !hasRowID {
		cloned.Fields = append(cloned.Fields, &schemapb.FieldSchema{
			FieldID:  common.RowIDField,
			Name:     common.RowIDFieldName,
			DataType: schemapb.DataType_Int64,
		})
	}
	if !hasTS {
		cloned.Fields = append(cloned.Fields, &schemapb.FieldSchema{
			FieldID:  common.TimeStampField,
			Name:     common.TimeStampFieldName,
			DataType: schemapb.DataType_Int64,
		})
	}
	return cloned
}

func addSaturatedInt64Val(base, delta int64) int64 {
	if delta <= 0 {
		return base
	}
	if base > math.MaxInt64-delta {
		return math.MaxInt64
	}
	return base + delta
}

func addSaturatedInt64(dst *int64, delta int64) {
	*dst = addSaturatedInt64Val(*dst, delta)
}

func capStatsSize(otherA, otherB, value int64) int64 {
	if value <= 0 {
		return 0
	}
	limit := int64(math.MaxInt64)
	if otherA > 0 {
		limit -= otherA
	}
	if otherB > 0 {
		if otherB >= limit {
			return 0
		}
		limit -= otherB
	}
	if value > limit {
		return limit
	}
	return value
}

// timestampQuantileSketch tracks 20/40/60/80/100 timestamp percentiles in
// bounded memory (~1 MiB max) without randomness. Segments up to 131,071 rows
// retain every row timestamp; larger segments deterministically double the
// sampling stride so every retained sample represents the exact same number of
// rows without recency bias.
const timestampQuantileSketchMaxSamples = 1 << 17 // 131,072 (~1 MiB)

type timestampQuantileSketch struct {
	samples []int64
	stride  int64
	seen    int64
}

func (s *timestampQuantileSketch) add(ts int64) {
	if s.stride <= 0 {
		s.stride = 1
	}
	s.seen++
	if s.seen%s.stride != 0 {
		return
	}
	s.samples = append(s.samples, ts)
	if len(s.samples) >= timestampQuantileSketchMaxSamples {
		w := 0
		for i := 1; i < len(s.samples); i += 2 {
			s.samples[w] = s.samples[i]
			w++
		}
		s.samples = s.samples[:w]
		s.stride *= 2
	}
}

func (s *timestampQuantileSketch) quantiles(exactMax uint64) []int64 {
	if len(s.samples) == 0 {
		return nil
	}
	slices.Sort(s.samples)
	n := len(s.samples)
	marks := []float64{0.2, 0.4, 0.6, 0.8, 1.0}
	out := make([]int64, len(marks))
	for i, p := range marks {
		idx := int(math.Ceil(p*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		out[i] = s.samples[idx]
	}
	if exactMax > 0 {
		out[len(out)-1] = int64(exactMax)
	}
	return out
}
