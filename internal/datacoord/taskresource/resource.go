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

package taskresource

import (
	"context"
	"math"
	"slices"
	"sync/atomic"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/fieldsize"
	"github.com/milvus-io/milvus/internal/datacoord/meta"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/taskcommon"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// This file is the only place DataCoord prices a task in CPU and memory. Every
// task family calls one of the formulas below from GetTaskResource(); the
// worker never recomputes, it books whatever the request carries.
//
// CPU is a request, not a reservation: it only ranks candidate workers.
// Memory is what a worker can refuse a task for. Both are floored so that a
// task whose inputs could not be resolved is still placed as costing
// something, never as free.
//
// Every answer is placeable, including fallbacks for unresolved metadata.
// These are scheduling estimates, not physical memory limits. The formulas
// name the worker allocations they model; expansion factors and the minimum
// charge provide headroom. In particular, missing segment statistics use
// average row widths, and streaming readers can exceed their nominal buffers
// when decoding a large row group or TEXT LOB values. The worker books the
// estimate against its task capacity.
//
// Snapshot imports reserve memory from the node allocator. NodeMemoryBounded
// lets the picker apply that constraint before sending the estimate.

func DefaultCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceDefaultCPU.GetAsInt64(), 1)
}

func ScalarIndexCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceScalarIndexCPU.GetAsInt64(), 1)
}

func MixCompactionCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceMixCompactionCPU.GetAsInt64(), 1)
}

func ClusteringCompactionCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceClusteringCompactionCPU.GetAsInt64(), 1)
}

func L0CompactionCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceL0CompactionCPU.GetAsInt64(), 1)
}

func ExternalRefreshCPU() int64 {
	return max(paramtable.Get().DataCoordCfg.TaskResourceExternalRefreshCPU.GetAsInt64(), 1)
}

// ClampMemory charges at least one byte, including when the configured floor is zero.
func ClampMemory(memory int64) int64 {
	return max(memory, paramtable.Get().DataCoordCfg.TaskResourceMinTaskMemory.GetAsSize(), 1)
}

func scaled(size int64, factor float64) int64 {
	value := float64(size) * factor
	if value >= float64(math.MaxInt64) {
		return math.MaxInt64
	}
	return int64(value)
}

// Default is the answer when a task's inputs are gone for good: a
// segment dropped between enqueue and dispatch, a job no longer in meta. Such
// a task has no real worker demand. Index tasks retire on the coordinator
// before placement; other families can retire through CreateTaskOnWorker. The
// floor remains subject to memory admission and need not fit a full worker.
//
// It is NOT the answer for inputs that are merely still resolving (a schema
// not cached yet after a restart). Those are priced at an upper bound on the
// task instead, because the task is real, will run, and books on the worker
// exactly what it was placed on. See index.Task.GetTaskResource.
func Default() taskcommon.Resource {
	return taskcommon.Resource{CPU: DefaultCPU(), Memory: ClampMemory(0)}
}

// SegmentMaxSizeBytes returns the configured target segment byte budget.
func SegmentMaxSizeBytes() int64 {
	return paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
}

// BoundedSegmentBasis returns t = min(dataSize, outputSegmentSize), falling back
// to the target when input is unknown and to the configured target when absent.
func BoundedSegmentBasis(dataSize, maxSegmentSize int64) int64 {
	bound := maxSegmentSize
	if bound <= 0 {
		bound = SegmentMaxSizeBytes()
	}
	if dataSize > 0 {
		return min(dataSize, bound)
	}
	return bound
}

// Apply minTaskMemory to one working set before multiplying it for
// admission. Keep the original basis in ReadBasisBytes for worker I/O.
func scaledMemory(basis int64, factor float64) int64 {
	// A configured factor below one must still respect the task minimum.
	minimum := ClampMemory(0)
	return max(minimum, scaled(max(basis, minimum), factor))
}

// Index charges the decoded field without capping it at the segment target.
func Index(fieldSize int64, isVectorIndex bool) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	if isVectorIndex {
		return taskcommon.Resource{
			CPU:    max(cfg.TaskResourceVectorIndexCPU.GetAsInt64(), 1),
			Memory: scaledMemory(fieldSize, cfg.TaskResourceIndexMemoryFactor.GetAsFloat()),
		}
	}
	return taskcommon.Resource{
		CPU:    ScalarIndexCPU(),
		Memory: scaledMemory(fieldSize, cfg.TaskResourceScalarIndexMemoryFactor.GetAsFloat()),
	}
}

// UnresolvedIndex keeps the estimate conservative until the index type is known.
func UnresolvedIndex(size int64) taskcommon.Resource {
	r := Index(size, false)
	r.Memory = max(r.Memory, Index(size, true).Memory)
	return r
}

const dictionaryMemoryFloor = 512 << 20

// DictionaryBuild applies the dictionary floor once to the combined field
// input before scaling it for admission. Readers use the unscaled read basis.
func DictionaryBuild(job indexpb.StatsSubJob, inputSize int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	cpu, factor := &cfg.TaskResourceTextStatsCPU, &cfg.TaskResourceTextStatsMemoryFactor
	if job == indexpb.StatsSubJob_JsonKeyIndexJob {
		cpu, factor = &cfg.TaskResourceJSONKeyStatsCPU, &cfg.TaskResourceJSONKeyStatsMemoryFactor
	}
	return taskcommon.Resource{
		CPU:    max(cpu.GetAsInt64(), 1),
		Memory: scaledMemory(max(inputSize, dictionaryMemoryFloor), factor.GetAsFloat()),
	}
}

// Inline dictionaries share the parent task's factor and minimum, once per task.
func withInlineDictionary(r taskcommon.Resource, schema *schemapb.CollectionSchema, buildJSON bool, factor float64) taskcommon.Resource {
	minimum := scaledMemory(dictionaryMemoryFloor, factor)
	if r.Memory < minimum && (len(StatsTargetFields(schema, indexpb.StatsSubJob_TextIndexJob)) > 0 ||
		(buildJSON && len(StatsTargetFields(schema, indexpb.StatsSubJob_JsonKeyIndexJob)) > 0)) {
		r.Memory = minimum
	}
	return r
}

// FMIndex prices an FM-index build on its modeled peak. The build's peak is
// not a multiple of its field: it holds the text, its suffix array and the
// sampled-SA structures at the same time, which index.EstimateFMIndexBuildPeakBytes
// models allocation by allocation, and that peak is several times the field.
// The scalar slot of the same build is already derived from this peak, so the
// memory estimate uses it too rather than the generic index factor, which would
// under-price it. The peak is computed by the caller because the model lives
// in package index, which depends on this one.
func FMIndex(peakBytes int64) taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    ScalarIndexCPU(),
		Memory: scaledMemory(peakBytes, paramtable.Get().DataCoordCfg.TaskResourceFMIndexMemoryFactor.GetAsFloat()),
	}
}

// Stats prices materialized BM25 fields.
func Stats(inputSize int64) taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    max(paramtable.Get().DataCoordCfg.TaskResourceStatsCPU.GetAsInt64(), 1),
		Memory: scaledMemory(inputSize, paramtable.Get().DataCoordCfg.TaskResourceStatsMemoryFactor.GetAsFloat()),
	}
}

// SortCompaction retains the whole segment, including when run as a stats job.
func SortCompaction(segmentSize int64, schema *schemapb.CollectionSchema, buildJSON bool) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	factor := cfg.TaskResourceSortMemoryFactor.GetAsFloat()
	r := taskcommon.Resource{
		CPU:    max(cfg.TaskResourceSortCPU.GetAsInt64(), 1),
		Memory: scaledMemory(segmentSize, factor),
	}
	return withInlineDictionary(r, schema, buildJSON, factor)
}

// The estimate already includes one input working set. Only its excess
// stays resident in addition to the scaled basis, regardless of the factor.
func compactionMemory(basis, residentBytes int64, factor float64) int64 {
	size := ClampMemory(basis)
	return meta.SaturatingAdd(scaledMemory(size, factor), max(size, residentBytes)-size)
}

func MixCompaction(inputSize, residentBytes, maxSegmentSize int64, schema *schemapb.CollectionSchema, mergeSort bool) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	factor := cfg.TaskResourceMergeSplitMemoryFactor.GetAsFloat()
	if mergeSort {
		factor = cfg.TaskResourceMergeSortMemoryFactor.GetAsFloat()
	}
	basis := BoundedSegmentBasis(inputSize, maxSegmentSize)
	r := taskcommon.Resource{CPU: MixCompactionCPU(), Memory: compactionMemory(basis, residentBytes, factor)}
	if mergeSort {
		return withInlineDictionary(r, schema, false, factor)
	}
	return r
}

// BumpSchemaVersion returns both the scheduling charge and the streaming
// basis. The charge can include a delete map or a dictionary floor, neither
// of which may inflate a reader or writer buffer.
func BumpSchemaVersion(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema, target int64) (taskcommon.Resource, int64) {
	factor := paramtable.Get().DataCoordCfg.TaskResourceBumpSchemaVersionMemoryFactor.GetAsFloat()
	if size, ok := schemaAppendSize(segment, schema); ok {
		if size == 0 {
			return taskcommon.Resource{CPU: MixCompactionCPU(), Memory: ClampMemory(0)}, 0
		}
		basis := BoundedSegmentBasis(size, target)
		return taskcommon.Resource{CPU: MixCompactionCPU(), Memory: scaledMemory(basis, factor)}, basis
	}

	// A replacement rewrite reads one manifest and builds one delete map.
	input := EstimateSegmentSize(segment, schema)
	pk, _ := typeutil.GetPrimaryFieldSchema(schema)
	basis := BoundedSegmentBasis(input, target)
	memory := compactionMemory(basis, DeleteMapBytes(segment, pk.GetDataType()), factor)
	r := taskcommon.Resource{CPU: MixCompactionCPU(), Memory: memory}
	return withInlineDictionary(r, schema, false, factor), basis
}

// schemaAppendSize recognizes a version-only bump (zero) or a projection
// with bounded output widths. Partial group summaries, dropped columns and
// unknown materializations require the full rewrite estimate.
func schemaAppendSize(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema) (int64, bool) {
	rows := segment.GetNumOfRows()
	if rows <= 0 || segment.GetManifestPath() == "" || len(schema.GetStructArrayFields()) != 0 {
		return 0, false
	}
	stats := segment.EnsureStats()
	present := make(map[int64]bool)
	var covered int64
	for _, group := range stats.GetLoadResource().GetColumnGroups() {
		if group.GetMemorySize() <= 0 || len(group.GetFieldIds()) == 0 {
			return 0, false
		}
		covered = meta.SaturatingAdd(covered, group.GetMemorySize())
		for _, id := range group.GetFieldIds() {
			if id >= common.StartOfUserFieldID && typeutil.GetFieldByID(schema, id) == nil {
				return 0, false
			}
			present[id] = true
		}
	}
	pk, err := typeutil.GetPrimaryFieldSchema(schema)
	if err != nil || !present[pk.GetFieldID()] || covered != stats.GetInsertBinlogSize() ||
		(!present[common.RowIDField] && !present[common.TimeStampField]) {
		return 0, false
	}
	var output int64
	for _, field := range schema.GetFields() {
		if common.IsSystemField(field.GetFieldID()) || present[field.GetFieldID()] {
			continue
		}
		size, _, ok := fieldsize.SchemaFieldSize(field, rows)
		if !ok || size <= 0 {
			return 0, false
		}
		output = meta.SaturatingAdd(output, size)
	}
	if output == 0 {
		return 0, true
	}
	// The additive reader uses one RowID or timestamp anchor and only the
	// stored inputs of missing functions. Count shared inputs once.
	input := meta.SaturatingMul(rows, 8)
	seen := make(map[int64]bool)
	for _, fn := range schema.GetFunctions() {
		for _, id := range fn.GetOutputFieldIds() {
			if present[id] {
				continue
			}
			for _, fieldID := range fn.GetInputFieldIds() {
				if present[fieldID] && !seen[fieldID] {
					input = meta.SaturatingAdd(input, EstimateFieldSize(segment, schema, fieldID))
					seen[fieldID] = true
				}
			}
		}
	}
	return max(input, output), true
}

// CompactionReaderMemory returns the unsplittable working set of a V1 reader.
func CompactionReaderMemory(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema) int64 {
	if segment.GetStorageVersion() != storage.StorageV1 || segment.GetManifestPath() != "" {
		return 0
	}
	size := EstimateSegmentSize(segment, schema)
	// V1 retains the encoded binlog while decoding it, one chunk per field.
	fallback := meta.SaturatingMul(2, size)
	if len(segment.GetBinlogs()) == 0 {
		return fallback
	}
	var memory int64
	for _, field := range segment.GetBinlogs() {
		if len(field.GetBinlogs()) == 0 {
			return fallback
		}
		var window int64
		for _, binlog := range field.GetBinlogs() {
			if binlog.GetMemorySize() <= 0 || binlog.GetLogSize() <= 0 {
				return fallback
			}
			window = max(window, meta.SaturatingAdd(binlog.GetMemorySize(), binlog.GetLogSize()))
		}
		memory = meta.SaturatingAdd(memory, window)
	}
	return memory
}

// deleteMapEntryBytes is the in-memory cost of one entry of a compaction's
// pk -> ts delete map (map[any]Timestamp): the interface key, the boxed int64
// it points to, the timestamp value and the map's bucket overhead. A VarChar
// key additionally holds its string bytes, which DeleteMapBytes adds from the
// deltalog size.
const deleteMapEntryBytes = 64

// DeleteMapBytes estimates the delete map a compaction builds from one
// segment's deltalogs: its delete row count times deleteMapEntryBytes, plus
// the deltalog bytes for a VarChar primary key, whose strings the map keeps.
func DeleteMapBytes(segment *meta.SegmentInfo, pkType schemapb.DataType) int64 {
	stats := segment.EnsureStats()
	size := stats.GetDeleteNumRows() * deleteMapEntryBytes
	if pkType == schemapb.DataType_VarChar {
		size += stats.GetDeltaBinlogSize()
	}
	return max(size, 0)
}

// L0Basis includes every target filter because filtering overlaps delete I/O.
// The worker applies the minimum only when sizing reads.
func L0Basis(deltaSize, statsSize int64) int64 {
	return meta.SaturatingAdd(deltaSize, statsSize)
}

func L0Compaction(deltaSize, statsSize int64) taskcommon.Resource {
	basis := L0Basis(deltaSize, statsSize)
	return taskcommon.Resource{
		CPU:    L0CompactionCPU(),
		Memory: scaledMemory(basis, paramtable.Get().DataCoordCfg.TaskResourceL0CompactionMemoryFactor.GetAsFloat()),
	}
}

// CompactionInputSize requires a complete estimate. A partial sum would
// underprice every reader and output when one segment has no size information.
func CompactionInputSize(segments []*meta.SegmentInfo, schema *schemapb.CollectionSchema) int64 {
	var total int64
	for _, segment := range segments {
		if segment == nil {
			return 0
		}
		size := EstimateSegmentSize(segment, schema)
		if size <= 0 {
			return 0
		}
		total = meta.SaturatingAdd(total, size)
	}
	return total
}

// Scalar clustering counts distinct
// keys across the full input, even when it spans multiple target segments.
// The worker still sizes its I/O batches from the bounded segment basis.
func ClusteringCompaction(inputSize, maxSegmentSize int64, key *schemapb.FieldSchema) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	basis := BoundedSegmentBasis(inputSize, maxSegmentSize)
	factor := cfg.TaskResourceVectorClusteringMemoryFactor.GetAsFloat()
	if key != nil && !typeutil.IsVectorType(key.GetDataType()) {
		factor = cfg.TaskResourceScalarClusteringMemoryFactor.GetAsFloat()
		if inputSize > 0 {
			basis = inputSize
		}
	}
	return taskcommon.Resource{CPU: ClusteringCompactionCPU(), Memory: scaledMemory(basis, factor)}
}

// Analyze: the worker (index/task_analyze.go) trains on the raw
// vectors of the clustering-key field, so that field's size times the factor. The worker down-samples to
// maxTrainSizeRatio of its machine when they exceed it; that machine cap is not
// applied here.
func Analyze(rawDataSize int64) taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    max(paramtable.Get().DataCoordCfg.TaskResourceAnalyzeCPU.GetAsInt64(), 1),
		Memory: scaledMemory(rawDataSize, paramtable.Get().DataCoordCfg.TaskResourceAnalyzeMemoryFactor.GetAsFloat()),
	}
}

const (
	defaultClusterStatsInitSampleRatio    = 0.10
	defaultClusterStatsInitMaxMemoryRatio = 0.50
)

// ClusterStatsInitSampleRatio resolves the fraction of target field data sampled by ClusterStatsInit.
func ClusterStatsInitSampleRatio(sampleRatio float64) float64 {
	if sampleRatio <= 0 || sampleRatio > 1 || math.IsNaN(sampleRatio) || math.IsInf(sampleRatio, 0) {
		sampleRatio = paramtable.Get().DataCoordCfg.ClusterIndexVectorTrainSampleRatio.GetAsFloat()
	}
	if sampleRatio <= 0 || sampleRatio > 1 || math.IsNaN(sampleRatio) || math.IsInf(sampleRatio, 0) {
		sampleRatio = defaultClusterStatsInitSampleRatio
	}
	return sampleRatio
}

// ClusterStatsInitMaxMemoryRatio resolves the configurable Pod memory fraction cap (default 50%)
// for ClusterStatsInit sampled training input.
func ClusterStatsInitMaxMemoryRatio(maxMemoryRatio float64) float64 {
	if maxMemoryRatio <= 0 || maxMemoryRatio > 1 || math.IsNaN(maxMemoryRatio) || math.IsInf(maxMemoryRatio, 0) {
		maxMemoryRatio = paramtable.Get().DataCoordCfg.ClusterIndexAnalyzeMaxMemoryRatio.GetAsFloat()
	}
	if maxMemoryRatio <= 0 || maxMemoryRatio > 1 || math.IsNaN(maxMemoryRatio) || math.IsInf(maxMemoryRatio, 0) {
		maxMemoryRatio = defaultClusterStatsInitMaxMemoryRatio
	}
	return maxMemoryRatio
}

// ClusterStatsInitSampleBytes returns min(sampleRatio * fieldSize, maxMemoryRatio * podMemory)
// when podMemory > 0, or sampleRatio * fieldSize when worker Pod memory is evaluated per-node.
func ClusterStatsInitSampleBytes(fieldSize, podMemory int64, sampleRatio, maxMemoryRatio float64) int64 {
	sampled := scaled(max(fieldSize, 0), ClusterStatsInitSampleRatio(sampleRatio))
	if podMemory > 0 {
		sampled = min(sampled, scaled(podMemory, ClusterStatsInitMaxMemoryRatio(maxMemoryRatio)))
	}
	return sampled
}

// ClusterStatsInitWithPodMemory prices ClusterStatsInit for a worker whose Pod memory is podMemory
// (computed via hardware.GetMemoryCount).
func ClusterStatsInitWithPodMemory(fieldSize, podMemory int64, sampleRatio, maxMemoryRatio float64) taskcommon.Resource {
	r := Analyze(ClusterStatsInitSampleBytes(fieldSize, podMemory, sampleRatio, maxMemoryRatio))
	if podMemory > 0 {
		share := ClusterStatsInitMaxMemoryRatio(maxMemoryRatio) * max(paramtable.Get().DataCoordCfg.TaskResourceAnalyzeMemoryFactor.GetAsFloat(), 0)
		r.Memory = min(r.Memory, scaled(podMemory, share))
	}
	return r
}

// ClusterStatsInitNodeMemoryShare bounds ClusterStatsInit on each candidate worker node
// to analyzeMaxMemoryRatio * analyzeMemoryFactor of that worker's Pod memory (hardware.GetMemoryCount).
func ClusterStatsInitNodeMemoryShare() float64 {
	return ClusterStatsInitMaxMemoryRatio(0) * max(paramtable.Get().DataCoordCfg.TaskResourceAnalyzeMemoryFactor.GetAsFloat(), 0)
}

// ClusterStatsInit prices Cluster Index V=1 initialization at the sampled fraction
// (trainSampleRatio, default 10%) of the single target clustering-key column;
// per-worker Pod memory capping (analyzeMaxMemoryRatio, default 50%) is applied via NodeMemoryShare.
func ClusterStatsInit(fieldSize int64, sampleRatio float64) taskcommon.Resource {
	return Analyze(ClusterStatsInitSampleBytes(fieldSize, 0, sampleRatio, 0))
}

const (
	// clusterRefreshMinTransientBytes bounds the 16-way range-backed delta readers (~64 MiB),
	// the bounded split sample reservoir (64 MiB), and projected segment batch decode buffers.
	clusterRefreshMinTransientBytes = 128 * 1024 * 1024
	// clusterRefreshCentroidScalarOverheadBytes covers CentroidRow struct/slice headers (~96 B)
	// plus Knowhere HNSW (M=16) HeadIndex graph link & neighbor lists (~288 B) per centroid.
	clusterRefreshCentroidScalarOverheadBytes = 384
)

// ClusterStatsRefresh prices the standalone 4-step ClusterStatsRefresh task from both
// transient reader/split/decode buffers (segBytes) and snapshot centroid workspace geometry
// (FP32 centroids [4B] + FP64 accumulator [8B] + flat/HeadIndex copy [4B] = 16*dim + 384 B per centroid).
func ClusterStatsRefresh(segBytes, numCentroids, dim int64) taskcommon.Resource {
	if segBytes <= 0 {
		segBytes = paramtable.Get().DataCoordCfg.SegmentMaxSize.GetAsInt64() * 1024 * 1024
	}
	transientBytes := max(segBytes, int64(clusterRefreshMinTransientBytes))
	var centroidWorkspaceBytes int64
	if numCentroids > 0 && dim > 0 {
		perCentroid := int64(clusterRefreshCentroidScalarOverheadBytes)
		if dim <= (math.MaxInt64-perCentroid)/16 {
			perCentroid += 16 * dim
		} else {
			perCentroid = math.MaxInt64
		}
		if numCentroids <= math.MaxInt64/perCentroid {
			centroidWorkspaceBytes = numCentroids * perCentroid
		} else {
			centroidWorkspaceBytes = math.MaxInt64
		}
	}
	totalBytes := transientBytes
	if centroidWorkspaceBytes > math.MaxInt64-totalBytes {
		totalBytes = math.MaxInt64
	} else {
		totalBytes += centroidWorkspaceBytes
	}
	return taskcommon.Resource{
		CPU:    max(paramtable.Get().DataCoordCfg.TaskResourceAnalyzeCPU.GetAsInt64(), 1),
		Memory: ClampMemory(totalBytes),
	}
}

// Snapshot delete reservations are independent of the row working set.
func importResource(basis, fixedBytes int64, cpu, factor *paramtable.ParamItem) taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    max(cpu.GetAsInt64(), 1),
		Memory: meta.SaturatingAdd(scaledMemory(basis, factor.GetAsFloat()), fixedBytes),
	}
}

func PreImportV2(target, fixedBytes int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return importResource(BoundedSegmentBasis(0, target), fixedBytes, &cfg.TaskResourcePreImportV2CPU, &cfg.TaskResourcePreImportV2MemoryFactor)
}

func ImportV2(basis, fixedBytes int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return importResource(basis, fixedBytes, &cfg.TaskResourceImportV2CPU, &cfg.TaskResourceImportV2MemoryFactor)
}

func PreImportV3Scan(target int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return importResource(BoundedSegmentBasis(0, target), 0, &cfg.TaskResourcePreImportV3CPU, &cfg.TaskResourcePreImportV3MemoryFactor)
}

// Only Parquet metadata reads need a footer. Other formats pay the minimum.
func PreImportV3Metadata(footerBytes int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return taskcommon.Resource{
		CPU:    max(cfg.TaskResourcePreImportV3MetadataCPU.GetAsInt64(), 1),
		Memory: ClampMemory(scaled(footerBytes, cfg.TaskResourcePreImportV3MetadataMemoryFactor.GetAsFloat())),
	}
}

func Reshard(sourceBytes, target int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return importResource(BoundedSegmentBasis(sourceBytes, target), 0, &cfg.TaskResourceReshardCPU, &cfg.TaskResourceReshardMemoryFactor)
}

func ImportV3(sourceBytes, target int64) taskcommon.Resource {
	cfg := &paramtable.Get().DataCoordCfg
	return importResource(BoundedSegmentBasis(sourceBytes, target), 0, &cfg.TaskResourceImportV3CPU, &cfg.TaskResourceImportV3MemoryFactor)
}

// ImportNodeMemoryShare is the fraction of a worker's memory that the import
// allocator lets all import readers on it hold together
// (dataNode.import.memoryLimitPercentage, which its formatter keeps in
// (0, 100]). A task whose readers all reserve from that allocator can never
// hold more than this share of the node it runs on, whatever its estimate says.
func ImportNodeMemoryShare() float64 {
	return paramtable.Get().DataNodeCfg.ImportMemoryLimitPercentage.GetAsFloat() / 100
}

// ImportTaskNodeMemoryShare applies only to snapshot import reservations.
func ImportTaskNodeMemoryShare() float64 {
	return paramtable.Get().DataCoordCfg.TaskResourceImportV2MemoryFactor.GetAsFloat() * ImportNodeMemoryShare()
}

// CopySegment returns the shared scheduling budget for export and restore copies.
func CopySegment() taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    DefaultCPU(),
		Memory: scaledMemory(paramtable.Get().DataCoordCfg.TaskResourceCopySegmentMemory.GetAsSize(), paramtable.Get().DataCoordCfg.TaskResourceCopySegmentMemoryFactor.GetAsFloat()),
	}
}

// ExternalRefresh prices a refresh-external-collection task at a fixed
// dataCoord.taskResource.externalRefreshMemory. The worker
// (datanode/external) explores the external source and reads its file
// metadata and the collection's current segments; how much of that it holds
// depends on the source, which DataCoord does not see, so the price is a
// configured budget rather than a formula.
func ExternalRefresh() taskcommon.Resource {
	return taskcommon.Resource{
		CPU:    ExternalRefreshCPU(),
		Memory: scaledMemory(paramtable.Get().DataCoordCfg.TaskResourceExternalRefreshMemory.GetAsSize(), paramtable.Get().DataCoordCfg.TaskResourceExternalRefreshMemoryFactor.GetAsFloat()),
	}
}

// StatsInputSizes returns the admission input and the unscaled read basis
// for the selected fields. Sort and jobs without a projection use the segment.
func StatsInputSizes(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema, subJob indexpb.StatsSubJob) (input, readBasis int64) {
	fields := StatsTargetFields(schema, subJob)
	if len(fields) == 0 {
		size := EstimateSegmentSize(segment, schema)
		return size, size
	}

	type fieldBytes struct{ input, read int64 }
	remaining := make(map[int64]fieldBytes, len(fields))
	for _, id := range fields {
		remaining[id] = fieldBytes{}
	}
	known := meta.SegmentFieldLogicalSizes(segment.SegmentInfo)
	var measured []*datapb.FieldLogicalSize
	for id := range remaining {
		if field, ok := known.GetFields()[id]; ok {
			measured = append(measured, field)
			delete(remaining, id)
			continue
		}
		size := EstimateFieldSize(segment, schema, id)
		if typeutil.GetFieldByID(schema, id).GetDataType() == schemapb.DataType_Text {
			// Include unmeasured LOB bodies in admission. Size the read
			// from the encoded group, just as IndexFieldSizes does.
			input = meta.SaturatingAdd(input, size)
			remaining[id] = fieldBytes{read: segment.GetFieldBinlogSize(id)}
		} else {
			remaining[id] = fieldBytes{input: size, read: size}
		}
	}
	readBasis = logicalSizeBytes(measured...)
	input = meta.SaturatingAdd(input, readBasis)

	// Count a shared group once, even when both binlogs and persistent
	// statistics describe it. Known logical totals are independent of this cap.
	chargeGroup := func(groupID int64, members []int64, groupSize int64) {
		if groupSize <= 0 {
			return
		}
		var group fieldBytes
		for id, size := range remaining {
			if id == groupID || slices.Contains(members, id) {
				group.input = meta.SaturatingAdd(group.input, size.input)
				group.read = meta.SaturatingAdd(group.read, size.read)
				delete(remaining, id)
			}
		}
		input = meta.SaturatingAdd(input, min(group.input, groupSize))
		readBasis = meta.SaturatingAdd(readBasis, min(group.read, groupSize))
	}
	for _, group := range segment.GetBinlogs() {
		var groupSize int64
		for _, binlog := range group.GetBinlogs() {
			groupSize = meta.SaturatingAdd(groupSize, binlog.GetMemorySize())
		}
		chargeGroup(group.GetFieldID(), group.GetChildFields(), groupSize)
	}
	// Manifest segments retain group statistics across coordinator restarts.
	for _, group := range segment.EnsureStats().GetLoadResource().GetColumnGroups() {
		chargeGroup(group.GetGroupId(), group.GetFieldIds(), group.GetMemorySize())
	}
	for _, size := range remaining {
		input = meta.SaturatingAdd(input, size.input)
		readBasis = meta.SaturatingAdd(readBasis, size.read)
	}
	return input, readBasis
}

// StatsTargetFields lists the field IDs a stats sub job reads, or nil when
// the sub job reads the whole segment.
func StatsTargetFields(schema *schemapb.CollectionSchema, subJob indexpb.StatsSubJob) []int64 {
	var fields []int64
	switch subJob {
	case indexpb.StatsSubJob_TextIndexJob:
		for _, field := range typeutil.GetAllFieldSchemas(schema) {
			if typeutil.IsTextMatchEnabled(field) {
				fields = append(fields, field.GetFieldID())
			}
		}
	case indexpb.StatsSubJob_JsonKeyIndexJob:
		for _, field := range schema.GetFields() {
			if typeutil.CreateFieldSchemaHelper(field).EnableJSONKeyStatsIndex() {
				fields = append(fields, field.GetFieldID())
			}
		}
	case indexpb.StatsSubJob_BM25Job:
		for _, fn := range schema.GetFunctions() {
			if fn.GetType() == schemapb.FunctionType_BM25 {
				fields = append(fields, fn.GetOutputFieldIds()...)
			}
		}
	}
	return fields
}

// EstimateSegmentSize is getSegmentSize with a fallback for segments whose
// Stats were never persisted (external-collection segments): rows times the
// schema's average per-record estimate. This is an intentional trade-off within
// the conservative task formulas (expansion factors and memory floor): schema
// maxima can serialize work through the oversized path. It is not a strict
// bound on every variable-width value. EstimateFieldSize uses it as a cap too.
// EstimateMaxSizePerRecord still uses heuristics for text, JSON, arrays,
// geometry and sparse vectors; actual field sizes remain a follow-up.
func EstimateSegmentSize(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema) int64 {
	if size := segment.GetSegmentSize(); size > 0 {
		return size
	}
	if schema == nil || segment.GetNumOfRows() <= 0 {
		return 0
	}
	perRecord, err := typeutil.EstimateSizePerRecord(schema)
	if err != nil {
		mlog.RatedWarn(context.TODO(), 1, "estimate segment size from schema failed",
			mlog.FieldSegmentID(segment.GetID()), mlog.Err(err))
		return 0
	}
	size := segment.GetNumOfRows() * int64(perRecord)
	mlog.RatedWarn(context.TODO(), 1, "segment has no size statistics, estimated from schema",
		mlog.FieldSegmentID(segment.GetID()), mlog.Int64("rows", segment.GetNumOfRows()), mlog.Int64("estimatedSize", size))
	return size
}

// decodesWholeColumnGroup reports whether a worker reading one field of the
// segment decodes the field's whole column group. A storage v2 segment
// without a manifest is read through its insert files, and that reader does
// not project columns. A manifest reader (storage v2 with a manifest, and
// storage v3) projects the one column, and storage v1 records each field in
// its own binlog.
func decodesWholeColumnGroup(segment *meta.SegmentInfo) bool {
	return segment.GetStorageVersion() == storage.StorageV2 && segment.GetManifestPath() == ""
}

// logicalSizeBytes combines validated field totals before rounding validity
// bits. Counters are uint64 on the wire; task budgets saturate at MaxInt64.
func logicalSizeBytes(fields ...*datapb.FieldLogicalSize) int64 {
	var size, remainingBits int64
	for _, field := range fields {
		size = meta.SaturatingAdd(size,
			int64(min(field.PayloadBytes, uint64(math.MaxInt64))), int64(field.ValidityBits/8))
		remainingBits += int64(field.ValidityBits % 8)
	}
	return meta.SaturatingAdd(size, meta.CeilDiv(remainingBits, 8))
}

// IndexFieldSizes returns the recorded field size and the worker's read basis.
// Without logical TEXT statistics the reader scans the encoded column group.
// The assumed LOB payload per row is only used for admission.
func IndexFieldSizes(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema, field *schemapb.FieldSchema) (fieldSize, readBasis int64) {
	id := field.GetFieldID()
	fieldSize = segment.GetFieldBinlogSize(id)
	if field.GetDataType() == schemapb.DataType_Text {
		if size, ok := meta.SegmentFieldLogicalSizes(segment.SegmentInfo).GetFields()[id]; ok {
			return fieldSize, logicalSizeBytes(size)
		}
		return fieldSize, fieldSize
	}
	return fieldSize, EstimateFieldSize(segment, schema, id)
}

// unknownTextBytesPerRow is a conservative average-width assumption, not a
// schema limit. Exact logical totals and larger recorded sizes take precedence.
const unknownTextBytesPerRow = 64 * 1024

// EstimateFieldSize estimates field input bytes for index and stats task
// memory. Legacy scalar slots use the inspectors' estimates based on
// meta.EstimateFieldsReadSize and meta.SupportsFieldProjection instead. Those
// paths share fixed-width helpers, but not the full estimation policy.
//
//  1. A validated V3 logical-size entry, including a known zero. It covers the
//     current manifest and row count, and includes TEXT bodies stored in LOBs.
//     Logical bytes are not capped by encoded column-group or segment sizes.
//  2. Unknown TEXT uses the larger of its recorded size and rows times
//     64 KiB. This is an assumed average
//     width, not a schema limit; TEXT writes do not enforce max_length.
//     Encoded group and segment sizes do not cap this estimate either.
//  3. Otherwise the size meta recorded for the field (recordedFieldSize: its own
//     FieldBinlog in storage v1, its column group in v2, and the column group
//     in Stats.LoadResource for a v3 manifest segment). VarChar is capped at
//     its schema upper bound so a shared group's other fields do not inflate
//     its price. Non-nullable fixed-width fields are capped at their exact width
//     when the reader projects them; StorageV2 file reads retain the whole-group
//     size for those fields. The VarChar cap estimates field input, not peak
//     memory while a V2 file reader decodes the whole group.
//  4. Otherwise the schema's upper bound (fieldsize.EstimateFieldSize). This is
//     the storage v3 case after a DataCoord restart, whose per-field binlogs are
//     not persisted in meta.
//  5. Otherwise -- no schema, a field the schema does not know, or another type
//     the write path does not bound (geometry) -- the whole segment.
//
// Steps 4 and 5 retain the segment cap as a fallback heuristic. A schema bound is
// rows x the per-row limit, and for a varchar(65535) or a JSON field (64KB per
// value) that is orders of magnitude above the real data; a task priced there
// exceeds every worker, is dispatched as oversized, and the worker then books
// the whole of it and reports no free memory until the task ends. A few such
// tasks take every worker out of memory-aware placement at once.
// If the segment has no recorded size, the cap is itself a heuristic; see
// EstimateSegmentSize for that fallback's accepted estimation trade-off.
// The TEXT fallback can still under-price a field whose actual average width
// exceeds the 64 KiB assumption. Resolving sizes performs no storage I/O.
//
// The rule does not look at whether the collection is external. External
// segments differ only in what meta holds for them, and that is exactly what
// these steps key on.
func EstimateFieldSize(segment *meta.SegmentInfo, schema *schemapb.CollectionSchema, fieldID int64) int64 {
	if size, ok := meta.SegmentFieldLogicalSizes(segment.SegmentInfo).GetFields()[fieldID]; ok {
		return logicalSizeBytes(size)
	}
	field := typeutil.GetFieldByID(schema, fieldID)
	recorded := segment.RecordedFieldSize(fieldID)
	if field.GetDataType() == schemapb.DataType_Text {
		return max(recorded, meta.SaturatingMul(segment.GetNumOfRows(), unknownTextBytesPerRow))
	}
	if recorded > 0 {
		if bound, exact, ok := fieldsize.SchemaFieldSize(field, segment.GetNumOfRows()); ok && bound > 0 {
			if field.GetDataType() == schemapb.DataType_VarChar || (exact && !decodesWholeColumnGroup(segment)) {
				return min(recorded, bound)
			}
		}
		return recorded
	}
	segmentSize := EstimateSegmentSize(segment, schema)
	if bound := fieldsize.EstimateFieldSize(field, segment.GetNumOfRows(), 0); bound > 0 {
		if segmentSize > 0 {
			return min(bound, segmentSize)
		}
		return bound
	}
	mlog.RatedWarn(context.TODO(), 1, "field has no binlog size in meta and no schema bound, pricing on the whole segment",
		mlog.FieldSegmentID(segment.GetID()), mlog.FieldFieldID(fieldID))
	return segmentSize
}

// Cache memoizes a resolved estimate to avoid repeating the metadata walk.
// Unresolved estimates are retried on the next pricing call. Placement passes
// its selected estimate to request construction unchanged.
//
// ok controls caching and nothing else. A computation that could not resolve
// its inputs returns ok=false and is NOT cached, so the next round retries
// instead of freezing a placeholder. The scheduler places the task on that
// answer regardless: a still-resolving task answers an upper bound on itself,
// which errs towards refusing a worker, and one whose inputs are gone for good
// answers the floor. Index tasks check target liveness before this cache and
// retire through coordinator-only preparation; caching a size must not cache
// the assumption that its target still exists.
type Cache struct {
	value atomic.Pointer[taskcommon.Resource]
}

func (c *Cache) Get(compute func() (taskcommon.Resource, bool)) taskcommon.Resource {
	if v := c.value.Load(); v != nil {
		return *v
	}
	res, ok := compute()
	if ok {
		c.value.Store(&res)
	}
	return res
}
