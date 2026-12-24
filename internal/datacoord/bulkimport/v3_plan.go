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

package bulkimport

// Planning and dispatch use getImportV3Config to snapshot the writer layout,
// merge fan-in and legacy slot conversion parameters.

import (
	"math"
	"slices"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datacoord/compaction/policy"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagecommon"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/importutilv2"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	importv3pb "github.com/milvus-io/milvus/pkg/v3/proto/importv3pb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// importV3Config captures the live writer and packing settings for one plan.
type importV3Config struct {
	// Storage / writer layout.
	storageVersion          int64
	storageFormat           string
	bloomType               string
	bloomFpp                float64
	textInlineLimit         int64
	textMaxLobFileBytes     int64
	textFlushThresholdBytes int64

	// Reshard packing.
	fragmentSizeInMB         int64
	fragmentSizeInMBRaw      string
	maxSizeInMBPerImportTask int64

	// Merge fan-in.
	fragmentMergeFanIn int
}

func getImportV3Config() importV3Config {
	return importV3Config{
		storageVersion:          importStorageVersion(false),
		storageFormat:           Params.DataNodeCfg.StorageFormat.GetValue(),
		bloomType:               Params.CommonCfg.BloomFilterType.GetValue(),
		bloomFpp:                Params.CommonCfg.MaxBloomFalsePositive.GetAsFloat(),
		textInlineLimit:         Params.DataNodeCfg.TextInlineThreshold.GetAsInt64(),
		textMaxLobFileBytes:     Params.DataNodeCfg.TextMaxLobFileBytes.GetAsInt64(),
		textFlushThresholdBytes: Params.DataNodeCfg.TextFlushThresholdBytes.GetAsInt64(),

		fragmentSizeInMB:         Params.DataCoordCfg.ImportFragmentSizeInMB.GetAsInt64(),
		fragmentSizeInMBRaw:      Params.DataCoordCfg.ImportFragmentSizeInMB.GetValue(),
		maxSizeInMBPerImportTask: Params.DataCoordCfg.MaxSizeInMBPerImportTask.GetAsInt64(),

		fragmentMergeFanIn: Params.DataCoordCfg.FragmentMergeFanIn.GetAsInt(),
	}
}

// writerSpec derives the writer parameters from the target schema and the
// configuration snapshot.
func writerSpec(segmentSchema *schemapb.CollectionSchema, cfg importV3Config) (*importv3pb.WriterSpec, error) {
	spec := &importv3pb.WriterSpec{
		StorageVersion: cfg.storageVersion,
		Format:         cfg.storageFormat,
		// Older DataNodes still require the buffer size in the wire plan.
		V2:        &importv3pb.V2PackedIOConfig{BufferSize: packed.DefaultWriteBufferSize, MultipartSize: packed.DefaultMultiPartUploadSize},
		BloomType: cfg.bloomType,
		BloomFpp:  cfg.bloomFpp,
	}
	for _, field := range typeutil.GetAllFieldSchemas(segmentSchema) {
		if field.GetDataType() == schemapb.DataType_Text {
			spec.Text = append(spec.Text, &importv3pb.TextColumnWriteSpec{
				FieldId: field.GetFieldID(), InlineLimit: cfg.textInlineLimit,
				LobLimit: cfg.textMaxLobFileBytes, FlushLimit: cfg.textFlushThresholdBytes,
			})
		}
	}
	columnGroups := storagecommon.SplitColumns(
		typeutil.GetAllFieldSchemas(segmentSchema),
		map[int64]storagecommon.ColumnStats{},
		storagecommon.DefaultPolicies()...)
	columnGroups = storagecommon.FillColumnGroupFormats(columnGroups, cfg.storageFormat)
	spec.Groups = make([]*importv3pb.ColumnGroupSpec, 0, len(columnGroups))
	for _, group := range columnGroups {
		spec.Groups = append(spec.Groups, &importv3pb.ColumnGroupSpec{Id: group.GroupID, FieldIds: append([]int64(nil), group.Fields...), Format: group.Format})
	}
	return spec, nil
}

// reshardPlan re-derives the complete execution input of one ReshardTask at
// dispatch time from the frozen job, the task's source ownership and the
// configuration snapshot.
func reshardPlan(job ImportJob, p *datapb.ReshardTask, cfg importV3Config) (*importv3pb.ReshardTaskPlan, error) {
	return reshardPlanWithSnapshot(job, p, cfg, nil)
}

func reshardPlanWithSnapshot(job ImportJob, p *datapb.ReshardTask, cfg importV3Config, snapshotPlan *importv3pb.SnapshotImportPlan) (*importv3pb.ReshardTaskPlan, error) {
	var jobFiles map[int64]*internalpb.ImportFile
	options := job.GetOptions()
	if snapshotPlan != nil {
		jobFiles = make(map[int64]*internalpb.ImportFile, len(snapshotPlan.GetEntries()))
		for _, entry := range snapshotPlan.GetEntries() {
			if f := entry.GetFile(); f != nil {
				jobFiles[f.GetId()] = f
			}
		}
		if len(snapshotPlan.GetOptions()) > 0 {
			options = snapshotPlan.GetOptions()
		}
	} else {
		jobFiles = lo.SliceToMap(job.GetFiles(), func(file *internalpb.ImportFile) (int64, *internalpb.ImportFile) {
			return file.GetId(), file
		})
	}
	files := make([]*internalpb.ImportFile, 0, len(p.GetFileIds()))
	for _, fileID := range p.GetFileIds() {
		file := jobFiles[fileID]
		if file == nil {
			return nil, merr.WrapErrDataIntegrityMsg("import v3 reshard task %d references source %d outside the job", p.GetTaskId(), fileID)
		}
		files = append(files, file)
	}
	// Validate each non-backup source's reader type here, so a bad suffix fails
	// planning instead of every dispatch. The DataNode re-derives the type from
	// the path; only the validation result matters here.
	if !importutilv2.IsBackup(options) {
		for _, file := range files {
			if _, err := importutilv2.GetFileType(file); err != nil {
				return nil, err
			}
		}
	}
	var snapshotL0Sources []*internalpb.SnapshotImportL0Source
	partitionIDs := append([]int64(nil), job.GetPartitionIDs()...)
	if importutilv2.IsSnapshotSource(options) {
		var allL0 []*internalpb.SnapshotImportL0Source
		if snapshotPlan != nil {
			allL0 = snapshotPlan.GetL0Sources()
		} else {
			allL0 = job.GetSnapshotL0Sources()
		}
		var err error
		snapshotL0Sources, err = importutilv2.FilterSnapshotTaskL0Sources(files, allL0)
		if err != nil {
			return nil, err
		}
		if len(files) > 0 && files[0].GetSnapshotSource().GetTargetPartitionId() != 0 {
			mappedSet := make(map[int64]struct{})
			for _, f := range files {
				if id := f.GetSnapshotSource().GetTargetPartitionId(); id != 0 {
					mappedSet[id] = struct{}{}
				}
			}
			partitionIDs = make([]int64, 0, len(mappedSet))
			for id := range mappedSet {
				partitionIDs = append(partitionIDs, id)
			}
			slices.Sort(partitionIDs)
		}
	}
	fragmentSize, err := importFragmentSizeBytes(cfg)
	if err != nil {
		return nil, err
	}
	return &importv3pb.ReshardTaskPlan{
		CollectionId:        job.GetCollectionID(),
		CollectionSchema:    job.GetSchema(),
		Vchannels:           append([]string(nil), job.GetVchannels()...),
		PartitionIds:        partitionIDs,
		Files:               append([]*internalpb.ImportFile(nil), files...),
		Options:             append([]*commonpb.KeyValuePair(nil), options...),
		FragmentSize:        fragmentSize,
		FragmentMaxRows:     importV3FragmentMaxRows(),
		SnapshotL0Sources:   snapshotL0Sources,
		SnapshotDeleteBytes: p.GetSnapshotDeleteBytes(),
	}, nil
}

// importPlan derives the execution plan from durable records and the current writer settings.
func importPlan(job ImportJob, p *datapb.ImportTaskV3, cfg importV3Config) (*importv3pb.ImportTaskPlan, error) {
	if p.GetRows() <= 0 {
		return nil, merr.WrapErrImportSysFailedMsg("import v3 task %d has no planned rows", p.GetTaskId())
	}
	backup := importutilv2.IsBackup(job.GetOptions())
	segmentSchema := typeutil.AppendSystemFields(job.GetSchema())
	if err := validateImportV3StorageVersion(segmentSchema, cfg.storageVersion); err != nil {
		return nil, err
	}
	spec, err := writerSpec(segmentSchema, cfg)
	if err != nil {
		return nil, err
	}
	fanIn := getImportV3FanIn(cfg.fragmentMergeFanIn, len(p.GetFragments()))
	return &importv3pb.ImportTaskPlan{
		PartitionId:      p.GetPartitionId(),
		Fragments:        p.GetFragments(),
		Rows:             p.GetRows(),
		FanIn:            int32(fanIn),
		Writer:           spec,
		CollectionSchema: job.GetSchema(),
		DataTs:           job.GetDataTs(),
		CollectionId:     job.GetCollectionID(),
		Backup:           backup,
	}, nil
}

// validateImportV3StorageVersion fails a TEXT collection when the given storage
// version cannot write TEXT LOB columns.
func validateImportV3StorageVersion(schema *schemapb.CollectionSchema, storageVersion int64) error {
	if storageVersion == storage.StorageV3 {
		return nil
	}
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if field.GetDataType() == schemapb.DataType_Text {
			return merr.WrapErrImportSysFailedMsg("import v3 TEXT columns require common.storage.useLoonFFI")
		}
	}
	return nil
}

// importFragmentSizeBytes resolves the fragment size config in bytes. The
// parameter is refreshable but only validated once at startup, so a hot
// refresh to an empty, non-numeric or non-positive value must fail the consumer
// loudly instead of reaching the DataNode as a zero fragment target (which
// would flush every non-empty bucket after every batch).
func importFragmentSizeBytes(cfg importV3Config) (int64, error) {
	if cfg.fragmentSizeInMB <= 0 {
		return 0, merr.WrapErrImportSysFailedMsg(
			"dataCoord.import.fragmentSizeInMB must be positive, got %q", cfg.fragmentSizeInMBRaw)
	}
	return cfg.fragmentSizeInMB * 1024 * 1024, nil
}

// importV3FragmentMaxRows is the row limit of one fragment of a reshard run:
// half the row cap of a segment (dataCoord.segment.maxRows), 0 without a cap.
//
// Segment planning packs whole fragments and never splits one, so a fragment
// has to hold fewer rows than a segment may. The DataNode counts the rows of a
// bucket and starts a new fragment at this limit; half the cap lets planning
// pack two fragments into one segment. The limit is independent of the byte
// target (FragmentSize): a fragment is closed by whichever is reached first.
func importV3FragmentMaxRows() int64 {
	maxRows := policy.GetSegmentMaxRows()
	if maxRows <= 0 {
		return 0
	}
	return max(maxRows/2, 1)
}

// bm25OutputFieldCount returns the number of BM25 function output columns in
// the schema. Import V3 reserves one log ID per BM25 output column plus the
// row's own ID; the DataNode writer derives those columns from the schema it
// receives, so DataCoord is the only reader of this count.
func bm25OutputFieldCount(schema *schemapb.CollectionSchema) int {
	n := 0
	for _, function := range schema.GetFunctions() {
		if function.GetType() == schemapb.FunctionType_BM25 {
			n += len(function.GetOutputFieldIds())
		}
	}
	return n
}

// importV3LogRangeWidth returns the number of log IDs one imported segment
// consumes under the given writer spec: one manifest plus one log per BM25
// field, and for StorageV2 one packed binlog per column group. Every (re)alloc
// of a task's LogRange must size it from the same spec the dispatch plan
// carries, so a hot-flipped storage version cannot exhaust a range that was
// sized for the old version.
func importV3LogRangeWidth(writerSpec *importv3pb.WriterSpec, bm25Fields int) (int64, error) {
	perSegment := int64(1 + bm25Fields)
	if writerSpec.GetStorageVersion() == storage.StorageV2 {
		perSegment += int64(len(writerSpec.GetGroups()))
	}
	if perSegment <= 0 || perSegment > math.MaxUint32 {
		return 0, merr.WrapErrImportSysFailedMsg("import v3 log id budget is invalid")
	}
	return perSegment, nil
}

// getImportV3FanIn is the fan-in written into a per-segment task plan.
// Keep the plan field in its supported range for consumers of the persisted plan.
func getImportV3FanIn(configured, fragmentCount int) int {
	fanIn := configured
	if fragmentCount > 0 && fragmentCount < fanIn {
		fanIn = fragmentCount
	}
	// fragmentMergeFanIn is refreshable but only range-checked at startup, so
	// clamp the persisted value to the same upper bound.
	if fanIn > 1024 {
		fanIn = 1024
	}
	if fanIn < 2 {
		fanIn = 2
	}
	return fanIn
}
