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

package format

import (
	"fmt"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/storagev2"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SnapshotFileType string

const (
	SnapshotFileTypeInsertBinlog            SnapshotFileType = "insert_binlog"
	SnapshotFileTypeStatsBinlog             SnapshotFileType = "stats_binlog"
	SnapshotFileTypeDeltaBinlog             SnapshotFileType = "delta_binlog"
	SnapshotFileTypeBM25StatsBinlog         SnapshotFileType = "bm25_stats_binlog"
	SnapshotFileTypeIndexFile               SnapshotFileType = "index_file"
	SnapshotFileTypeTextIndexFile           SnapshotFileType = "text_index_file"
	SnapshotFileTypeJSONKeyIndexFile        SnapshotFileType = "json_key_index_file"
	SnapshotFileTypeJSONStatsFile           SnapshotFileType = "json_stats_file"
	SnapshotFileTypeStorageV2Manifest       SnapshotFileType = "storage_v2_manifest"
	SnapshotFileTypeStorageV3ManifestRoot   SnapshotFileType = "storage_v3_manifest_root"
	SnapshotFileTypeStorageV3ManifestFile   SnapshotFileType = "storage_v3_manifest_file"
	SnapshotFileTypeStorageV3ManifestObject SnapshotFileType = "storage_v3_manifest_object"
	SnapshotFileTypeStorageV3LOBFile        SnapshotFileType = "storage_v3_lob_file"
)

type SnapshotFileRef struct {
	Path           string
	IsVoe          bool
	NormalizedPath string
	Type           SnapshotFileType
	SegmentID      int64
}

// SnapshotFileRefCollector accumulates typed snapshot file references either in
// raw mode (preserving provenance and duplicates) or deduplicated by normalized path.
type SnapshotFileRefCollector struct {
	byPath map[string]SnapshotFileRef
	raw    bool
	files  []SnapshotFileRef
}

func NewSnapshotFileRefCollector(raw bool) *SnapshotFileRefCollector {
	c := &SnapshotFileRefCollector{raw: raw}
	if !raw {
		c.byPath = make(map[string]SnapshotFileRef)
	}
	return c
}

// AddLegacySegment collects V1/V2 references; V3 uses the pinned native inventory.
func (c *SnapshotFileRefCollector) AddLegacySegment(segment *datapb.SegmentDescription) {
	c.addFieldBinlogRefs(segment.GetBinlogs(), segment, SnapshotFileTypeInsertBinlog)
	c.addTextIndexRefs(segment.GetTextIndexFiles(), segment)
	c.addJSONIndexRefs(segment.GetJsonKeyIndexFiles(), segment)
	if segment.GetStorageVersion() == storageV2 && segment.GetManifestPath() != "" {
		c.Add(SnapshotFileRef{Path: segment.GetManifestPath(), Type: SnapshotFileTypeStorageV2Manifest, SegmentID: segment.GetSegmentId()})
	}
	c.AddSegmentSupplements(segment)
}

// AddSegmentSupplements collects PB logs and Avro-selected indexes shared by V1/V2/V3.
func (c *SnapshotFileRefCollector) AddSegmentSupplements(segment *datapb.SegmentDescription) {
	c.addFieldBinlogRefs(segment.GetStatslogs(), segment, SnapshotFileTypeStatsBinlog)
	c.addFieldBinlogRefs(segment.GetDeltalogs(), segment, SnapshotFileTypeDeltaBinlog)
	c.addFieldBinlogRefs(segment.GetBm25Statslogs(), segment, SnapshotFileTypeBM25StatsBinlog)
	c.addIndexRefs(segment.GetIndexFiles(), segment)
}

func (c *SnapshotFileRefCollector) AddStorageV3ManifestRoot(segment *datapb.SegmentDescription) (string, error) {
	basePath, _, err := storagev2.UnmarshalManifestPath(segment.GetManifestPath())
	if err != nil {
		return "", merr.WrapErrDataIntegrity(err, "failed to parse manifest path for segment %d", segment.GetSegmentId())
	}
	if basePath == "" {
		return "", merr.WrapErrDataIntegrityMsg("storage v3 segment %d requires manifest base path", segment.GetSegmentId())
	}
	normalizedBasePath := NormalizeSnapshotObjectPath(basePath)
	if normalizedBasePath == "" {
		return "", merr.WrapErrDataIntegrityMsg("storage v3 segment %d requires manifest object prefix", segment.GetSegmentId())
	}
	c.Add(SnapshotFileRef{
		Path:           basePath,
		NormalizedPath: normalizedBasePath,
		Type:           SnapshotFileTypeStorageV3ManifestRoot,
		SegmentID:      segment.GetSegmentId(),
	})
	return normalizedBasePath, nil
}

func (c *SnapshotFileRefCollector) addFieldBinlogRefs(fieldBinlogs []*datapb.FieldBinlog, segment *datapb.SegmentDescription, fileType SnapshotFileType) {
	for _, fieldBinlog := range fieldBinlogs {
		for _, binlog := range fieldBinlog.GetBinlogs() {
			c.Add(SnapshotFileRef{
				Path:      binlog.GetLogPath(),
				Type:      fileType,
				SegmentID: segment.GetSegmentId(),
			})
		}
	}
}

func (c *SnapshotFileRefCollector) addIndexRefs(indexFiles []*indexpb.IndexFilePathInfo, segment *datapb.SegmentDescription) {
	for _, indexFile := range indexFiles {
		for _, filePath := range indexFile.GetIndexFilePaths() {
			c.Add(SnapshotFileRef{
				Path:      filePath,
				Type:      SnapshotFileTypeIndexFile,
				SegmentID: segment.GetSegmentId(),
			})
		}
	}
}

func (c *SnapshotFileRefCollector) addTextIndexRefs(indexes map[int64]*datapb.TextIndexStats, segment *datapb.SegmentDescription) {
	for _, index := range indexes {
		for _, filePath := range index.GetFiles() {
			c.Add(SnapshotFileRef{
				Path:      filePath,
				Type:      SnapshotFileTypeTextIndexFile,
				SegmentID: segment.GetSegmentId(),
			})
		}
	}
}

func (c *SnapshotFileRefCollector) addJSONIndexRefs(indexes map[int64]*datapb.JsonKeyStats, segment *datapb.SegmentDescription) {
	for _, index := range indexes {
		kind := SnapshotFileTypeJSONKeyIndexFile
		if index.GetJsonKeyStatsDataFormat() >= 2 {
			kind = SnapshotFileTypeJSONStatsFile
		}
		for _, filePath := range index.GetFiles() {
			c.Add(SnapshotFileRef{
				Path:      filePath,
				Type:      kind,
				SegmentID: segment.GetSegmentId(),
			})
		}
	}
}

func (c *SnapshotFileRefCollector) Add(ref SnapshotFileRef) {
	if c.raw {
		if ref.Path != "" {
			c.files = append(c.files, ref)
		}
		return
	}
	if ref.NormalizedPath == "" {
		ref.NormalizedPath = NormalizeSnapshotObjectPath(ref.Path)
	}
	if ref.NormalizedPath == "" {
		return
	}
	if prev, ok := c.byPath[ref.NormalizedPath]; ok && (!prev.IsVoe || ref.IsVoe) {
		return
	}
	c.byPath[ref.NormalizedPath] = ref
}

func (c *SnapshotFileRefCollector) Refs() []SnapshotFileRef {
	if c.raw {
		return c.files
	}
	refs := make([]SnapshotFileRef, 0, len(c.byPath))
	for _, ref := range c.byPath {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		return refs[i].NormalizedPath < refs[j].NormalizedPath
	})
	return refs
}

func ValidateStorageV3LOBFiles(segment *datapb.SegmentDescription, sourceBasePath, rewrittenBasePath, sourceRoot, targetRoot string, lobFileInfos []LobFileInfo) error {
	for _, info := range lobFileInfos {
		// LOB files are referenced through manifest metadata rather than normal
		// binlog lists. Validate both source and rewritten paths stay under the
		// expected LOB root so export cannot smuggle files across bundle roots.
		ctxMsg := fmt.Sprintf("storage v3 lob file segment %d field %d", segment.GetSegmentId(), info.FieldID)
		normalizedSource := NormalizeSnapshotObjectPath(info.Path)
		sourceLOBRoot := NormalizeSnapshotObjectPath(storageV3LOBBasePath(sourceBasePath, info.FieldID))
		if !IsSnapshotPathUnderRoot(normalizedSource, sourceLOBRoot) {
			return merr.WrapErrDataIntegrityMsg("%s %q is outside manifest LOB root %q", ctxMsg, info.Path, sourceLOBRoot)
		}
		rewritten := ExportedSnapshotPath(sourceRoot, normalizedSource, targetRoot)
		rewrittenLOBRoot := NormalizeSnapshotObjectPath(storageV3LOBBasePath(rewrittenBasePath, info.FieldID))
		if !IsSnapshotPathUnderRoot(NormalizeSnapshotObjectPath(rewritten), rewrittenLOBRoot) {
			return merr.WrapErrDataIntegrityMsg("%s rewritten path %q is outside rewritten manifest LOB root %q", ctxMsg, rewritten, rewrittenLOBRoot)
		}
	}
	return nil
}

func storageV3LOBBasePath(manifestBasePath string, fieldID int64) string {
	return path.Join(path.Dir(manifestBasePath), "lobs", fmt.Sprintf("%d", fieldID))
}

// isJSONFlatIndex mirrors indexparams.IsJSONFlatIndex without importing
// pkg/v3/util/indexparams (which pulls paramtable/config/etcd/hardware into
// lightweight format consumers such as tests/go_client).
func isJSONFlatIndex(dataType schemapb.DataType, params []*commonpb.KeyValuePair) bool {
	if dataType != schemapb.DataType_JSON {
		return false
	}
	for _, param := range params {
		if param.GetKey() == common.JSONCastTypeKey {
			cast := strings.TrimSpace(param.GetValue())
			return strings.EqualFold(cast, "JSON") || cast == strconv.Itoa(int(schemapb.DataType_JSON))
		}
	}
	return false
}

// FilterJSONFlatIndexFiles clones segments that contain retired JSON flat index
// entries so callers never mutate the input snapshot, and returns the filtered
// segments, remaining build IDs, and sorted retired build IDs.
func FilterJSONFlatIndexFiles(
	schema *schemapb.CollectionSchema,
	indexes []*indexpb.IndexInfo,
	segments []*datapb.SegmentDescription,
	buildIDs []int64,
) (filteredSegments []*datapb.SegmentDescription, remainingBuildIDs []int64, retiredBuildIDs []int64) {
	retired := make(map[int64]struct{})
	for _, index := range indexes {
		if isJSONFlatIndex(typeutil.GetFieldByID(schema, index.GetFieldID()).GetDataType(), index.GetIndexParams()) {
			retired[index.GetIndexID()] = struct{}{}
		}
	}
	filteredSegments = make([]*datapb.SegmentDescription, 0, len(segments))
	removedBuilds := make(map[int64]struct{})
	for _, segment := range segments {
		if segment == nil {
			filteredSegments = append(filteredSegments, nil)
			continue
		}
		physical := make([]*indexpb.IndexFilePathInfo, 0, len(segment.GetIndexFiles()))
		for _, info := range segment.GetIndexFiles() {
			_, logical := retired[info.GetIndexID()]
			if logical || isJSONFlatIndex(typeutil.GetFieldByID(schema, info.GetFieldID()).GetDataType(), info.GetIndexParams()) {
				removedBuilds[info.GetBuildID()] = struct{}{}
				continue
			}
			physical = append(physical, info)
		}
		if len(physical) == len(segment.GetIndexFiles()) {
			filteredSegments = append(filteredSegments, segment)
		} else {
			cloned := proto.Clone(segment).(*datapb.SegmentDescription)
			cloned.IndexFiles = physical
			filteredSegments = append(filteredSegments, cloned)
		}
	}
	remainingBuildIDs = make([]int64, 0, len(buildIDs))
	for _, buildID := range buildIDs {
		if _, isRetired := removedBuilds[buildID]; !isRetired {
			remainingBuildIDs = append(remainingBuildIDs, buildID)
		}
	}
	if len(removedBuilds) > 0 {
		retiredBuildIDs = make([]int64, 0, len(removedBuilds))
		for buildID := range removedBuilds {
			retiredBuildIDs = append(retiredBuildIDs, buildID)
		}
		slices.Sort(retiredBuildIDs)
	}
	return filteredSegments, remainingBuildIDs, retiredBuildIDs
}
