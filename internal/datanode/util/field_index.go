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

package util

import (
	"context"
	"fmt"
	"slices"

	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/datanode/taskcost"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/storagev2/packed"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/internal/util/fileresource"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexcgopb"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metautil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// FieldIndexBuild describes one output segment. The caller publishes its stats
// only after all fields and any required LOB updates have succeeded.
type FieldIndexBuild struct {
	IndexSource
	Schema                      *schemapb.CollectionSchema
	Resources                   []*internalpb.FileResourceInfo
	BuildID, Version, Rows      int64
	ScalarVersion               int32
	MemoryBytes, ReadBasisBytes int64
}

func TextIndexFields(schema *schemapb.CollectionSchema) []*schemapb.FieldSchema {
	var fields []*schemapb.FieldSchema
	for _, field := range typeutil.GetAllFieldSchemas(schema) {
		if typeutil.IsTextMatchEnabled(field) {
			fields = append(fields, field)
		}
	}
	return fields
}

// Requests resolves the physical input once per segment. No worker owns a
// column until every field has passed validation.
func (b *FieldIndexBuild) Requests(ctx context.Context, fields []*schemapb.FieldSchema, columns SortedTextColumns) ([]*indexcgopb.BuildIndexInfo, error) {
	if err := ctx.Err(); err != nil || len(fields) == 0 {
		return nil, err
	}
	var structSources map[int64]*indexcgopb.StructTextIndexSource
	if slices.ContainsFunc(fields, func(f *schemapb.FieldSchema) bool { return f.GetDataType() == schemapb.DataType_Array }) {
		var err error
		structSources, err = StructTextIndexSources(ctx, b.Schema, b.IndexSource)
		if err != nil {
			return nil, err
		}
	}
	cfg, err := ParseStorageConfig(b.StorageConfig)
	if err != nil {
		return nil, err
	}
	var base string
	if b.StorageVersion == storage.StorageV3 || b.Manifest != "" {
		base, _, err = packed.UnmarshalManifestPath(b.Manifest)
		if err != nil {
			return nil, merr.Wrap(err, "invalid index source manifest")
		}
	}
	var packedFiles *indexcgopb.SegmentInsertFiles
	if b.StorageVersion == storage.StorageV2 || b.StorageVersion == storage.StorageV3 {
		packedFiles = GetSegmentInsertFiles(b.InsertLogs, b.StorageConfig, b.CollectionID, b.PartitionID, b.SegmentID)
	}
	concurrency := taskcost.DictionaryConcurrency(b.MemoryBytes, len(fields))
	readBytes := columns.ReadBatchBytes(b.InsertLogs, fields, b.MemoryBytes, b.ReadBasisBytes, concurrency)

	requests := make([]*indexcgopb.BuildIndexInfo, 0, len(fields))
	for _, field := range fields {
		id := field.GetFieldID()
		info := &indexcgopb.BuildIndexInfo{
			BuildID:                   b.BuildID,
			IndexVersion:              b.Version,
			CollectionID:              b.CollectionID,
			PartitionID:               b.PartitionID,
			SegmentID:                 b.SegmentID,
			NumRows:                   b.Rows,
			FieldSchema:               field,
			StorageConfig:             cfg,
			StorageVersion:            b.StorageVersion,
			StoragePluginContext:      b.PluginContext,
			CurrentScalarIndexVersion: common.ClampScalarIndexVersion(b.ScalarVersion),
			Manifest:                  b.Manifest,
			StructTextSource:          structSources[id],
			ReadBatchBytes:            readBytes,
			SegmentInsertFiles:        packedFiles,
		}
		isJSON := field.GetDataType() == schemapb.DataType_JSON
		switch {
		case b.Manifest != "":
			name := "text_index"
			if isJSON {
				name = "json_stats"
			}
			info.StatsBasePath = fmt.Sprintf("%s/_stats/%s.%d", base, name, id)
		case isJSON:
			info.StatsBasePath = metautil.BuildJSONKeyStatsPrefix(b.StorageConfig.GetRootPath(),
				common.JSONStatsDataFormatVersion, b.BuildID, b.Version, b.CollectionID, b.PartitionID, b.SegmentID, id)
		default:
			info.StatsBasePath = metautil.BuildTextIndexPrefix(b.StorageConfig.GetRootPath(),
				b.BuildID, b.Version, b.CollectionID, b.PartitionID, b.SegmentID, id)
		}
		if packedFiles != nil {
			info.ExternalSource = b.Schema.GetExternalSource()
			info.ExternalSpec = b.Schema.GetExternalSpec()
		} else if info.StructTextSource == nil {
			for _, logs := range b.InsertLogs {
				if logs.GetFieldID() != id {
					continue
				}
				for _, file := range logs.GetBinlogs() {
					info.InsertFiles = append(info.InsertFiles, getInsertLogPath(file, b.StorageConfig, b.CollectionID, b.PartitionID, b.SegmentID, id))
				}
			}
			if len(info.InsertFiles) == 0 && !field.GetNullable() && field.GetDefaultValue() == nil && len(columns[id]) == 0 {
				return nil, merr.WrapErrDataIntegrityMsg("field binlog not found for field %d", id)
			}
		}
		requests = append(requests, info)
	}
	return requests, nil
}

func (b *FieldIndexBuild) BuildText(ctx context.Context, cm storage.ChunkManager, fields []*schemapb.FieldSchema, columns SortedTextColumns) (map[int64]*datapb.TextIndexStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, nil
	}

	requests, err := b.Requests(ctx, fields, columns)
	if err != nil {
		return nil, err
	}
	var extra string
	if len(b.Resources) > 0 && fileresource.GlobalFileManager.Mode() == fileresource.RefMode {
		if err := fileresource.GlobalFileManager.Download(ctx, cm, b.Resources...); err != nil {
			return nil, err
		}
		defer fileresource.GlobalFileManager.Release(b.Resources...)
		extra, err = analyzer.BuildExtraResourceInfo(b.StorageConfig.GetRootPath(), b.Resources)
		if err != nil {
			return nil, err
		}
	}

	group, buildCtx := errgroup.WithContext(ctx)
	group.SetLimit(taskcost.DictionaryConcurrency(b.MemoryBytes, len(fields)))
	results := make([]*datapb.TextIndexStats, len(requests))
	for i, info := range requests {
		if buildCtx.Err() != nil {
			break
		}
		info.AnalyzerExtraInfo = extra
		info.IndexParams = []*commonpb.KeyValuePair{
			{Key: "index_type", Value: "INVERTED"},
			{Key: "is_text_match", Value: "true"},
		}
		id := info.GetFieldSchema().GetFieldID()
		data := columns.Take(id)
		group.Go(func() error {
			stats, err := buildAndUploadTextIndex(buildCtx, info, data)
			if err != nil {
				return err
			}
			uploaded := make(map[string]int64, len(stats.GetSerializedIndexInfos()))
			for _, file := range stats.GetSerializedIndexInfos() {
				uploaded[file.GetFileName()] = file.GetFileSize()
			}
			files := make([]string, 0, len(uploaded))
			var size int64
			for file, n := range uploaded {
				files = append(files, file)
				size += n
			}
			slices.Sort(files)
			results[i] = &datapb.TextIndexStats{
				FieldID:                   id,
				Version:                   b.Version,
				BuildID:                   b.BuildID,
				Files:                     metautil.BuildStatsFilePaths(info.StatsBasePath, files),
				LogSize:                   size,
				MemorySize:                size,
				CurrentScalarIndexVersion: info.CurrentScalarIndexVersion,
			}
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	logs := make(map[int64]*datapb.TextIndexStats, len(fields))
	for _, result := range results {
		logs[result.FieldID] = result
	}
	return logs, nil
}
