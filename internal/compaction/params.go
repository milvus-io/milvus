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

package compaction

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var _ mlog.ObjectMarshaler = Params{}

// MarshalLogObject logs every tunable under the lowerCamel form of its json
// tag, plus the non-secret locator fields of StorageConfig. The credentials in
// StorageConfig are never logged.
func (p Params) MarshalLogObject(enc mlog.ObjectEncoder) error {
	enc.AddInt64("taskMemoryBytes", p.TaskMemoryBytes)
	enc.AddInt64("storageVersion", p.StorageVersion)
	enc.AddString("storageFormat", p.StorageFormat)
	enc.AddUint64("binlogMaxSize", p.BinLogMaxSize)
	enc.AddBool("useMergeSort", p.UseMergeSort)
	enc.AddBool("enableDeferredBloomFilter", p.EnableDeferredBloomFilter)
	enc.AddInt("maxSegmentMergeSort", p.MaxSegmentMergeSort)
	enc.AddFloat64("preferSegmentSizeRatio", p.PreferSegmentSizeRatio)
	enc.AddInt("bloomFilterApplyBatchSize", p.BloomFilterApplyBatchSize)
	enc.AddBool("useLoonFfi", p.UseLoonFFI)
	enc.AddFloat64("lobHoleRatioThreshold", p.LOBHoleRatioThreshold)
	enc.AddInt64("textInlineThreshold", p.TextInlineThreshold)
	enc.AddInt64("textMaxLobFileBytes", p.TextMaxLobFileBytes)
	enc.AddInt64("textFlushThresholdBytes", p.TextFlushThresholdBytes)
	enc.AddInt64("segmentMaxRows", p.SegmentMaxRows)
	if cfg := p.StorageConfig; cfg != nil {
		enc.AddString("storageType", cfg.GetStorageType())
		enc.AddString("storageAddress", cfg.GetAddress())
		enc.AddString("storageBucket", cfg.GetBucketName())
		enc.AddString("storageRootPath", cfg.GetRootPath())
	}
	return nil
}

type Params struct {
	// TaskMemoryBytes is the worker's actual allocation, never a plan setting.
	TaskMemoryBytes int64 `json:"-"`
	// DataCoord snapshots this flag for Mix, Sort, and BumpSchemaVersion writers. An omitted field decodes to false.
	EnableDeferredBloomFilter bool                   `json:"enable_deferred_bloom_filter,omitempty"`
	StorageVersion            int64                  `json:"storage_version,omitempty"`
	StorageFormat             string                 `json:"storage_format,omitempty"`
	BinLogMaxSize             uint64                 `json:"binlog_max_size,omitempty"`
	UseMergeSort              bool                   `json:"use_merge_sort,omitempty"`
	MaxSegmentMergeSort       int                    `json:"max_segment_merge_sort,omitempty"`
	PreferSegmentSizeRatio    float64                `json:"prefer_segment_size_ratio,omitempty"`
	BloomFilterApplyBatchSize int                    `json:"bloom_filter_apply_batch_size,omitempty"`
	StorageConfig             *indexpb.StorageConfig `json:"storage_config,omitempty"`
	UseLoonFFI                bool                   `json:"use_loon_ffi,omitempty"`
	LOBHoleRatioThreshold     float64                `json:"lob_hole_ratio_threshold,omitempty"`
	TextInlineThreshold       int64                  `json:"text_inline_threshold,omitempty"`
	TextMaxLobFileBytes       int64                  `json:"text_max_lob_file_bytes,omitempty"`
	TextFlushThresholdBytes   int64                  `json:"text_flush_threshold_bytes,omitempty"`
	// SegmentMaxRows is dataCoord.segment.maxRows, the number of rows an
	// output segment is cut at, 0 for no row limit. Mix compaction carries
	// its row cut in the plan (MaxSegmentRows); in a clustering plan that
	// field is the row budget of a bucket, so the cut is carried here.
	SegmentMaxRows int64 `json:"segment_max_rows,omitempty"`
}

func GenParams() Params {
	storageVersion := storage.StorageV2
	if paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool() {
		storageVersion = storage.StorageV3
	}
	return Params{
		EnableDeferredBloomFilter: paramtable.Get().DataNodeCfg.EnableDeferredBloomFilter.GetAsBool(),
		StorageVersion:            storageVersion,
		StorageFormat:             paramtable.Get().DataNodeCfg.StorageFormat.GetValue(),
		BinLogMaxSize:             paramtable.Get().DataNodeCfg.BinLogMaxSize.GetAsUint64(),
		UseMergeSort:              paramtable.Get().DataNodeCfg.UseMergeSort.GetAsBool(),
		MaxSegmentMergeSort:       paramtable.Get().DataNodeCfg.MaxSegmentMergeSort.GetAsInt(),
		PreferSegmentSizeRatio:    paramtable.Get().DataCoordCfg.ClusteringCompactionPreferSegmentSizeRatio.GetAsFloat(),
		BloomFilterApplyBatchSize: paramtable.Get().CommonCfg.BloomFilterApplyBatchSize.GetAsInt(),
		StorageConfig:             CreateStorageConfig(),
		UseLoonFFI:                paramtable.Get().CommonCfg.UseLoonFFI.GetAsBool(),
		LOBHoleRatioThreshold:     GetLOBHoleRatioThreshold(),
		TextInlineThreshold:       getTextInlineThreshold(),
		TextMaxLobFileBytes:       getTextMaxLobFileBytes(),
		TextFlushThresholdBytes:   getTextFlushThresholdBytes(),
		SegmentMaxRows:            max(paramtable.Get().DataCoordCfg.SegmentMaxRows.GetAsInt64(), 0),
	}
}

func (p Params) GetStorageFormat() string {
	if p.StorageFormat != "" {
		return p.StorageFormat
	}
	return paramtable.Get().DataNodeCfg.StorageFormat.GetValue()
}

func GenerateJSONParams(schema *schemapb.CollectionSchema) (string, error) {
	return GenParams().MarshalForSchema(schema)
}

// MarshalForSchema applies the collection storage requirements to the plan.
func (p Params) MarshalForSchema(schema *schemapb.CollectionSchema) (string, error) {
	// TEXT fields require at least V3 manifest storage for LOB support.
	// This is a safety net: even if UseLoonFFI is toggled off, collections
	// with TEXT fields must stay on V3 to avoid data loss.
	if p.StorageVersion < storage.StorageV3 {
		for _, field := range schema.GetFields() {
			if field.GetDataType() == schemapb.DataType_Text {
				p.StorageVersion = storage.StorageV3
				break
			}
		}
	}
	params, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(params), nil
}

func ParseParamsFromJSON(jsonStr string) (Params, error) {
	var compactionParams Params
	err := json.Unmarshal([]byte(jsonStr), &compactionParams)
	return compactionParams, err
}

func CreateStorageConfig() *indexpb.StorageConfig {
	var storageConfig *indexpb.StorageConfig

	if paramtable.Get().CommonCfg.StorageType.GetValue() == "local" {
		storageConfig = &indexpb.StorageConfig{
			RootPath:    paramtable.Get().LocalStorageCfg.Path.GetValue(),
			StorageType: paramtable.Get().CommonCfg.StorageType.GetValue(),
			// External collections may reference an s3:// source even when the
			// primary storage is local, so the connection cap still applies.
			MaxConnections:              uint32(paramtable.Get().MinioCfg.MaxConnections.GetAsInt()),
			TalonMode:                   paramtable.Get().CommonCfg.StorageTalonMode.GetAsUint32(),
			TalonEnabledStages:          paramtable.Get().CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
			TalonSmallReadThreshold:     paramtable.Get().CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
			TalonCoordinator:            paramtable.Get().CommonCfg.StorageTalonCoordinator.GetValue(),
			TalonNamespace:              paramtable.Get().CommonCfg.TalonNamespace(),
			TalonBlockSize:              paramtable.Get().CommonCfg.StorageTalonBlockSize.GetAsUint32(),
			TalonMaxIdlePerAddr:         paramtable.Get().CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
			TalonEnableForExternalTable: paramtable.Get().CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
		}
	} else {
		storageConfig = &indexpb.StorageConfig{
			Address:                     paramtable.Get().MinioCfg.Address.GetValue(),
			AccessKeyID:                 paramtable.Get().MinioCfg.AccessKeyID.GetValue(),
			SecretAccessKey:             paramtable.Get().MinioCfg.SecretAccessKey.GetValue(),
			UseSSL:                      paramtable.Get().MinioCfg.UseSSL.GetAsBool(),
			SslCACert:                   paramtable.Get().MinioCfg.SslCACert.GetValue(),
			BucketName:                  paramtable.Get().MinioCfg.BucketName.GetValue(),
			RootPath:                    paramtable.Get().MinioCfg.RootPath.GetValue(),
			UseIAM:                      paramtable.Get().MinioCfg.UseIAM.GetAsBool(),
			IAMEndpoint:                 paramtable.Get().MinioCfg.IAMEndpoint.GetValue(),
			StorageType:                 paramtable.Get().CommonCfg.StorageType.GetValue(),
			Region:                      paramtable.Get().MinioCfg.Region.GetValue(),
			UseVirtualHost:              paramtable.Get().MinioCfg.UseVirtualHost.GetAsBool(),
			CloudProvider:               paramtable.Get().MinioCfg.CloudProvider.GetValue(),
			RequestTimeoutMs:            paramtable.Get().MinioCfg.RequestTimeoutMs.GetAsInt64(),
			MaxConnections:              uint32(paramtable.Get().MinioCfg.MaxConnections.GetAsInt()),
			GcpCredentialJSON:           paramtable.Get().MinioCfg.GcpCredentialJSON.GetValue(),
			SslTlsMinVersion:            paramtable.Get().MinioCfg.SslTLSMinVersion.GetValue(),
			UseCrc32CChecksum:           paramtable.Get().MinioCfg.UseCRC32C.GetAsBool(),
			TalonMode:                   paramtable.Get().CommonCfg.StorageTalonMode.GetAsUint32(),
			TalonEnabledStages:          paramtable.Get().CommonCfg.StorageTalonEnabledStages.GetAsUint32(),
			TalonSmallReadThreshold:     paramtable.Get().CommonCfg.StorageTalonSmallReadThreshold.GetAsUint32(),
			TalonCoordinator:            paramtable.Get().CommonCfg.StorageTalonCoordinator.GetValue(),
			TalonNamespace:              paramtable.Get().CommonCfg.TalonNamespace(),
			TalonBlockSize:              paramtable.Get().CommonCfg.StorageTalonBlockSize.GetAsUint32(),
			TalonMaxIdlePerAddr:         paramtable.Get().CommonCfg.StorageTalonMaxIdlePerAddr.GetAsUint32(),
			TalonEnableForExternalTable: paramtable.Get().CommonCfg.StorageTalonEnableForExternalTable.GetAsBool(),
		}
	}

	return storageConfig
}
