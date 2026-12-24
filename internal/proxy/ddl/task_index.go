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

package ddl

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/fieldvalidator"
	"github.com/milvus-io/milvus/internal/proxy/taskmodel"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/clusterquery"
	"github.com/milvus-io/milvus/internal/util/indexparamcheck"
	"github.com/milvus-io/milvus/internal/util/vecindexmgr"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/indexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/commonpbutil"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/indexparams"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metric"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	CreateIndexTaskName           = "CreateIndexTask"
	AlterIndexTaskName            = "AlterIndexTask"
	DescribeIndexTaskName         = "DescribeIndexTask"
	DropIndexTaskName             = "DropIndexTask"
	GetIndexStateTaskName         = "GetIndexStateTask"
	GetIndexBuildProgressTaskName = "GetIndexBuildProgressTask"

	AutoIndexName = common.AutoIndexName
	DimKey        = common.DimKey
	IsSparseKey   = common.IsSparseKey
)

// mapVectorMetricToEmbListMetric maps element-level vector metrics to EmbList-level metrics for ArrayOfVector.
// Autoindex configs use element-level metrics (e.g., IP, L2, COSINE), while
// non-element-nullable ArrayOfVector defaults to EmbList metrics.
func mapVectorMetricToEmbListMetric(metricType string) string {
	switch strings.ToUpper(metricType) {
	case strings.ToUpper(metric.COSINE):
		return metric.MaxSimCosine
	case strings.ToUpper(metric.L2):
		return metric.MaxSimL2
	case strings.ToUpper(metric.IP):
		return metric.MaxSimIP
	case strings.ToUpper(metric.HAMMING):
		return metric.MaxSimHamming
	case strings.ToUpper(metric.JACCARD):
		return metric.MaxSimJaccard
	default:
		return metricType
	}
}

type CreateIndexTask struct {
	baseTask
	Condition
	req      *milvuspb.CreateIndexRequest
	ctx      context.Context
	node     taskmodel.TaskNode
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	// checkVecIndexWithDataType is injected by the composition root; it backs
	// the cgo check that must stay in the root package.
	checkVecIndexWithDataType func(name string, dataType, elementType schemapb.DataType) bool

	isAutoIndex    bool
	newIndexParams []*commonpb.KeyValuePair
	newTypeParams  []*commonpb.KeyValuePair
	newExtraParams []*commonpb.KeyValuePair

	collectionID                     UniqueID
	collectionSchema                 *schemapb.CollectionSchema
	functionSchema                   *schemapb.FunctionSchema
	fieldSchema                      *schemapb.FieldSchema
	userAutoIndexMetricTypeSpecified bool
	collectionProperties             []*commonpb.KeyValuePair
}

func (cit *CreateIndexTask) TraceCtx() context.Context {
	return cit.ctx
}

func (cit *CreateIndexTask) ID() UniqueID {
	return cit.req.GetBase().GetMsgID()
}

func (cit *CreateIndexTask) SetID(uid UniqueID) {
	cit.req.GetBase().MsgID = uid
}

func (cit *CreateIndexTask) Name() string {
	return CreateIndexTaskName
}

func (cit *CreateIndexTask) Type() commonpb.MsgType {
	return cit.req.GetBase().GetMsgType()
}

func (cit *CreateIndexTask) BeginTs() Timestamp {
	return cit.req.GetBase().GetTimestamp()
}

func (cit *CreateIndexTask) EndTs() Timestamp {
	return cit.req.GetBase().GetTimestamp()
}

func (cit *CreateIndexTask) SetTs(ts Timestamp) {
	cit.req.Base.Timestamp = ts
}

func (cit *CreateIndexTask) OnEnqueue() error {
	if cit.req.Base == nil {
		cit.req.Base = commonpbutil.NewMsgBase()
	}
	cit.req.Base.MsgType = commonpb.MsgType_CreateIndex
	cit.req.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (cit *CreateIndexTask) parseFunctionParamsToIndex(indexParamsMap map[string]string) error {
	if !cit.fieldSchema.GetIsFunctionOutput() {
		return nil
	}
	return indexparamcheck.FillFunctionOutputIndexParams(cit.functionSchema.GetType(), indexParamsMap)
}

func (cit *CreateIndexTask) parseIndexParams(ctx context.Context) error {
	if err := indexparamcheck.ValidateIndexParamsSize(cit.req.GetExtraParams()...); err != nil {
		return err
	}
	strippedExtraParams, clusteringSpec, err := extractAndParseClusteringExtraParam(cit.req.GetExtraParams())
	if err != nil {
		return err
	}
	if clusteringSpec != nil {
		if err := validateIndexClusteringTargetAndProjection(cit.collectionSchema, cit.fieldSchema, clusteringSpec); err != nil {
			return err
		}
	}
	cit.newExtraParams = strippedExtraParams

	isVecIndex := typeutil.IsVectorType(cit.fieldSchema.DataType)
	isTextField := typeutil.IsTextType(cit.fieldSchema.DataType)
	indexParamsMap, err := indexparamcheck.ExpandIndexParams(strippedExtraParams)
	if err != nil {
		return err
	}
	// Whether the metric came from the USER (before any autoindex config merge)
	// — a config-injected metric is not a user choice.
	userMetric, userMetricSpecified := indexParamsMap[common.MetricTypeKey]
	if isVecIndex && (cit.fieldSchema.GetIsClusteringKey() || clusteringSpec != nil) &&
		(!userMetricSpecified || strings.TrimSpace(userMetric) == "") {
		return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "metric type not set for vector index")
	}

	if jsonCastType, exist := indexParamsMap[common.JSONCastTypeKey]; exist {
		indexParamsMap[common.JSONCastTypeKey] = strings.ToUpper(strings.TrimSpace(jsonCastType))
	}
	if jsonCastFunction, exist := indexParamsMap[common.JSONCastFunctionKey]; exist {
		indexParamsMap[common.JSONCastFunctionKey] = strings.ToUpper(strings.TrimSpace(jsonCastFunction))
	}

	if err := indexparamcheck.ValidateIndexParamsMapSize(indexParamsMap); err != nil {
		return err
	}

	if isTextField && indexParamsMap[common.IndexTypeKey] != indexparamcheck.IndexNGRAM {
		return merr.WrapErrParameterInvalidMsg("TEXT fields require an explicit NGRAM index; AUTOINDEX and other scalar index types are not supported")
	}

	if err := fieldvalidator.ValidateAutoIndexMmapConfig(isVecIndex, indexParamsMap); err != nil {
		return err
	}

	specifyIndexType, exist := indexParamsMap[common.IndexTypeKey]
	if exist && specifyIndexType != "" {
		// todo(SpadeA): mmap check for struct array index
		if err := indexparamcheck.ValidateMmapIndexParams(specifyIndexType, indexParamsMap); err != nil {
			mlog.Warn(ctx, "Invalid mmap type params", mlog.String(common.IndexTypeKey, specifyIndexType), mlog.Err(err))
			return merr.WrapErrParameterInvalidMsg("invalid mmap type params: %s", err.Error())
		}
		// todo(SpadeA): check for struct array index
		checker, err := indexparamcheck.GetIndexCheckerMgrInstance().GetChecker(specifyIndexType)
		// not enable hybrid index for user, used in milvus internally
		if err != nil || indexparamcheck.IsHYBRIDChecker(checker) {
			mlog.Warn(ctx, "Failed to get index checker", mlog.String(common.IndexTypeKey, specifyIndexType), mlog.Err(err))
			return merr.WrapErrParameterInvalid("valid index", fmt.Sprintf("invalid index type: %s", specifyIndexType))
		}
	}

	// Validate warmup policy if specified
	if err := indexparamcheck.ValidateWarmupIndexParams(indexParamsMap); err != nil {
		mlog.Warn(ctx, "Invalid warmup params", mlog.Err(err))
		return merr.WrapErrParameterInvalidMsg("invalid warmup params: %s", err.Error())
	}
	if err := indexparamcheck.ValidateVisibleIndexParams(isVecIndex, indexParamsMap); err != nil {
		mlog.Warn(ctx, "Invalid visible params", mlog.Err(err))
		return err
	}

	if !isVecIndex {
		specifyIndexType, exist := indexParamsMap[common.IndexTypeKey]
		autoIndexEnable := paramtable.Get().AutoIndexConfig.ScalarAutoIndexEnable.GetAsBool()

		// TEXT supports explicit NGRAM only. Preserve that choice even when
		// scalar autoindex overrides explicit types for other scalar fields.
		if !isTextField && (autoIndexEnable || !exist || specifyIndexType == AutoIndexName) {
			getPrimitiveIndexType := func(dataType schemapb.DataType) string {
				if typeutil.IsBoolType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarBoolIndexType.GetValue()
				} else if typeutil.IsIntegerType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarIntIndexType.GetValue()
				} else if typeutil.IsFloatingType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarFloatIndexType.GetValue()
				} else if typeutil.IsTimestamptzType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarTimestampTzIndexType.GetValue()
				}
				return paramtable.Get().AutoIndexConfig.ScalarVarcharIndexType.GetValue()
			}

			indexType, err := func() (string, error) {
				dataType := cit.fieldSchema.DataType
				if typeutil.IsPrimitiveType(dataType) {
					return getPrimitiveIndexType(dataType), nil
				} else if typeutil.IsArrayType(dataType) {
					return getPrimitiveIndexType(cit.fieldSchema.ElementType), nil
				} else if typeutil.IsJSONType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarJSONIndexType.GetValue(), nil
				} else if typeutil.IsGeometryType(dataType) {
					return paramtable.Get().AutoIndexConfig.ScalarGeometryIndexType.GetValue(), nil
				}
				return "", merr.WrapErrParameterInvalidMsg("create auto index on type:%s is not supported", dataType.String())
			}()
			if err != nil {
				return merr.WrapErrParameterInvalid("supported field", err.Error())
			}

			if typeutil.IsJSONType(cit.fieldSchema.DataType) && indexType == indexparamcheck.IndexHybrid {
				// Keep logical JSON flat definitions normalized to INVERTED;
				// HYBRID represents physical typed JSON path indexes.
				if castType, ok := indexParamsMap[common.JSONCastTypeKey]; ok && strings.EqualFold(castType, "JSON") {
					indexType = indexparamcheck.IndexINVERTED
				}
			}
			indexParamsMap[common.IndexTypeKey] = indexType
			cit.isAutoIndex = true
		}
	} else {
		specifyIndexType, exist := indexParamsMap[common.IndexTypeKey]
		if paramtable.Get().AutoIndexConfig.Enable.GetAsBool() { // `enable` only for cloud instance.
			mlog.Info(ctx, "create index trigger AutoIndex",
				mlog.String("original type", specifyIndexType),
				mlog.String("final type", paramtable.Get().AutoIndexConfig.AutoIndexTypeName.GetValue()))

			metricType, metricTypeExist := indexParamsMap[common.MetricTypeKey]

			if typeutil.IsDenseFloatVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsDenseFloatVectorType(cit.fieldSchema.ElementType)) {
				autoIndexParams := indexparamcheck.GetDenseFloatAutoIndexParams(cit.collectionProperties)
				// override float vector index params by autoindex
				// filter incompatible refine_type for fp16/bf16 vectors
				dataType := cit.fieldSchema.DataType
				if typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) {
					dataType = cit.fieldSchema.ElementType
				}
				autoIndexParams = indexparamcheck.AdjustAutoIndexParamsByDataType(autoIndexParams, dataType)
				for k, v := range autoIndexParams {
					indexParamsMap[k] = v
				}
			} else if typeutil.IsSparseFloatVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsSparseFloatVectorType(cit.fieldSchema.ElementType)) {
				// override sparse float vector index params by autoindex
				for k, v := range indexparamcheck.GetSparseAutoIndexParams(metricType, cit.functionSchema.GetType()) {
					indexParamsMap[k] = v
				}
			} else if typeutil.IsBinaryVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsBinaryVectorType(cit.fieldSchema.ElementType)) {
				if metricTypeExist && funcutil.SliceContain(indexparamcheck.DeduplicateMetrics, metricType) {
					if !paramtable.Get().AutoIndexConfig.EnableDeduplicateIndex.GetAsBool() {
						mlog.Warn(ctx, "Deduplicate index is not enabled, but metric type is deduplicate.")
						return merr.WrapErrParameterInvalidMsg("Deduplicate index is not enabled, but metric type is deduplicate.")
					}
					// override binary vector index params by autoindex deduplicate params
					for k, v := range paramtable.Get().AutoIndexConfig.DeduplicateIndexParams.GetAsJSONMap() {
						indexParamsMap[k] = v
					}
				} else {
					// override binary vector index params by autoindex
					for k, v := range paramtable.Get().AutoIndexConfig.BinaryIndexParams.GetAsJSONMap() {
						indexParamsMap[k] = v
					}
				}
			} else if typeutil.IsIntVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsIntVectorType(cit.fieldSchema.ElementType)) {
				// override int vector index params by autoindex
				for k, v := range paramtable.Get().AutoIndexConfig.IntVectorIndexParams.GetAsJSONMap() {
					indexParamsMap[k] = v
				}
			}

			if metricTypeExist {
				// make the users' metric type first class citizen.
				indexParamsMap[common.MetricTypeKey] = metricType
				cit.userAutoIndexMetricTypeSpecified = true
			} else if typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && !cit.fieldSchema.GetElementNullable() {
				// When user does not specify metric, autoindex config provides element-level metrics.
				// Map them to EmbList metrics for non-element-nullable ArrayOfVector.
				if m, ok := indexParamsMap[common.MetricTypeKey]; ok {
					indexParamsMap[common.MetricTypeKey] = mapVectorMetricToEmbListMetric(m)
				}
			}
		} else { // behavior change after 2.2.9, adapt autoindex logic here.
			useAutoIndex := func(autoIndexConfig map[string]string) {
				fields := make([]mlog.Field, 0, len(autoIndexConfig))
				for k, v := range autoIndexConfig {
					indexParamsMap[k] = v
					fields = append(fields, mlog.String(k, v))
				}
				mlog.Info(ctx, "AutoIndex triggered", fields...)
			}
			metricType, metricTypeExist := indexParamsMap[common.MetricTypeKey]

			handle := func(numberParams int, autoIndexConfig map[string]string) error {
				// empty case.
				if len(indexParamsMap) == numberParams {
					// though we already know there must be metric type, how to make this safer to avoid crash?
					metricType := autoIndexConfig[common.MetricTypeKey]
					cit.newExtraParams = indexparamcheck.WrapUserIndexParams(metricType)
					useAutoIndex(autoIndexConfig)
					return nil
				}

				if len(indexParamsMap) > numberParams+1 {
					return merr.WrapErrParameterInvalidMsg("only metric type can be passed when use AutoIndex")
				}

				if len(indexParamsMap) == numberParams+1 {
					if !metricTypeExist {
						return merr.WrapErrParameterInvalidMsg("only metric type can be passed when use AutoIndex")
					}

					// only metric type is passed.
					cit.newExtraParams = indexparamcheck.WrapUserIndexParams(metricType)
					useAutoIndex(autoIndexConfig)
					// make the users' metric type first class citizen.
					indexParamsMap[common.MetricTypeKey] = metricType
					cit.userAutoIndexMetricTypeSpecified = true
				}

				return nil
			}

			var config map[string]string
			if typeutil.IsDenseFloatVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsDenseFloatVectorType(cit.fieldSchema.ElementType)) {
				config = indexparamcheck.GetDenseFloatAutoIndexParams(cit.collectionProperties)
				// filter incompatible refine_type for fp16/bf16 vectors
				dataType := cit.fieldSchema.DataType
				if typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) {
					dataType = cit.fieldSchema.ElementType
				}
				config = indexparamcheck.AdjustAutoIndexParamsByDataType(config, dataType)
			} else if typeutil.IsSparseFloatVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsSparseFloatVectorType(cit.fieldSchema.ElementType)) {
				// override sparse float vector index params by autoindex
				config = indexparamcheck.GetSparseAutoIndexParams(metricType, cit.functionSchema.GetType())
			} else if typeutil.IsBinaryVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsBinaryVectorType(cit.fieldSchema.ElementType)) {
				if metricTypeExist && funcutil.SliceContain(indexparamcheck.DeduplicateMetrics, metricType) {
					config = paramtable.Get().AutoIndexConfig.DeduplicateIndexParams.GetAsJSONMap()
				} else {
					// override binary vector index params by autoindex
					config = paramtable.Get().AutoIndexConfig.BinaryIndexParams.GetAsJSONMap()
				}
			} else if typeutil.IsIntVectorType(cit.fieldSchema.DataType) ||
				(typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && typeutil.IsIntVectorType(cit.fieldSchema.ElementType)) {
				// override int vector index params by autoindex
				config = paramtable.Get().AutoIndexConfig.IntVectorIndexParams.GetAsJSONMap()
			}
			if !exist {
				if err := handle(0, config); err != nil {
					return err
				}
			} else if specifyIndexType == AutoIndexName {
				if err := handle(1, config); err != nil {
					return err
				}
			}
			// For non-element-nullable ArrayOfVector, map autoindex's default element metric to EmbList.
			if !metricTypeExist && typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) && !cit.fieldSchema.GetElementNullable() {
				if m, ok := indexParamsMap[common.MetricTypeKey]; ok {
					indexParamsMap[common.MetricTypeKey] = mapVectorMetricToEmbListMetric(m)
				}
			}
		}

		// For a BM25 function output field the required metric is known
		// authoritatively; when the metric in the map was injected by the
		// autoindex config (not user-specified), force it to BM25 instead of
		// failing the BM25 metric check below — same rule as the
		// add_function_field bound-index resolution. The user-facing wrapped
		// extra params must carry the same final metric.
		if !userMetricSpecified && cit.fieldSchema.GetIsFunctionOutput() &&
			cit.functionSchema.GetType() == schemapb.FunctionType_BM25 {
			if m, ok := indexParamsMap[common.MetricTypeKey]; ok && m != metric.BM25 {
				indexParamsMap[common.MetricTypeKey] = metric.BM25
				for _, kv := range cit.newExtraParams {
					if kv.GetKey() == common.MetricTypeKey {
						kv.Value = metric.BM25
					}
				}
			}
		}

		// fill index param for Functions
		if err := cit.parseFunctionParamsToIndex(indexParamsMap); err != nil {
			return err
		}

		indexType, exist := indexParamsMap[common.IndexTypeKey]
		if !exist {
			return merr.WrapErrParameterMissingMsg("IndexType not specified")
		}
		//  index parameters defined in the YAML file are merged with the user-provided parameters during create stage
		if paramtable.Get().KnowhereConfig.Enable.GetAsBool() {
			var err error
			indexParamsMap, err = paramtable.Get().KnowhereConfig.MergeIndexParams(indexType, paramtable.BuildStage, indexParamsMap)
			if err != nil {
				return err
			}
		}
		if vecindexmgr.GetVecIndexMgrInstance().IsDiskANN(indexType) {
			err := indexparams.FillDiskIndexParams(paramtable.Get(), indexParamsMap)
			if err != nil {
				return err
			}
		}
		metricType, metricTypeExist := indexParamsMap[common.MetricTypeKey]
		if !metricTypeExist {
			return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "metric type not set for vector index")
		}
		if typeutil.IsDenseFloatVectorType(cit.fieldSchema.DataType) {
			if !funcutil.SliceContain(indexparamcheck.FloatVectorMetrics, metricType) {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "float vector index does not support metric type: "+metricType)
			}
		} else if typeutil.IsSparseFloatVectorType(cit.fieldSchema.DataType) {
			if !funcutil.SliceContain(indexparamcheck.SparseFloatVectorMetrics, metricType) {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "only IP&BM25 is the supported metric type for sparse index")
			}
			if metricType == metric.BM25 && cit.functionSchema.GetType() != schemapb.FunctionType_BM25 {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "only BM25 Function output field support BM25 metric type")
			}
		} else if typeutil.IsBinaryVectorType(cit.fieldSchema.DataType) {
			if !funcutil.SliceContain(indexparamcheck.BinaryVectorMetrics, metricType) {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "binary vector index does not support metric type: "+metricType)
			}
		} else if typeutil.IsIntVectorType(cit.fieldSchema.DataType) {
			if !funcutil.SliceContain(indexparamcheck.IntVectorMetrics, metricType) {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", "int vector index does not support metric type: "+metricType)
			}
		} else if typeutil.IsArrayOfVectorType(cit.fieldSchema.DataType) {
			if err := indexparamcheck.ValidateArrayOfVectorMetricType(cit.fieldSchema.ElementType, cit.fieldSchema.GetElementNullable(), metricType); err != nil {
				return merr.WrapErrParameterInvalid("valid index params", "invalid index params", err.Error())
			}
		}
	}

	// autofill json path with field name if not specified for json index
	if typeutil.IsJSONType(cit.fieldSchema.DataType) {
		if _, exist := indexParamsMap[common.JSONPathKey]; !exist {
			indexParamsMap[common.JSONPathKey] = cit.req.FieldName
		}
	}
	if isTextField && (indexParamsMap[common.IndexTypeKey] != indexparamcheck.IndexNGRAM || cit.isAutoIndex) {
		return merr.WrapErrServiceInternalMsg("explicit TEXT NGRAM index changed during parameter resolution")
	}

	if err := indexparamcheck.ValidateIndexParamsMapSize(indexParamsMap); err != nil {
		return err
	}

	err = checkTrain(ctx, cit.fieldSchema, indexParamsMap, cit.checkVecIndexWithDataType)
	if err != nil {
		// checkTrain may propagate errors from indexparamcheck (not yet
		// merr-standardized). Already-merr errors (leaves / fillDimension /
		// the merr-returning checkers) pass through with their real code;
		// only legacy plain errors get wrapped once into ParameterInvalid.
		if merr.IsMilvusError(err) {
			return err
		}
		return merr.WrapErrParameterInvalid("valid index params", "invalid index params", err.Error())
	}

	if clusteringSpec != nil {
		if err := validateIndexClusteringResolvedIndexType(cit.fieldSchema, indexParamsMap[common.IndexTypeKey]); err != nil {
			return err
		}
	}

	typeParams := cit.fieldSchema.GetTypeParams()
	typeParamsMap := make(map[string]string)
	for _, pair := range typeParams {
		typeParamsMap[pair.Key] = pair.Value
	}

	for k, v := range indexParamsMap {
		// Currently, it is required that type_params and index_params do not have same keys.
		if k == DimKey || k == common.MaxLengthKey {
			delete(indexParamsMap, k)
			continue
		}
		cit.newIndexParams = append(cit.newIndexParams, &commonpb.KeyValuePair{Key: k, Value: v})
	}

	for k, v := range typeParamsMap {
		if _, ok := indexParamsMap[k]; ok {
			continue
		}
		// Keep schema-internal markers out of index metadata and parameters.
		if k == common.StructSubFieldAddedKey || k == common.ArrayTextMatchKey {
			continue
		}
		cit.newTypeParams = append(cit.newTypeParams, &commonpb.KeyValuePair{Key: k, Value: v})
	}

	return nil
}

func (cit *CreateIndexTask) getIndexedFieldAndFunction(ctx context.Context) error {
	schema, err := cit.GetMetaCache().GetCollectionSchema(ctx, cit.req.GetDbName(), cit.req.GetCollectionName())
	if err != nil {
		mlog.Error(ctx, "failed to get collection schema", mlog.Err(err))
		return merr.Wrap(err, "failed to get collection schema")
	}
	cit.collectionSchema = schema.CollectionSchema

	field, err := schema.SchemaHelper.GetFieldFromNameDefaultJSON(cit.req.GetFieldName())
	if err != nil {
		mlog.Error(ctx, "create index on non-exist field", mlog.Err(err))
		return merr.WrapErrParameterInvalidMsg("cannot create index on non-exist field: %s", cit.req.GetFieldName())
	}

	if field.IsFunctionOutput {
		function, err := schema.SchemaHelper.GetFunctionByOutputField(field)
		if err != nil {
			mlog.Error(ctx, "create index failed, cannot find function of function output field", mlog.Err(err))
			return merr.WrapErrParameterInvalidMsg("create index failed, cannot find function of function output field: %s", cit.req.GetFieldName())
		}
		cit.functionSchema = function
	}
	cit.fieldSchema = field
	return nil
}

type indexClusteringSpec struct {
	ProjectionFields *[]string `json:"projection_fields"`
}

func extractAndParseClusteringExtraParam(extraParams []*commonpb.KeyValuePair) ([]*commonpb.KeyValuePair, *indexClusteringSpec, error) {
	stripped := make([]*commonpb.KeyValuePair, 0, len(extraParams))
	var rawClustering []byte
	found := false

	for _, kv := range extraParams {
		if kv.GetKey() == common.ClusteringExtraParamKey {
			if found {
				return nil, nil, merr.WrapErrParameterInvalidMsg("duplicated index param (key=%s) found", common.ClusteringExtraParamKey)
			}
			found = true
			rawClustering = []byte(strings.TrimSpace(kv.GetValue()))
			continue
		}
		if kv.GetKey() == common.ParamsKey {
			var rawMap map[string]json.RawMessage
			if err := json.Unmarshal([]byte(kv.GetValue()), &rawMap); err == nil {
				if nestedRaw, ok := rawMap[common.ClusteringExtraParamKey]; ok {
					if found {
						return nil, nil, merr.WrapErrParameterInvalidMsg("duplicated index param (key=%s) found", common.ClusteringExtraParamKey)
					}
					found = true
					trimmedNested := bytes.TrimSpace(nestedRaw)
					var nestedStr string
					if len(trimmedNested) > 0 && trimmedNested[0] == '"' {
						if err := json.Unmarshal(trimmedNested, &nestedStr); err != nil {
							return nil, nil, merr.WrapErrParameterInvalidMsg("invalid clustering index parameter: %v", err)
						}
						rawClustering = []byte(strings.TrimSpace(nestedStr))
					} else {
						rawClustering = trimmedNested
					}
					delete(rawMap, common.ClusteringExtraParamKey)
					reencoded, marshalErr := json.Marshal(rawMap)
					if marshalErr != nil {
						return nil, nil, merr.WrapErrParameterInvalidMsg("failed to re-encode index params: %v", marshalErr)
					}
					stripped = append(stripped, &commonpb.KeyValuePair{Key: kv.GetKey(), Value: string(reencoded)})
					continue
				}
			}
		}
		stripped = append(stripped, kv)
	}

	if !found {
		return stripped, nil, nil
	}
	if len(rawClustering) == 0 || rawClustering[0] != '{' {
		return nil, nil, merr.WrapErrParameterInvalidMsg("clustering index parameter must be a JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(rawClustering))
	dec.DisallowUnknownFields()
	var spec indexClusteringSpec
	if err := dec.Decode(&spec); err != nil {
		return nil, nil, merr.WrapErrParameterInvalidMsg("invalid clustering index parameter: %v", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return nil, nil, merr.WrapErrParameterInvalidMsg("invalid trailing data in clustering index parameter")
	}
	if spec.ProjectionFields == nil {
		return nil, nil, merr.WrapErrParameterInvalidMsg("clustering index parameter must specify projection_fields")
	}
	if len(*spec.ProjectionFields) == 0 {
		return nil, nil, merr.WrapErrParameterInvalidMsg("clustering.projection_fields must not be empty")
	}
	return stripped, &spec, nil
}

func validateIndexClusteringTargetAndProjection(
	schema *schemapb.CollectionSchema,
	targetField *schemapb.FieldSchema,
	spec *indexClusteringSpec,
) error {
	if targetField == nil {
		return merr.WrapErrParameterInvalidMsg("target field is nil")
	}
	if targetField.GetIsPrimaryKey() || targetField.GetIsDynamic() || targetField.GetIsFunctionOutput() || typeutil.IsStructSubField(targetField.GetName()) {
		return merr.WrapErrParameterInvalidMsg("clustering projection is not supported on field %s", targetField.GetName())
	}
	if !typeutil.IsClusteringKeyType(targetField.GetDataType()) {
		return merr.WrapErrParameterInvalidMsg("clustering projection field %s has unsupported data type %s", targetField.GetName(), targetField.GetDataType().String())
	}

	topLevelFields := make(map[string]*schemapb.FieldSchema)
	pkFieldName := ""
	for _, f := range schema.GetFields() {
		if f.GetName() == common.RowIDFieldName || f.GetName() == common.TimeStampFieldName || f.GetIsDynamic() {
			continue
		}
		topLevelFields[f.GetName()] = f
		if f.GetIsPrimaryKey() {
			pkFieldName = f.GetName()
		}
	}

	seen := make(map[string]struct{}, len(*spec.ProjectionFields))
	hasPK := pkFieldName == ""
	hasTarget := false
	for _, name := range *spec.ProjectionFields {
		trimmed := strings.TrimSpace(name)
		if trimmed == "" || trimmed != name {
			return merr.WrapErrParameterInvalidMsg("clustering.projection_fields contains empty or whitespace-padded field name %q", name)
		}
		if _, dup := seen[name]; dup {
			return merr.WrapErrParameterInvalidMsg("clustering.projection_fields contains duplicate field %q", name)
		}
		seen[name] = struct{}{}
		if _, ok := topLevelFields[name]; !ok {
			return merr.WrapErrParameterInvalidMsg("clustering.projection_fields references unknown field %q", name)
		}
		if name == pkFieldName {
			hasPK = true
		}
		if name == targetField.GetName() {
			hasTarget = true
		}
	}
	if !hasPK {
		return merr.WrapErrParameterInvalidMsg("clustering.projection_fields must include primary key field %q", pkFieldName)
	}
	if !hasTarget {
		return merr.WrapErrParameterInvalidMsg("clustering.projection_fields must include indexed field %q", targetField.GetName())
	}
	return nil
}

func validateIndexClusteringResolvedIndexType(targetField *schemapb.FieldSchema, resolvedIndexType string) error {
	if typeutil.IsVectorType(targetField.GetDataType()) && !clusterquery.IsClusterSupportedVectorIndexType(resolvedIndexType) {
		return merr.WrapErrParameterInvalidMsg("clustering projection on vector field %s does not support index type %s", targetField.GetName(), resolvedIndexType)
	}
	return merr.Wrap(merr.ErrServiceUnimplemented, "independent clustering projection via materialized view is not yet enabled")
}

func checkTrain(ctx context.Context, field *schemapb.FieldSchema, indexParams map[string]string, checkVecIndexWithDataType func(name string, dataType, elementType schemapb.DataType) bool) error {
	indexType := indexParams[common.IndexTypeKey]

	if indexType == indexparamcheck.IndexHybrid {
		_, exist := indexParams[common.BitmapCardinalityLimitKey]
		if !exist {
			indexParams[common.BitmapCardinalityLimitKey] = paramtable.Get().AutoIndexConfig.BitmapCardinalityLimit.GetValue()
		}
		// Does not allow the user to specify the index type for hybrid index. This is by design.
		indexParams[common.HybridLowCardinalityIndexTypeKey] = paramtable.Get().DataCoordCfg.HybridIndexLowCardinalityIndexType.GetValue()
		indexParams[common.HybridHighCardinalityIndexTypeKey] = paramtable.Get().DataCoordCfg.HybridIndexHighCardinalityIndexType.GetValue()
	}

	if _, err := indexparamcheck.GetIndexCheckerMgrInstance().GetChecker(indexType); err != nil {
		mlog.Warn(ctx, "Failed to get index checker", mlog.String(common.IndexTypeKey, indexType))
		return merr.WrapErrParameterInvalidMsg("invalid index type: %s", indexType)
	}

	// For ArrayOfVector with non-EmbList metrics (e.g., COSINE, L2, IP), each embedding
	// in the array is indexed independently as a regular vector. The index only needs to
	// support the element vector type, not the EmbeddingList capability.
	// Resolve the effective data type used for index compatibility checks.
	effectiveDataType := field.DataType
	effectiveElementType := field.ElementType
	if typeutil.IsArrayOfVectorType(field.DataType) &&
		!funcutil.SliceContain(indexparamcheck.EmbListMetrics, indexParams[common.MetricTypeKey]) {
		effectiveDataType = field.ElementType
		effectiveElementType = schemapb.DataType_None
	}

	if typeutil.IsVectorType(field.DataType) && indexType != indexparamcheck.AutoIndex {
		// checkVecIndexWithDataType is injected by the composition root on the
		// owning task; white-box tests may construct tasks without it, in which
		// case the permissive default keeps the cgo boundary out of the package.
		check := checkVecIndexWithDataType
		if check == nil {
			check = defaultVecIndexDataTypeCheck
		}
		exist := check(indexType, effectiveDataType, effectiveElementType)
		if !exist {
			return merr.WrapErrParameterInvalidMsg("data type %s can't build with this index %s", schemapb.DataType_name[int32(field.GetDataType())], indexType)
		}
	}

	if err := indexparamcheck.ValidateFieldIndexParams(field, indexParams); err != nil {
		mlog.Info(ctx, "create index with invalid parameters", mlog.Err(err), mlog.String("data_type", field.GetDataType().String()))
		return err
	}

	return nil
}

func (cit *CreateIndexTask) PreExecute(ctx context.Context) error {
	collName := cit.req.GetCollectionName()

	collID, err := cit.GetMetaCache().GetCollectionID(ctx, cit.req.GetDbName(), collName)
	if err != nil {
		return err
	}
	cit.collectionID = collID

	collInfo, err := cit.GetMetaCache().GetCollectionInfo(ctx, cit.req.GetDbName(), cit.req.GetCollectionName(), cit.collectionID)
	if err != nil {
		return err
	}
	cit.collectionProperties = collInfo.Properties

	if err = validateIndexName(cit.req.GetIndexName()); err != nil {
		return err
	}

	err = cit.getIndexedFieldAndFunction(ctx)
	if err != nil {
		return err
	}

	// check index param, not accurate, only some static rules
	err = cit.parseIndexParams(ctx)
	if err != nil {
		return err
	}

	return nil
}

func (cit *CreateIndexTask) Execute(ctx context.Context) error {
	mlog.Info(ctx, "proxy create index", mlog.Int64("collectionID", cit.collectionID), mlog.Int64("fieldID", cit.fieldSchema.GetFieldID()),
		mlog.String("indexName", cit.req.GetIndexName()), mlog.Any("typeParams", cit.fieldSchema.GetTypeParams()),
		mlog.Any("indexParams", cit.req.GetExtraParams()),
		mlog.Any("newExtraParams", cit.newExtraParams),
	)

	var err error
	req := &indexpb.CreateIndexRequest{
		CollectionID:                     cit.collectionID,
		FieldID:                          cit.fieldSchema.GetFieldID(),
		IndexName:                        cit.req.GetIndexName(),
		TypeParams:                       cit.newTypeParams,
		IndexParams:                      cit.newIndexParams,
		IsAutoIndex:                      cit.isAutoIndex,
		UserIndexParams:                  cit.newExtraParams,
		Timestamp:                        cit.BeginTs(),
		UserAutoindexMetricTypeSpecified: cit.userAutoIndexMetricTypeSpecified,
	}
	cit.result, err = cit.mixCoord.CreateIndex(ctx, req)
	if err = merr.CheckRPCCall(cit.result, err); err != nil {
		return err
	}
	return nil
}

func (cit *CreateIndexTask) PostExecute(ctx context.Context) error {
	return nil
}

type AlterIndexTask struct {
	baseTask
	Condition
	req      *milvuspb.AlterIndexRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (t *AlterIndexTask) TraceCtx() context.Context {
	return t.ctx
}

func (t *AlterIndexTask) ID() UniqueID {
	return t.req.GetBase().GetMsgID()
}

func (t *AlterIndexTask) SetID(uid UniqueID) {
	t.req.GetBase().MsgID = uid
}

func (t *AlterIndexTask) Name() string {
	return AlterIndexTaskName
}

func (t *AlterIndexTask) Type() commonpb.MsgType {
	return t.req.GetBase().GetMsgType()
}

func (t *AlterIndexTask) BeginTs() Timestamp {
	return t.req.GetBase().GetTimestamp()
}

func (t *AlterIndexTask) EndTs() Timestamp {
	return t.req.GetBase().GetTimestamp()
}

func (t *AlterIndexTask) SetTs(ts Timestamp) {
	t.req.Base.Timestamp = ts
}

func (t *AlterIndexTask) OnEnqueue() error {
	if t.req.Base == nil {
		t.req.Base = commonpbutil.NewMsgBase()
	}
	t.req.Base.MsgType = commonpb.MsgType_AlterIndex
	t.req.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (t *AlterIndexTask) PreExecute(ctx context.Context) error {
	if len(t.req.GetDeleteKeys()) > 0 && len(t.req.GetExtraParams()) > 0 {
		return merr.WrapErrParameterInvalidMsg("cannot provide both DeleteKeys and ExtraParams")
	}

	if len(t.req.GetExtraParams()) > 0 {
		for _, param := range t.req.GetExtraParams() {
			if !indexparams.IsConfigableIndexParam(param.GetKey()) {
				return merr.WrapErrParameterInvalidMsg("%s is not a configable index property", param.GetKey())
			}
		}
		// Validate warmup policy if specified
		indexParamsMap := funcutil.KeyValuePair2Map(t.req.GetExtraParams())
		if err := indexparamcheck.ValidateWarmupIndexParams(indexParamsMap); err != nil {
			return merr.WrapErrParameterInvalidMsg("invalid warmup params: %s", err.Error())
		}
		if err := indexparamcheck.ValidateVisibleIndexParams(false, indexParamsMap); err != nil {
			return err
		}
	} else if len(t.req.GetDeleteKeys()) > 0 {
		for _, param := range t.req.GetDeleteKeys() {
			if !indexparams.IsConfigableIndexParam(param) {
				return merr.WrapErrParameterInvalidMsg("%s is not a configable index property", param)
			}
		}
	}

	collName := t.req.GetCollectionName()

	collection, err := t.GetMetaCache().GetCollectionID(ctx, t.req.GetDbName(), collName)
	if err != nil {
		return err
	}
	t.collectionID = collection

	if len(t.req.GetIndexName()) == 0 {
		return merr.WrapErrParameterInvalidMsg("index name is empty")
	}

	if !indexparams.OnlyHotReloadableIndexParams(t.req.GetExtraParams(), t.req.GetDeleteKeys()) {
		loaded, err := isCollectionLoaded(ctx, t.mixCoord, collection)
		if err != nil {
			return err
		}
		if loaded {
			return merr.WrapErrCollectionLoaded(collName, "can't alter index on loaded collection, please release the collection first")
		}
	}

	return nil
}

func (t *AlterIndexTask) Execute(ctx context.Context) error {
	log := mlog.With(
		mlog.String("collection", t.req.GetCollectionName()),
		mlog.String("indexName", t.req.GetIndexName()),
		mlog.Any("params", t.req.GetExtraParams()),
		mlog.Any("deletekeys", t.req.GetDeleteKeys()),
	)

	log.Info(ctx, "alter index")

	var err error
	req := &indexpb.AlterIndexRequest{
		CollectionID: t.collectionID,
		IndexName:    t.req.GetIndexName(),
		Params:       t.req.GetExtraParams(),
		DeleteKeys:   t.req.GetDeleteKeys(),
	}
	t.result, err = t.mixCoord.AlterIndex(ctx, req)
	if err = merr.CheckRPCCall(t.result, err); err != nil {
		return err
	}
	return nil
}

func (t *AlterIndexTask) PostExecute(ctx context.Context) error {
	return nil
}

type DescribeIndexTask struct {
	baseTask
	Condition
	*milvuspb.DescribeIndexRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.DescribeIndexResponse

	collectionID UniqueID
}

func (dit *DescribeIndexTask) TraceCtx() context.Context {
	return dit.ctx
}

func (dit *DescribeIndexTask) ID() UniqueID {
	return dit.Base.MsgID
}

func (dit *DescribeIndexTask) SetID(uid UniqueID) {
	dit.Base.MsgID = uid
}

func (dit *DescribeIndexTask) Name() string {
	return DescribeIndexTaskName
}

func (dit *DescribeIndexTask) Type() commonpb.MsgType {
	return dit.Base.MsgType
}

func (dit *DescribeIndexTask) BeginTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *DescribeIndexTask) EndTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *DescribeIndexTask) SetTs(ts Timestamp) {
	dit.Base.Timestamp = ts
}

func (dit *DescribeIndexTask) OnEnqueue() error {
	dit.Base = commonpbutil.NewMsgBase()
	dit.Base.MsgType = commonpb.MsgType_DescribeIndex
	dit.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (dit *DescribeIndexTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(dit.CollectionName); err != nil {
		return err
	}

	collID, err := dit.GetMetaCache().GetCollectionID(ctx, dit.GetDbName(), dit.CollectionName)
	if err != nil {
		return err
	}
	dit.collectionID = collID
	return nil
}

func (dit *DescribeIndexTask) Execute(ctx context.Context) error {
	schema, err := dit.GetMetaCache().GetCollectionSchema(ctx, dit.GetDbName(), dit.GetCollectionName())
	if err != nil {
		mlog.Error(ctx, "failed to get collection schema", mlog.Err(err))
		return merr.Wrap(err, "failed to get collection schema")
	}

	fieldName := dit.GetFieldName()
	var targetField *schemapb.FieldSchema
	var targetNestedPath string
	if fieldName != "" {
		targetField, targetNestedPath, err = resolveTargetField(schema.SchemaHelper, dit.GetCollectionName(), fieldName)
		if err != nil {
			dit.result = &milvuspb.DescribeIndexResponse{Status: merr.Status(err)}
			return err
		}
	}

	// FieldName is a public-API filter applied to the response below.
	resp, err := dit.mixCoord.DescribeIndex(ctx, &indexpb.DescribeIndexRequest{
		CollectionID: dit.collectionID,
		IndexName:    dit.IndexName,
		Timestamp:    dit.Timestamp,
	})
	if err != nil {
		return err
	}

	dit.result = &milvuspb.DescribeIndexResponse{}
	dit.result.Status = resp.GetStatus()

	err = merr.Error(resp.GetStatus())
	if err != nil {
		if errors.Is(err, merr.ErrIndexNotFound) && len(dit.GetIndexName()) == 0 {
			err = merr.WrapErrIndexNotFoundForCollection(dit.GetCollectionName())
			dit.result.Status = merr.Status(err)
		}
		return err
	}

	// Filter to the requested field here so both gRPC and RESTful callers share the same logic.
	if targetField != nil {
		filtered := filterIndexInfosByField(resp.GetIndexInfos(), targetField, targetNestedPath, true)
		if len(filtered) == 0 {
			if len(dit.GetIndexName()) > 0 {
				err = merr.WrapErrIndexNotFound(dit.GetIndexName())
				dit.result.Status = merr.Status(err)
				return err
			}
			// Only field_name was specified: return an empty list so callers such as
			// ListIndexes(WithFieldName(...)) see no error when other fields have indexes.
			return nil
		}
		// narrow the list the enrichment below walks, so the per-index field/params
		// decoration only runs over this field's indexes
		resp.IndexInfos = filtered
	}

	for _, indexInfo := range resp.IndexInfos {
		field, err := schema.SchemaHelper.GetFieldFromID(indexInfo.FieldID)
		if err != nil {
			mlog.Error(ctx, "failed to get collection field", mlog.Err(err))
			return merr.WrapErrParameterInvalidMsg("failed to get collection field: %d", indexInfo.FieldID)
		}
		params := indexInfo.GetUserIndexParams()
		if params == nil {
			metricType, err := funcutil.GetAttrByKeyFromRepeatedKV(common.MetricTypeKey, indexInfo.GetIndexParams())
			if err == nil {
				params = indexparamcheck.WrapUserIndexParams(metricType)
			}
		}
		fieldName := field.Name
		if field.IsDynamic {
			if _, err := funcutil.GetAttrByKeyFromRepeatedKV(common.JSONPathKey, indexInfo.GetIndexParams()); err != nil {
				mlog.Warn(ctx, "failed to get json path for dynamic field", mlog.Err(err))
			} else {
				fieldName = dynamicIndexFieldName(field.Name, indexInfo.GetIndexParams())
			}
		}
		desc := &milvuspb.IndexDescription{
			IndexName:            indexInfo.GetIndexName(),
			IndexID:              indexInfo.GetIndexID(),
			FieldName:            fieldName,
			Params:               params,
			IndexedRows:          indexInfo.GetIndexedRows(),
			TotalRows:            indexInfo.GetTotalRows(),
			PendingIndexRows:     indexInfo.GetPendingIndexRows(),
			State:                indexInfo.GetState(),
			IndexStateFailReason: indexInfo.GetIndexStateFailReason(),
			MinIndexVersion:      indexInfo.GetMinIndexVersion(),
			MaxIndexVersion:      indexInfo.GetMaxIndexVersion(),
		}
		dit.result.IndexDescriptions = append(dit.result.IndexDescriptions, desc)
	}
	return err
}

func (dit *DescribeIndexTask) PostExecute(ctx context.Context) error {
	return nil
}

type GetIndexStatisticsTask struct {
	baseTask
	Condition
	*milvuspb.GetIndexStatisticsRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.GetIndexStatisticsResponse

	nodeID       int64
	collectionID UniqueID
}

func (dit *GetIndexStatisticsTask) TraceCtx() context.Context {
	return dit.ctx
}

func (dit *GetIndexStatisticsTask) ID() UniqueID {
	return dit.Base.MsgID
}

func (dit *GetIndexStatisticsTask) SetID(uid UniqueID) {
	dit.Base.MsgID = uid
}

func (dit *GetIndexStatisticsTask) Name() string {
	return DescribeIndexTaskName
}

func (dit *GetIndexStatisticsTask) Type() commonpb.MsgType {
	return dit.Base.MsgType
}

func (dit *GetIndexStatisticsTask) BeginTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *GetIndexStatisticsTask) EndTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *GetIndexStatisticsTask) SetTs(ts Timestamp) {
	dit.Base.Timestamp = ts
}

func (dit *GetIndexStatisticsTask) OnEnqueue() error {
	dit.Base = commonpbutil.NewMsgBase()
	dit.Base.MsgType = commonpb.MsgType_GetIndexStatistics
	dit.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (dit *GetIndexStatisticsTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(dit.CollectionName); err != nil {
		return err
	}

	collID, err := dit.GetMetaCache().GetCollectionID(ctx, dit.GetDbName(), dit.CollectionName)
	if err != nil {
		return err
	}
	dit.collectionID = collID
	return nil
}

func (dit *GetIndexStatisticsTask) Execute(ctx context.Context) error {
	schema, err := dit.GetMetaCache().GetCollectionSchema(ctx, dit.GetDbName(), dit.GetCollectionName())
	if err != nil {
		mlog.Error(ctx, "failed to get collection schema", mlog.String("collection_name", dit.GetCollectionName()), mlog.Err(err))
		return merr.Wrap(err, "failed to get collection schema")
	}
	schemaHelper := schema.SchemaHelper

	resp, err := dit.mixCoord.GetIndexStatistics(ctx, &indexpb.GetIndexStatisticsRequest{
		CollectionID: dit.collectionID, IndexName: dit.IndexName,
	})
	if err := merr.CheckRPCCall(resp, err); err != nil {
		return err
	}
	dit.result = &milvuspb.GetIndexStatisticsResponse{}
	dit.result.Status = resp.GetStatus()
	for _, indexInfo := range resp.IndexInfos {
		field, err := schemaHelper.GetFieldFromID(indexInfo.FieldID)
		if err != nil {
			mlog.Error(ctx, "failed to get collection field", mlog.Int64("field_id", indexInfo.FieldID), mlog.Err(err))
			return merr.WrapErrParameterInvalidMsg("failed to get collection field: %d", indexInfo.FieldID)
		}
		params := indexInfo.GetUserIndexParams()
		if params == nil {
			params = indexInfo.GetIndexParams()
		}
		desc := &milvuspb.IndexDescription{
			IndexName:            indexInfo.GetIndexName(),
			IndexID:              indexInfo.GetIndexID(),
			FieldName:            field.Name,
			Params:               params,
			IndexedRows:          indexInfo.GetIndexedRows(),
			TotalRows:            indexInfo.GetTotalRows(),
			State:                indexInfo.GetState(),
			IndexStateFailReason: indexInfo.GetIndexStateFailReason(),
			MinIndexVersion:      indexInfo.GetMinIndexVersion(),
			MaxIndexVersion:      indexInfo.GetMaxIndexVersion(),
		}
		dit.result.IndexDescriptions = append(dit.result.IndexDescriptions, desc)
	}
	return err
}

func (dit *GetIndexStatisticsTask) PostExecute(ctx context.Context) error {
	return nil
}

type DropIndexTask struct {
	baseTask
	Condition
	ctx context.Context
	*milvuspb.DropIndexRequest
	mixCoord types.MixCoordClient
	result   *commonpb.Status

	collectionID UniqueID
}

func (dit *DropIndexTask) TraceCtx() context.Context {
	return dit.ctx
}

func (dit *DropIndexTask) ID() UniqueID {
	return dit.Base.MsgID
}

func (dit *DropIndexTask) SetID(uid UniqueID) {
	dit.Base.MsgID = uid
}

func (dit *DropIndexTask) Name() string {
	return DropIndexTaskName
}

func (dit *DropIndexTask) Type() commonpb.MsgType {
	return dit.Base.MsgType
}

func (dit *DropIndexTask) BeginTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *DropIndexTask) EndTs() Timestamp {
	return dit.Base.Timestamp
}

func (dit *DropIndexTask) SetTs(ts Timestamp) {
	dit.Base.Timestamp = ts
}

func (dit *DropIndexTask) OnEnqueue() error {
	if dit.Base == nil {
		dit.Base = commonpbutil.NewMsgBase()
	}
	dit.Base.MsgType = commonpb.MsgType_DropIndex
	dit.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (dit *DropIndexTask) PreExecute(ctx context.Context) error {
	collID, err := dit.GetMetaCache().GetCollectionID(ctx, dit.GetDbName(), dit.CollectionName)
	if err != nil {
		return err
	}
	dit.collectionID = collID

	return nil
}

func (dit *DropIndexTask) Execute(ctx context.Context) error {
	ctxLog := mlog.With()
	ctxLog.Info(ctx, "proxy drop index", mlog.Int64("collID", dit.collectionID),
		mlog.String("field_name", dit.FieldName),
		mlog.String("index_name", dit.IndexName),
		mlog.String("db_name", dit.DbName),
	)

	indexName, noop, err := resolveIndexName(
		ctx, dit.GetMetaCache(), dit.mixCoord,
		dit.GetDbName(), dit.GetCollectionName(), dit.collectionID,
		dit.GetIndexName(), dit.GetFieldName(), true,
	)
	if err != nil {
		dit.result = merr.Status(err)
		return err
	}
	if noop {
		dit.result = merr.Success()
		return nil
	}

	dit.result, err = dit.mixCoord.DropIndex(ctx, &indexpb.DropIndexRequest{
		CollectionID: dit.collectionID,
		PartitionIDs: nil,
		IndexName:    indexName,
		DropAll:      false,
	})
	if err = merr.CheckRPCCall(dit.result, err); err != nil {
		ctxLog.Warn(ctx, "drop index failed", mlog.Err(err))
		return err
	}
	return nil
}

func (dit *DropIndexTask) PostExecute(ctx context.Context) error {
	return nil
}

// Deprecated: use DescribeIndexTask instead
type GetIndexBuildProgressTask struct {
	baseTask
	Condition
	*milvuspb.GetIndexBuildProgressRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.GetIndexBuildProgressResponse

	collectionID UniqueID
}

func (gibpt *GetIndexBuildProgressTask) TraceCtx() context.Context {
	return gibpt.ctx
}

func (gibpt *GetIndexBuildProgressTask) ID() UniqueID {
	return gibpt.Base.MsgID
}

func (gibpt *GetIndexBuildProgressTask) SetID(uid UniqueID) {
	gibpt.Base.MsgID = uid
}

func (gibpt *GetIndexBuildProgressTask) Name() string {
	return GetIndexBuildProgressTaskName
}

func (gibpt *GetIndexBuildProgressTask) Type() commonpb.MsgType {
	return gibpt.Base.MsgType
}

func (gibpt *GetIndexBuildProgressTask) BeginTs() Timestamp {
	return gibpt.Base.Timestamp
}

func (gibpt *GetIndexBuildProgressTask) EndTs() Timestamp {
	return gibpt.Base.Timestamp
}

func (gibpt *GetIndexBuildProgressTask) SetTs(ts Timestamp) {
	gibpt.Base.Timestamp = ts
}

func (gibpt *GetIndexBuildProgressTask) OnEnqueue() error {
	gibpt.Base = commonpbutil.NewMsgBase()
	gibpt.Base.MsgType = commonpb.MsgType_GetIndexBuildProgress
	gibpt.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (gibpt *GetIndexBuildProgressTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(gibpt.CollectionName); err != nil {
		return err
	}

	return nil
}

func (gibpt *GetIndexBuildProgressTask) Execute(ctx context.Context) error {
	collectionName := gibpt.CollectionName
	collectionID, err := gibpt.GetMetaCache().GetCollectionID(ctx, gibpt.GetDbName(), collectionName)
	if err != nil { // err is not nil if collection not exists
		return err
	}
	gibpt.collectionID = collectionID

	indexName, _, err := resolveIndexName(
		ctx, gibpt.GetMetaCache(), gibpt.mixCoord,
		gibpt.GetDbName(), collectionName, collectionID,
		gibpt.GetIndexName(), gibpt.GetFieldName(), false,
	)
	if err != nil {
		gibpt.result = &milvuspb.GetIndexBuildProgressResponse{Status: merr.Status(err)}
		return err
	}

	resp, err := gibpt.mixCoord.GetIndexBuildProgress(ctx, &indexpb.GetIndexBuildProgressRequest{
		CollectionID: collectionID,
		IndexName:    indexName,
	})
	if err = merr.CheckRPCCall(resp, err); err != nil {
		return err
	}

	gibpt.result = &milvuspb.GetIndexBuildProgressResponse{
		Status:      resp.Status,
		TotalRows:   resp.GetTotalRows(),
		IndexedRows: resp.GetIndexedRows(),
	}

	return nil
}

func (gibpt *GetIndexBuildProgressTask) PostExecute(ctx context.Context) error {
	return nil
}

// Deprecated: use DescribeIndexTask instead
type GetIndexStateTask struct {
	baseTask
	Condition
	*milvuspb.GetIndexStateRequest
	ctx      context.Context
	mixCoord types.MixCoordClient
	result   *milvuspb.GetIndexStateResponse

	collectionID UniqueID
}

func (gist *GetIndexStateTask) TraceCtx() context.Context {
	return gist.ctx
}

func (gist *GetIndexStateTask) ID() UniqueID {
	return gist.Base.MsgID
}

func (gist *GetIndexStateTask) SetID(uid UniqueID) {
	gist.Base.MsgID = uid
}

func (gist *GetIndexStateTask) Name() string {
	return GetIndexStateTaskName
}

func (gist *GetIndexStateTask) Type() commonpb.MsgType {
	return gist.Base.MsgType
}

func (gist *GetIndexStateTask) BeginTs() Timestamp {
	return gist.Base.Timestamp
}

func (gist *GetIndexStateTask) EndTs() Timestamp {
	return gist.Base.Timestamp
}

func (gist *GetIndexStateTask) SetTs(ts Timestamp) {
	gist.Base.Timestamp = ts
}

func (gist *GetIndexStateTask) OnEnqueue() error {
	gist.Base = commonpbutil.NewMsgBase()
	gist.Base.MsgType = commonpb.MsgType_GetIndexState
	gist.Base.SourceID = paramtable.GetNodeID()
	return nil
}

func (gist *GetIndexStateTask) PreExecute(ctx context.Context) error {
	if err := validateCollectionName(gist.CollectionName); err != nil {
		return err
	}

	return nil
}

func (gist *GetIndexStateTask) Execute(ctx context.Context) error {
	collectionID, err := gist.GetMetaCache().GetCollectionID(ctx, gist.GetDbName(), gist.CollectionName)
	if err != nil {
		return err
	}

	indexName, _, err := resolveIndexName(
		ctx, gist.GetMetaCache(), gist.mixCoord,
		gist.GetDbName(), gist.CollectionName, collectionID,
		gist.GetIndexName(), gist.GetFieldName(), false,
	)
	if err != nil {
		gist.result = &milvuspb.GetIndexStateResponse{Status: merr.Status(err)}
		return err
	}

	state, err := gist.mixCoord.GetIndexState(ctx, &indexpb.GetIndexStateRequest{
		CollectionID: collectionID,
		IndexName:    indexName,
	})
	if err = merr.CheckRPCCall(state, err); err != nil {
		return err
	}

	gist.result = &milvuspb.GetIndexStateResponse{
		Status:     merr.Success(),
		State:      state.GetState(),
		FailReason: state.GetFailReason(),
	}
	return nil
}

func (gist *GetIndexStateTask) PostExecute(ctx context.Context) error {
	return nil
}
