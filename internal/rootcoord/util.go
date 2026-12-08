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

package rootcoord

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/samber/lo"
	"golang.org/x/sync/errgroup"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/json"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/internal/util/proxyutil"
	"github.com/milvus-io/milvus/internal/util/schemautil"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/metricsinfo"
	"github.com/milvus-io/milvus/pkg/v3/util/parameterutil"
	"github.com/milvus-io/milvus/pkg/v3/util/tsoutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// EqualKeyPairArray check whether 2 KeyValuePairs are equal
func IsSubsetOfProperties(src, target []*commonpb.KeyValuePair) bool {
	tmpMap := make(map[string]string)
	for _, p := range target {
		tmpMap[p.Key] = p.Value
	}
	for _, p := range src {
		// new key value in src
		val, ok := tmpMap[p.Key]
		if !ok {
			return false
		}
		if val != p.Value {
			return false
		}
	}
	return true
}

// EncodeMsgPositions serialize []*MsgPosition into string
func EncodeMsgPositions(msgPositions []*msgstream.MsgPosition) (string, error) {
	if len(msgPositions) == 0 {
		return "", nil
	}
	resByte, err := json.Marshal(msgPositions)
	if err != nil {
		return "", err
	}
	return string(resByte), nil
}

// DecodeMsgPositions deserialize string to []*MsgPosition
func DecodeMsgPositions(str string, msgPositions *[]*msgstream.MsgPosition) error {
	if str == "" || str == "null" {
		return nil
	}
	return json.Unmarshal([]byte(str), msgPositions)
}

func Int64TupleSliceToMap(s []common.Int64Tuple) map[int]common.Int64Tuple {
	ret := make(map[int]common.Int64Tuple, len(s))
	for i, e := range s {
		ret[i] = e
	}
	return ret
}

func Int64TupleMapToSlice(s map[int]common.Int64Tuple) []common.Int64Tuple {
	ret := make([]common.Int64Tuple, 0, len(s))
	for _, e := range s {
		ret = append(ret, e)
	}
	return ret
}

func CheckMsgType(got, expect commonpb.MsgType) error {
	if got != expect {
		return merr.WrapErrServiceInternalMsg("invalid msg type, expect %s, but got %s", expect, got)
	}
	return nil
}

type TimeTravelRequest interface {
	GetBase() *commonpb.MsgBase
	GetTimeStamp() Timestamp
}

func getTravelTs(req TimeTravelRequest) Timestamp {
	if req.GetTimeStamp() == 0 {
		return typeutil.MaxTimestamp
	}
	return req.GetTimeStamp()
}

func isMaxTs(ts Timestamp) bool {
	return ts == typeutil.MaxTimestamp
}

func getCollectionRateLimitConfigDefaultValue(configKey string) float64 {
	switch configKey {
	case common.CollectionInsertRateMaxKey:
		return Params.QuotaConfig.DMLMaxInsertRatePerCollection.GetAsFloat()
	case common.CollectionInsertRateMinKey:
		return Params.QuotaConfig.DMLMinInsertRatePerCollection.GetAsFloat()
	case common.CollectionDeleteRateMaxKey:
		return Params.QuotaConfig.DMLMaxDeleteRatePerCollection.GetAsFloat()
	case common.CollectionDeleteRateMinKey:
		return Params.QuotaConfig.DMLMinDeleteRatePerCollection.GetAsFloat()
	case common.CollectionBulkLoadRateMaxKey:
		return Params.QuotaConfig.DMLMaxBulkLoadRatePerCollection.GetAsFloat()
	case common.CollectionBulkLoadRateMinKey:
		return Params.QuotaConfig.DMLMinBulkLoadRatePerCollection.GetAsFloat()
	case common.CollectionQueryRateMaxKey:
		return Params.QuotaConfig.DQLMaxQueryRatePerCollection.GetAsFloat()
	case common.CollectionQueryRateMinKey:
		return Params.QuotaConfig.DQLMinQueryRatePerCollection.GetAsFloat()
	case common.CollectionSearchRateMaxKey:
		return Params.QuotaConfig.DQLMaxSearchRatePerCollection.GetAsFloat()
	case common.CollectionSearchRateMinKey:
		return Params.QuotaConfig.DQLMinSearchRatePerCollection.GetAsFloat()
	case common.CollectionDiskQuotaKey:
		return Params.QuotaConfig.DiskQuotaPerCollection.GetAsFloat()
	default:
		return float64(0)
	}
}

func getCollectionRateLimitConfig(properties map[string]string, configKey string) float64 {
	return getRateLimitConfig(properties, configKey, getCollectionRateLimitConfigDefaultValue(configKey))
}

func validQuotaRate(rate float64) bool {
	return rate >= 0 && rate <= math.MaxFloat64
}

func getRateLimitConfig(properties map[string]string, configKey string, configValue float64) float64 {
	megaBytes2Bytes := func(v float64) float64 {
		return v * 1024.0 * 1024.0
	}
	toBytesIfNecessary := func(rate float64) float64 {
		switch configKey {
		case common.CollectionInsertRateMaxKey:
			return megaBytes2Bytes(rate)
		case common.CollectionInsertRateMinKey:
			return megaBytes2Bytes(rate)
		case common.CollectionDeleteRateMaxKey:
			return megaBytes2Bytes(rate)
		case common.CollectionDeleteRateMinKey:
			return megaBytes2Bytes(rate)
		case common.CollectionBulkLoadRateMaxKey:
			return megaBytes2Bytes(rate)
		case common.CollectionBulkLoadRateMinKey:
			return megaBytes2Bytes(rate)
		case common.CollectionQueryRateMaxKey:
			return rate
		case common.CollectionQueryRateMinKey:
			return rate
		case common.CollectionSearchRateMaxKey:
			return rate
		case common.CollectionSearchRateMinKey:
			return rate
		case common.CollectionDiskQuotaKey:
			return megaBytes2Bytes(rate)

		default:
			return float64(0)
		}
	}

	v, ok := properties[configKey]
	if ok {
		rate, err := strconv.ParseFloat(v, 64)
		if err != nil {
			mlog.Warn(context.TODO(), "invalid configuration for collection dml rate",
				mlog.String("config item", configKey),
				mlog.String("config value", v))
			return configValue
		}

		rateInBytes := toBytesIfNecessary(rate)
		if !validQuotaRate(rateInBytes) {
			return configValue
		}
		return rateInBytes
	}

	return configValue
}

func getQueryCoordMetrics(ctx context.Context, mixCoord types.MixCoord) (*metricsinfo.QueryCoordTopology, error) {
	req, err := metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	if err != nil {
		return nil, err
	}
	// Use direct topology method to avoid JSON marshal/unmarshal overhead in MixCoord mode
	return mixCoord.GetQueryCoordTopology(ctx, req)
}

func getDataCoordTopology(ctx context.Context, mixCoord types.MixCoord) (*metricsinfo.DataCoordTopology, error) {
	req, err := metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	if err != nil {
		return nil, err
	}
	// Use direct topology method to avoid JSON marshal/unmarshal overhead in MixCoord mode
	return mixCoord.GetDataCoordTopology(ctx, req)
}

func getConnectedDataNodeMetrics(ctx context.Context, mixCoord types.MixCoord) ([]metricsinfo.DataNodeInfos, error) {
	req, err := metricsinfo.ConstructRequestByMetricType(metricsinfo.SystemInfoMetrics)
	if err != nil {
		return nil, err
	}
	return mixCoord.GetConnectedDataNodeMetrics(ctx, req)
}

func getProxyMetrics(ctx context.Context, proxies proxyutil.ProxyClientManagerInterface) ([]*metricsinfo.ProxyInfos, error) {
	resp, err := proxies.GetProxyMetrics(ctx)
	if err != nil {
		return nil, err
	}

	ret := make([]*metricsinfo.ProxyInfos, 0, len(resp))
	for _, rsp := range resp {
		proxyMetric := &metricsinfo.ProxyInfos{}
		err = metricsinfo.UnmarshalComponentInfos(rsp.GetResponse(), proxyMetric)
		if err != nil {
			return nil, err
		}
		ret = append(ret, proxyMetric)
	}

	return ret, nil
}

func CheckTimeTickLagExceeded(ctx context.Context, mixcoord types.MixCoord, maxDelay time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, GetMetricsTimeout)
	defer cancel()

	now := time.Now()
	group := &errgroup.Group{}
	queryNodeTTDelay := typeutil.NewConcurrentMap[string, time.Duration]()
	dataNodeTTDelay := typeutil.NewConcurrentMap[string, time.Duration]()

	group.Go(func() error {
		queryCoordTopology, err := getQueryCoordMetrics(ctx, mixcoord)
		if err != nil {
			return err
		}

		for _, queryNodeMetric := range queryCoordTopology.Cluster.ConnectedNodes {
			qm := queryNodeMetric.QuotaMetrics
			if qm != nil {
				if qm.Fgm.NumFlowGraph > 0 && qm.Fgm.MinFlowGraphChannel != "" {
					minTt, _ := tsoutil.ParseTS(qm.Fgm.MinFlowGraphTt)
					delay := now.Sub(minTt)

					if delay.Milliseconds() >= maxDelay.Milliseconds() {
						queryNodeTTDelay.Insert(qm.Fgm.MinFlowGraphChannel, delay)
					}
				}
			}
		}
		return nil
	})

	// get Data cluster metrics
	group.Go(func() error {
		dataNodeMetrics, err := getConnectedDataNodeMetrics(ctx, mixcoord)
		if err != nil {
			return err
		}

		for _, dataNodeMetric := range dataNodeMetrics {
			dm := dataNodeMetric.QuotaMetrics
			if dm != nil {
				if dm.Fgm.NumFlowGraph > 0 && dm.Fgm.MinFlowGraphChannel != "" {
					minTt, _ := tsoutil.ParseTS(dm.Fgm.MinFlowGraphTt)
					delay := now.Sub(minTt)

					if delay.Milliseconds() >= maxDelay.Milliseconds() {
						dataNodeTTDelay.Insert(dm.Fgm.MinFlowGraphChannel, delay)
					}
				}
			}
		}
		return nil
	})

	err := group.Wait()
	if err != nil {
		return err
	}

	var maxLagChannel string
	var maxLag time.Duration
	findMaxLagChannel := func(params ...*typeutil.ConcurrentMap[string, time.Duration]) {
		for _, param := range params {
			param.Range(func(k string, v time.Duration) bool {
				if v > maxLag {
					maxLag = v
					maxLagChannel = k
				}
				return true
			})
		}
	}

	var errStr string
	findMaxLagChannel(queryNodeTTDelay)
	if maxLag > 0 && len(maxLagChannel) != 0 {
		errStr = fmt.Sprintf("query max timetick lag:%s on channel:%s", maxLag, maxLagChannel)
	}
	maxLagChannel = ""
	maxLag = 0
	findMaxLagChannel(dataNodeTTDelay)
	if maxLag > 0 && len(maxLagChannel) != 0 {
		if errStr != "" {
			errStr += ", "
		}
		errStr += fmt.Sprintf("data max timetick lag:%s on channel:%s", maxLag, maxLagChannel)
	}
	if errStr != "" {
		return merr.WrapErrServiceInternalMsg("max timetick lag execced threhold: %s", errStr)
	}

	return nil
}

func checkNestedArrayTypeSchemaCapacity(fieldSchema *schemapb.FieldSchema) error {
	if !typeutil.IsNestedArrayTypeSchema(fieldSchema.GetTypeSchema()) {
		return nil
	}
	maxArrayCapacity := Params.ProxyCfg.MaxArrayCapacity.GetAsInt64()
	var rootCapacity int64
	for typeSchema := fieldSchema.GetTypeSchema(); typeSchema.GetArrayElement() != nil; typeSchema = typeSchema.GetArrayElement() {
		maxCapacity, err := parameterutil.GetMaxCapacityFromTypeSchema(typeSchema)
		if err != nil {
			return err
		}
		if maxCapacity <= 0 || maxCapacity > maxArrayCapacity {
			return merr.WrapErrParameterInvalidMsg(
				"the maximum capacity specified for a Array should be in (0, %d]",
				maxArrayCapacity)
		}
		if rootCapacity == 0 {
			rootCapacity = maxCapacity
		}
	}

	mirrorCapacity, err, hasMirror := common.GetInt64Value(
		fieldSchema.GetTypeParams(), common.MaxCapacityKey)
	if err != nil {
		return merr.WrapErrParameterInvalidMsg(
			"the value for %s of field %s must be an integer",
			common.MaxCapacityKey, fieldSchema.GetName())
	}
	if hasMirror && mirrorCapacity != rootCapacity {
		return merr.WrapErrParameterInvalidMsg(
			"type param %s of nested array field %s must match type_schema root capacity %d",
			common.MaxCapacityKey, fieldSchema.GetName(), rootCapacity)
	}
	return nil
}

func checkFieldSchema(fieldSchemas []*schemapb.FieldSchema) error {
	return validateFieldSchemas(fieldSchemas, false, false)
}

func checkFieldParams(params []*commonpb.KeyValuePair, kind string, allowStored bool) error {
	if allowStored {
		// Old snapshots may repeat identical pairs. Keep conflicting values visible to validation.
		params = lo.UniqBy(params, func(p *commonpb.KeyValuePair) [2]string {
			return [2]string{p.GetKey(), p.GetValue()}
		})
	}
	return typeutil.CheckDupKvPairs(params, kind)
}

func validateFieldSchemas(fieldSchemas []*schemapb.FieldSchema, fromSnapshot, verifiedMilvusTable bool) error {
	for _, fieldSchema := range fieldSchemas {
		if err := schemautil.RejectInternalFieldTypeParams(fieldSchema); err != nil {
			return err
		}
		if err := typeutil.ValidateFieldTypeSchema(fieldSchema); err != nil {
			return err
		}
		if fieldSchema.GetElementNullable() && fieldSchema.GetDataType() != schemapb.DataType_Array {
			return merr.WrapErrParameterInvalidMsg("element_nullable requires an Array field, field name = %s", fieldSchema.GetName())
		}
		if typeutil.IsNestedArrayTypeSchema(fieldSchema.GetTypeSchema()) {
			return merr.WrapErrParameterInvalidMsg("nested array can only be in a struct array field, field name: %s", fieldSchema.GetName())
		}
		if err := checkNestedArrayTypeSchemaCapacity(fieldSchema); err != nil {
			return err
		}
		if fieldSchema.GetDataType() == schemapb.DataType_ArrayOfStruct {
			msg := fmt.Sprintf("Invalid field type, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
			return merr.WrapErrParameterInvalidMsg(msg)
		}
		if fieldSchema.GetDataType() == schemapb.DataType_ArrayOfVector {
			msg := fmt.Sprintf("ArrayOfVector is only supported in struct array field, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
			return merr.WrapErrParameterInvalidMsg(msg)
		}
		if fieldSchema.GetNullable() && fieldSchema.IsPrimaryKey {
			msg := fmt.Sprintf("primary field not support null, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
			return merr.WrapErrParameterInvalidMsg(msg)
		}
		allowStored := fromSnapshot || (verifiedMilvusTable && !typeutil.IsExternalSystemOrVirtualField(fieldSchema.GetName()))
		if err := checkFieldParams(fieldSchema.GetTypeParams(), "type", allowStored); err != nil {
			return err
		}
		if err := validateLocalFormat(fieldSchema); err != nil {
			return err
		}
		if err := checkFieldParams(fieldSchema.GetIndexParams(), "index", allowStored); err != nil {
			return err
		}
		if fieldSchema.GetDefaultValue() != nil {
			if fieldSchema.IsPrimaryKey {
				msg := fmt.Sprintf("primary field not support default_value, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			dtype := fieldSchema.GetDataType()
			if dtype == schemapb.DataType_Array || typeutil.IsVectorType(dtype) {
				msg := fmt.Sprintf("type not support default_value, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			if dtype == schemapb.DataType_JSON && !fieldSchema.IsDynamic {
				msg := fmt.Sprintf("type not support default_value, type:%s, name:%s", fieldSchema.GetDataType().String(), fieldSchema.GetName())
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			if dtype == schemapb.DataType_Geometry {
				if err := checkGeometryDefaultValue(fieldSchema.GetDefaultValue(), allowStored); err != nil {
					return err
				}
				continue
			}
			errTypeMismatch := func(fieldName, fieldType, defaultValueType string) error {
				msg := fmt.Sprintf("type (%s) of field (%s) is not equal to the type(%s) of default_value", fieldType, fieldName, defaultValueType)
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			switch fieldSchema.GetDefaultValue().Data.(type) {
			case *schemapb.ValueField_BoolData:
				if dtype != schemapb.DataType_Bool {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Bool")
				}
			case *schemapb.ValueField_IntData:
				if dtype != schemapb.DataType_Int32 && dtype != schemapb.DataType_Int16 && dtype != schemapb.DataType_Int8 {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Int")
				}
				defaultValue := fieldSchema.GetDefaultValue().GetIntData()
				if dtype == schemapb.DataType_Int16 {
					if defaultValue > math.MaxInt16 || defaultValue < math.MinInt16 {
						return merr.WrapErrParameterInvalidRange(math.MinInt16, math.MaxInt16, defaultValue, "default value out of range")
					}
				}
				if dtype == schemapb.DataType_Int8 {
					if defaultValue > math.MaxInt8 || defaultValue < math.MinInt8 {
						return merr.WrapErrParameterInvalidRange(math.MinInt8, math.MaxInt8, defaultValue, "default value out of range")
					}
				}
			case *schemapb.ValueField_LongData:
				if dtype != schemapb.DataType_Int64 {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Int64")
				}
			case *schemapb.ValueField_FloatData:
				if dtype != schemapb.DataType_Float {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Float")
				}
			case *schemapb.ValueField_DoubleData:
				if dtype != schemapb.DataType_Double {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Double")
				}
			case *schemapb.ValueField_TimestamptzData:
				if dtype != schemapb.DataType_Timestamptz {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Timestamptz")
				}
			case *schemapb.ValueField_StringData:
				if dtype != schemapb.DataType_VarChar && dtype != schemapb.DataType_Timestamptz {
					if dtype != schemapb.DataType_VarChar {
						return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_VarChar")
					}
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_Timestamptz")
				}
				if dtype == schemapb.DataType_VarChar {
					maxLength, err := parameterutil.GetMaxLength(fieldSchema)
					if err != nil {
						return err
					}
					defaultValueLength := len(fieldSchema.GetDefaultValue().GetStringData())
					if int64(defaultValueLength) > maxLength {
						msg := fmt.Sprintf("the length (%d) of string exceeds max length (%d)", defaultValueLength, maxLength)
						return merr.WrapErrParameterInvalid("valid length string", "string length exceeds max length", msg)
					}
				}
			case *schemapb.ValueField_BytesData:
				if dtype != schemapb.DataType_JSON {
					return errTypeMismatch(fieldSchema.GetName(), dtype.String(), "DataType_SJON")
				}
				defVal := fieldSchema.GetDefaultValue().GetBytesData()
				jsonData := make(map[string]interface{})
				if err := json.Unmarshal(defVal, &jsonData); err != nil {
					mlog.Info(context.TODO(), "invalid default json value, milvus only support json map",
						mlog.ByteString("data", defVal),
						mlog.Err(err),
					)
					return merr.WrapErrParameterInvalidErr(err, "invalid default json value, milvus only supports json map")
				}
			default:
				return merr.WrapErrParameterInvalidMsg("unsupported or empty default value for field %s", fieldSchema.GetName())
			}
		}
	}

	return nil
}

// rejectInternalStructSubFieldParams rejects user-supplied sub-fields that carry
// any internal marker (used by AddStructField where ops parameters are disallowed).
func rejectInternalStructSubFieldParams(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, structField := range schemas {
		for _, field := range structField.GetFields() {
			if err := schemautil.RejectInternalFieldTypeParams(field); err != nil {
				return err
			}
		}
	}
	return nil
}

// rejectStructSubFieldOriginMarkers rejects user-supplied sub-fields that carry
// the internal added-child origin marker. It is not part of checkStructArrayFieldSchema
// because that check also runs on an existing struct merged with an added
// sub-field, whose earlier added sub-fields carry the marker legitimately.
func rejectStructSubFieldOriginMarkers(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, structField := range schemas {
		for _, field := range structField.GetFields() {
			if err := schemautil.RejectStructSubFieldOriginParams(field); err != nil {
				return err
			}
		}
	}
	return nil
}

// validateRestoredStructSubFieldOriginMarkers checks the internal origin marker
// on restored struct sub-fields (including RestoreExternalSnapshot, which reads
// schema metadata from a caller-selected URI). Every marked sub-field must be
// element-nullable with value "true" and have a field ID greater than every
// unmarked (original) sibling, and every non-empty struct must retain at least
// one unmarked sub-field so CheckStructKeepsOriginalSubField and old-segment
// sibling lookup remain valid.
func validateRestoredStructSubFieldOriginMarkers(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, structField := range schemas {
		fields := structField.GetFields()
		if len(fields) == 0 {
			continue
		}
		hasOriginal := false
		maxOriginalID := int64(0)
		var addedFields []*schemapb.FieldSchema
		for _, field := range fields {
			marked := false
			for _, kv := range field.GetTypeParams() {
				if kv.GetKey() != common.StructSubFieldAddedKey {
					continue
				}
				if kv.GetValue() != "true" {
					return merr.WrapErrParameterInvalidMsg(
						"type param %s of field %q must be \"true\", got %q",
						common.StructSubFieldAddedKey, field.GetName(), kv.GetValue())
				}
				marked = true
			}
			if !marked {
				if !hasOriginal || field.GetFieldID() > maxOriginalID {
					maxOriginalID = field.GetFieldID()
				}
				hasOriginal = true
				continue
			}
			if !field.GetElementNullable() {
				return merr.WrapErrParameterInvalidMsg(
					"added sub-field %q of struct field %q must set element_nullable=true",
					field.GetName(), structField.GetName())
			}
			addedFields = append(addedFields, field)
		}
		if !hasOriginal {
			return merr.WrapErrParameterInvalidMsg(
				"struct field %q must keep at least one original sub-field without %s",
				structField.GetName(), common.StructSubFieldAddedKey)
		}
		for _, field := range addedFields {
			if field.GetFieldID() <= maxOriginalID {
				return merr.WrapErrParameterInvalidMsg(
					"added sub-field %q of struct field %q has field ID %d, which must be greater than original sub-field ID %d",
					field.GetName(), structField.GetName(), field.GetFieldID(), maxOriginalID)
			}
		}
	}
	return nil
}

func checkStructArrayFieldSchema(schemas []*schemapb.StructArrayFieldSchema) error {
	for _, schema := range schemas {
		if len(schema.GetFields()) == 0 {
			return merr.WrapErrParameterInvalidMsg("empty fields in StructArrayField is not allowed")
		}

		for _, field := range schema.GetFields() {
			if err := typeutil.ValidateFieldTypeSchema(field); err != nil {
				return err
			}
			if field.GetElementNullable() && field.GetDataType() != schemapb.DataType_Array && field.GetDataType() != schemapb.DataType_ArrayOfVector {
				return merr.WrapErrParameterInvalidMsg("element_nullable is only valid for Array and ArrayOfVector fields, field name = %s", field.GetName())
			}
			if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
				inner := field.GetTypeSchema().GetArrayElement()
				if _, ok := inner.GetArrayElement().GetKind().(*schemapb.TypeSchema_LeafType); !ok {
					return merr.WrapErrParameterInvalidMsg("nested array field %s supports exactly one nested array level", field.GetName())
				}
				if field.GetTypeSchema().GetNullable() != field.GetNullable() {
					return merr.WrapErrParameterInvalidMsg("nested array field %s type_schema root nullable=%t must match field nullable=%t",
						field.GetName(), field.GetTypeSchema().GetNullable(), field.GetNullable())
				}
				if inner.GetNullable() != field.GetElementNullable() {
					return merr.WrapErrParameterInvalidMsg("nested array field %s type_schema inner nullable=%t must match element_nullable=%t",
						field.GetName(), inner.GetNullable(), field.GetElementNullable())
				}
			}
			if err := checkNestedArrayTypeSchemaCapacity(field); err != nil {
				return err
			}
			if field.GetDataType() != schemapb.DataType_Array && field.GetDataType() != schemapb.DataType_ArrayOfVector {
				msg := fmt.Sprintf("fields in StructArrayField can only be array or array of vector, but field %s is %s", field.Name, field.DataType.String())
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			switch field.GetElementType() {
			case schemapb.DataType_ArrayOfVector:
				return merr.WrapErrParameterInvalidMsg("nested ArrayOfVector is not supported for field %s", field.GetName())
			case schemapb.DataType_ArrayOfStruct:
				return merr.WrapErrParameterInvalidMsg("nested ArrayOfStruct is not supported for field %s", field.GetName())
			}

			if field.IsPartitionKey || field.IsPrimaryKey {
				msg := fmt.Sprintf("partition key or primary key can not be in struct array field. data type:%s, element type:%s, name:%s",
					field.DataType.String(), field.ElementType.String(), field.Name)
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			if field.GetDefaultValue() != nil {
				msg := fmt.Sprintf("fields in struct array field not support default_value, data type:%s, element type:%s, name:%s",
					field.DataType.String(), field.ElementType.String(), field.Name)
				return merr.WrapErrParameterInvalidMsg(msg)
			}
			if err := typeutil.CheckDupKvPairs(field.GetTypeParams(), "type"); err != nil {
				return err
			}
			if err := validateLocalFormat(field); err != nil {
				return err
			}
			if err := typeutil.CheckDupKvPairs(field.GetIndexParams(), "index"); err != nil {
				return err
			}

			// If struct is not nullable, sub-fields must not be nullable individually
			if !schema.GetNullable() && field.GetNullable() {
				return merr.WrapErrParameterInvalidMsg("sub-field in non-nullable struct cannot be nullable individually, set nullable on the struct instead: structName=%s, subFieldName=%s",
					schema.Name, field.Name)
			}
			if schema.GetNullable() && !field.GetNullable() {
				return merr.WrapErrParameterInvalidMsg("sub-field %s nullable=false must match nullable struct %s", field.GetName(), schema.GetName())
			}
		}
		if err := checkStructArrayFieldMaxCapacity(schema); err != nil {
			return err
		}
	}
	return nil
}

func getStructSubFieldMaxCapacity(structName string, field *schemapb.FieldSchema) (int64, error) {
	typeParams := field.GetTypeParams()
	if typeutil.IsNestedArrayTypeSchema(field.GetTypeSchema()) {
		typeParams = field.GetTypeSchema().GetTypeParams()
	}
	maxArrayCapacity := Params.ProxyCfg.MaxArrayCapacity.GetAsInt64()
	for _, param := range typeParams {
		if param.GetKey() != common.MaxCapacityKey {
			continue
		}
		maxCapacity, err := strconv.ParseInt(param.GetValue(), 10, 64)
		if err != nil {
			return 0, merr.WrapErrParameterInvalidMsg("the value for %s of field %s in struct array field %s must be an integer",
				common.MaxCapacityKey, field.GetName(), structName)
		}
		if maxCapacity > maxArrayCapacity || maxCapacity <= 0 {
			return 0, merr.WrapErrParameterInvalidMsg("the maximum capacity specified for a Array should be in (0, %d]", maxArrayCapacity)
		}
		return maxCapacity, nil
	}
	return 0, merr.WrapErrParameterMissingMsg("type param(%s) should be specified for field %s in struct array field %s",
		common.MaxCapacityKey, field.GetName(), structName)
}

func checkStructArrayFieldMaxCapacity(schema *schemapb.StructArrayFieldSchema) error {
	var expectedMaxCapacity int64
	hasExpectedMaxCapacity := false
	for _, field := range schema.GetFields() {
		maxCapacity, err := getStructSubFieldMaxCapacity(schema.GetName(), field)
		if err != nil {
			return err
		}
		if !hasExpectedMaxCapacity {
			expectedMaxCapacity = maxCapacity
			hasExpectedMaxCapacity = true
			continue
		}
		if maxCapacity != expectedMaxCapacity {
			return merr.WrapErrParameterInvalidMsg("all sub-fields in struct array field must have the same max_capacity: structName=%s, subFieldName=%s, max_capacity=%d, expected=%d",
				schema.GetName(), field.GetName(), maxCapacity, expectedMaxCapacity)
		}
	}
	return nil
}

func validateLocalFormat(fieldSchema *schemapb.FieldSchema) error {
	for _, kv := range fieldSchema.GetTypeParams() {
		if kv.GetKey() == common.LocalFormatKey {
			switch kv.GetValue() {
			case common.LocalFormatRaw:
				// valid
			case common.LocalFormatVortex:
				if fieldSchema.GetIsPrimaryKey() {
					return merr.WrapErrParameterInvalidMsg(
						"local_format vortex is not supported for primary key field '%s'",
						fieldSchema.GetName())
				}
				if typeutil.IsVectorType(fieldSchema.GetDataType()) {
					return merr.WrapErrParameterInvalidMsg(
						"local_format vortex is not supported for vector field '%s'",
						fieldSchema.GetName())
				}
			default:
				return merr.WrapErrParameterInvalidMsg(
					"invalid local_format '%s' for field '%s', supported: raw, vortex",
					kv.GetValue(), fieldSchema.GetName())
			}
			break
		}
	}
	return nil
}

func validateFieldDataType(fieldSchemas []*schemapb.FieldSchema) error {
	for _, field := range fieldSchemas {
		if _, ok := schemapb.DataType_name[int32(field.GetDataType())]; !ok || field.GetDataType() == schemapb.DataType_None {
			return merr.WrapErrParameterInvalid("Invalid field", fmt.Sprintf("field data type: %s is not supported", field.GetDataType()))
		}
	}
	return nil
}

func validateStructArrayFieldDataType(fieldSchemas []*schemapb.StructArrayFieldSchema) error {
	for _, field := range fieldSchemas {
		if len(field.Fields) == 0 {
			return merr.WrapErrParameterInvalid("Invalid field", "empty fields in StructArrayField")
		}
		for _, subField := range field.GetFields() {
			if subField.GetDataType() != schemapb.DataType_Array && subField.GetDataType() != schemapb.DataType_ArrayOfVector {
				return merr.WrapErrParameterInvalidMsg("fields in StructArrayField can only be array or array of vector, but field %s is %s", subField.Name, subField.DataType.String())
			}
			if _, ok := schemapb.DataType_name[int32(subField.GetElementType())]; !ok || subField.GetElementType() == schemapb.DataType_None {
				return merr.WrapErrParameterInvalid("Invalid field", fmt.Sprintf("field data type: %s is not supported", subField.GetElementType()))
			}
		}
	}
	return nil
}

func maxAssignedFieldIDFromSchema(schema *schemapb.CollectionSchema) int64 {
	maxFieldID := int64(common.StartOfUserFieldID)
	if schema == nil {
		return maxFieldID
	}
	for _, field := range schema.GetFields() {
		if field.GetFieldID() > maxFieldID {
			maxFieldID = field.GetFieldID()
		}
	}
	for _, structField := range schema.GetStructArrayFields() {
		if structField.GetFieldID() > maxFieldID {
			maxFieldID = structField.GetFieldID()
		}
		for _, subField := range structField.GetFields() {
			if subField.GetFieldID() > maxFieldID {
				maxFieldID = subField.GetFieldID()
			}
		}
	}
	for _, kv := range schema.GetProperties() {
		if kv.GetKey() != common.MaxFieldIDKey {
			continue
		}
		v, err := strconv.ParseInt(kv.GetValue(), 10, 64)
		if err != nil {
			mlog.Warn(context.TODO(), "failed to parse max_field_id property, metadata may be corrupted",
				mlog.String("value", kv.GetValue()),
				mlog.Err(err),
			)
		} else if v > maxFieldID {
			maxFieldID = v
		}
		break
	}
	return maxFieldID
}

// updateMaxFieldIDProperty returns a new properties slice with max_field_id set.
// The original slice is not modified.
func updateMaxFieldIDProperty(properties []*commonpb.KeyValuePair, maxFieldID int64) []*commonpb.KeyValuePair {
	result := make([]*commonpb.KeyValuePair, 0, len(properties)+1)
	found := false
	for _, kv := range properties {
		if kv.GetKey() == common.MaxFieldIDKey {
			v, err := strconv.ParseInt(kv.GetValue(), 10, 64)
			if err != nil {
				mlog.Warn(context.TODO(), "failed to parse max_field_id property, metadata may be corrupted",
					mlog.String("value", kv.GetValue()),
					mlog.Err(err),
				)
			} else if v > maxFieldID {
				maxFieldID = v
			}
			result = append(result, &commonpb.KeyValuePair{
				Key:   common.MaxFieldIDKey,
				Value: strconv.FormatInt(maxFieldID, 10),
			})
			found = true
			continue
		}
		result = append(result, kv)
	}
	if !found {
		result = append(result, &commonpb.KeyValuePair{
			Key:   common.MaxFieldIDKey,
			Value: strconv.FormatInt(maxFieldID, 10),
		})
	}
	return result
}

func ensureCollectionMaxFieldIDProperty(coll *model.Collection) {
	if coll == nil {
		return
	}
	coll.Properties = updateMaxFieldIDProperty(coll.Properties, maxAssignedFieldIDFromSchema(coll.SchemaView()))
}

func nextFunctionID(coll *model.Collection) int64 {
	maxFunctionID := int64(common.StartOfUserFunctionID)
	for _, function := range coll.Functions {
		if function.ID > maxFunctionID {
			maxFunctionID = function.ID
		}
	}
	return maxFunctionID + 1
}
