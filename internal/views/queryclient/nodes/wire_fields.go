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

package nodes

import (
	"context"
	"strings"
	"time"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/timestamptz"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

// Fields are owned metadata shells. Replace scalar payloads, never edit the
// buffers borrowed from the published frame.
func convertGeometry(ctx context.Context, fields []*schemapb.FieldData) error {
	for _, field := range fields {
		if field.GetType() != schemapb.DataType_Geometry {
			continue
		}
		scalar := field.GetScalars()
		if _, wkt := scalar.GetData().(*schemapb.ScalarField_GeometryWktData); scalar.GetData() == nil || wkt {
			continue
		}
		blobs := scalar.GetGeometryData().GetData()
		valid := typeutil.GetFieldDataValidData(field)
		values := make([]string, len(blobs))
		for i, blob := range blobs {
			if i < len(valid) && !valid[i] {
				continue
			}
			value, err := common.ConvertWKBToWKT(blob)
			if err != nil {
				mlog.Warn(ctx, "fail to validate geometry field search result", mlog.String("fieldName", field.GetFieldName()), mlog.Err(err))
				return err
			}
			values[i] = value
		}
		scalar.Data = &schemapb.ScalarField_GeometryWktData{GeometryWktData: &schemapb.GeometryWktArray{Data: values}}
		typeutil.SetFieldDataValidData(field, valid)
	}
	return nil
}

// FormatTimeFields replaces timestamps on owned columns. A nil field list
// requests ISO strings. Extraction preserves the requested component order.
func FormatTimeFields(ctx context.Context, fields []*schemapb.FieldData, timezone string, components []string) error {
	location, err := time.LoadLocation(timezone)
	if err != nil {
		mlog.Error(ctx, "invalid timezone", mlog.String("timezone", timezone), mlog.Err(err))
		if components != nil {
			return merr.WrapErrParameterInvalidMsg("got invalid timezone: %s", timezone)
		}
		return merr.WrapErrParameterInvalidMsg("got invalid default timezone: %s", timezone)
	}
	for _, field := range fields {
		if field.GetType() != schemapb.DataType_Timestamptz {
			continue
		}
		scalar := field.GetScalars()
		if scalar.GetTimestamptzData() == nil {
			if len(scalar.GetLongData().GetData()) > 0 {
				mlog.Warn(ctx, "field data is not Timestamptz data, but found LongData instead", mlog.String("fieldName", field.GetFieldName()))
				return merr.WrapErrParameterInvalidMsg("field data for '%s' is not Timestamptz data", field.GetFieldName())
			}
			continue
		}
		timestamps := scalar.GetTimestamptzData().GetData()
		if components == nil {
			iso := make([]string, len(timestamps))
			for i, ts := range timestamps {
				iso[i] = timestamptz.FormatTimeMicroWithoutTrailingZeros(time.UnixMicro(ts).In(location))
			}
			scalar.Data = &schemapb.ScalarField_StringData{StringData: &schemapb.StringArray{Data: iso}}
			continue
		}
		extracted := make([]*schemapb.ScalarField, len(timestamps))
		for i, ts := range timestamps {
			values, err := extractFields(time.UnixMicro(ts).In(location), components)
			if err != nil {
				return err
			}
			extracted[i] = &schemapb.ScalarField{Data: &schemapb.ScalarField_LongData{LongData: &schemapb.LongArray{Data: values}}}
		}
		scalar.Data = &schemapb.ScalarField_ArrayData{ArrayData: &schemapb.ArrayArray{Data: extracted, ElementType: schemapb.DataType_Int64}}
		field.Type = schemapb.DataType_Array
	}
	return nil
}

func extractFields(t time.Time, fieldList []string) ([]int64, error) {
	extractedValues := make([]int64, 0, len(fieldList))
	for _, field := range fieldList {
		var val int64
		switch strings.ToLower(field) {
		case common.TszYear:
			val = int64(t.Year())
		case common.TszMonth:
			val = int64(t.Month())
		case common.TszDay:
			val = int64(t.Day())
		case common.TszHour:
			val = int64(t.Hour())
		case common.TszMinute:
			val = int64(t.Minute())
		case common.TszSecond:
			val = int64(t.Second())
		case common.TszMicrosecond:
			val = int64(t.Nanosecond() / 1000)
		default:
			return nil, merr.WrapErrParameterInvalidMsg("unsupported field for extraction: %s, fields should be seprated by ',' or ' '", field)
		}
		extractedValues = append(extractedValues, val)
	}
	return extractedValues, nil
}
