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

package dql

import (
	"encoding/json"
	"strings"

	"github.com/tidwall/gjson"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/internal/views/queryclient"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const CalcDistanceKey = queryclient.CalcDistanceKey

// parseCalcDistance reads the calc_distance key from query params and parses it
// into a spec skeleton holding the raw reference input (array or expression
// string) and the requested metric/field names. Schema-dependent validation and
// expression resolution happen in resolveCalcDistance.
func parseCalcDistance(queryParamsPair []*commonpb.KeyValuePair) (*queryclient.CalcDistanceRequest, error) {
	raw, err := funcutil.GetAttrByKeyFromRepeatedKV(CalcDistanceKey, queryParamsPair)
	if err != nil {
		// key absent: no calc_distance requested
		return nil, nil
	}

	if !gjson.Valid(raw) {
		return nil, merr.WrapErrParameterInvalidMsg("%s must be a valid JSON object", CalcDistanceKey)
	}

	var request struct {
		MetricType string          `json:"metric_type"`
		Field      string          `json:"field"`
		Vector     json.RawMessage `json:"vector"`
		OutputName string          `json:"output_name"`
	}
	if err := json.Unmarshal([]byte(raw), &request); err != nil {
		return nil, merr.Combine(merr.Wrapf(err, "%s must be a JSON object", CalcDistanceKey), merr.ErrParameterInvalid)
	}
	if request.MetricType == "" {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires metric_type", CalcDistanceKey)
	}
	if request.Field == "" {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires field", CalcDistanceKey)
	}
	if len(request.Vector) == 0 {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires vector", CalcDistanceKey)
	}
	if request.OutputName == "" {
		return nil, merr.WrapErrParameterInvalidMsg("%s requires output_name", CalcDistanceKey)
	}

	spec := &queryclient.CalcDistanceRequest{
		MetricType: strings.ToUpper(request.MetricType),
		FieldName:  request.Field,
		OutputName: request.OutputName,
	}
	// The spec carries the target field name for schema resolution later.
	// refVector or the expression string are both stored on the spec below.

	// vector is either a JSON array/object (direct vector, interpretation
	// depends on the target field's data type) or a JSON string (single-vector
	// expression). Distinguish by the first byte.
	switch request.Vector[0] {
	case '[', '{':
		// direct vector; kept raw and interpreted in resolveCalcDistance once
		// the target field's data type is known
		spec.Vector = request.Vector
	case '"':
		// expression string, resolved later
		var expr string
		if err := json.Unmarshal(request.Vector, &expr); err != nil {
			return nil, merr.Combine(merr.Wrapf(err, "%s.vector expression parse failed", CalcDistanceKey), merr.ErrParameterInvalid)
		}
		if expr == "" {
			return nil, merr.WrapErrParameterInvalidMsg("%s.vector expression must not be an empty string", CalcDistanceKey)
		}
		spec.Expression = expr
	default:
		return nil, merr.WrapErrParameterInvalidMsg("%s.vector must be a vector array/object or a single-vector expression string", CalcDistanceKey)
	}

	return spec, nil
}
