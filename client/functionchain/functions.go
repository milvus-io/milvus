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

package functionchain

import (
	"fmt"
	"math"
	"reflect"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func helper(name string, cols ...ColumnRef) *Expr {
	args := make([]any, len(cols))
	for i, c := range cols {
		args[i] = c
	}
	e := NewExpr(name, args...)
	e.helper = true
	return e
}

// NumCombine combines column references (Col) and finite signed integer or
// floating-point literals (int, int8, int16, int32, int64, float32, float64).
// The default mode is sum. The first mode skips NULLs by default, while
// other modes propagate NULLs unless null_policy is set.
func NumCombine(args ...any) *Expr {
	e := NewExpr("num_combine", args...)
	e.helper = true
	return e.WithParam("mode", "sum")
}

// BoostScore produces an L0 boost score with no public column arguments.
// Set filter (string) and random_score (an object with optional field and int64
// seed entries) using WithParam. An omitted filter matches all candidates.
// Use literal values in filter. For templates, use a legacy FunctionScore.
// Non-matching rows produce NULL. Combine with $score using NumCombine and
// WithParam("null_policy", "skip") to preserve their original scores.
func BoostScore(weight float64) *Expr {
	return helper("boost_score").WithParam("weight", weight)
}

// Decay defaults to offset=0 and decay=0.5. WithParam overrides these defaults.
func Decay(value ColumnRef, function string, origin, scale any) *Expr {
	return helper("decay", value).WithParam("function", function).WithParam("origin", origin).WithParam("scale", scale).WithParam("offset", 0).WithParam("decay", 0.5)
}

func RoundDecimal(value ColumnRef, decimal int) *Expr {
	return helper("round_decimal", value).WithParam("decimal", decimal)
}

// XGBoost references a server-side UBJ FileResource; feature order is preserved.
// Set output="raw" with WithParam to request raw margin scores.
func XGBoost(modelResource string, features ...ColumnRef) *Expr {
	return helper("xgboost", features...).WithParam("model_resource", modelResource).WithParam("output", "default")
}

// RerankModel accepts provider-specific options through WithParam.
func RerankModel(value ColumnRef, queries []string) *Expr {
	return helper("rerank_model", value).WithParam("queries", queries)
}

func numeric(v any) bool {
	if v == nil {
		return false
	}
	switch reflect.TypeOf(v).Kind() {
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64, reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64, reflect.Float32, reflect.Float64:
		return true
	}
	return false
}

func oneOf(v any, values ...string) bool {
	s, ok := v.(string)
	if !ok {
		return false
	}
	for _, x := range values {
		if s == x {
			return true
		}
	}
	return false
}

func finiteNumber(v any) (float64, bool) {
	switch n := v.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case float32:
		f := float64(n)
		return f, !math.IsNaN(f) && !math.IsInf(f, 0)
	case float64:
		return n, !math.IsNaN(n) && !math.IsInf(n, 0)
	default:
		return 0, false
	}
}

func (e *Expr) validateNumCombine() error {
	hasColumn := false
	for _, arg := range e.Args {
		if col, ok := arg.(ColumnRef); ok && col.Name != "" {
			hasColumn = true
		} else if _, ok := finiteNumber(arg); !ok {
			return fmt.Errorf("num_combine: arguments must be non-empty columns or finite numbers")
		}
	}
	if !hasColumn {
		return fmt.Errorf("num_combine: requires at least one column")
	}
	lo, hasMin := e.Params["min_value"]
	hi, hasMax := e.Params["max_value"]
	if len(e.Args) < 2 && !hasMin && !hasMax {
		return fmt.Errorf("num_combine: requires at least two arguments without a clamp")
	}
	minValue, minOK := finiteNumber(lo)
	maxValue, maxOK := finiteNumber(hi)
	if (hasMin && !minOK) || (hasMax && !maxOK) {
		return fmt.Errorf("num_combine: min_value and max_value must be finite numbers")
	}
	if hasMin && hasMax && minValue > maxValue {
		return fmt.Errorf("num_combine: min_value must not exceed max_value")
	}
	if policy, ok := e.Params["null_policy"]; ok && !oneOf(policy, "propagate", "as_zero", "skip") {
		return fmt.Errorf("num_combine: unsupported null_policy")
	}

	mode := e.Params["mode"]
	weights, has := e.Params["weights"]
	if oneOf(mode, "sum", "multiply", "max", "min", "avg", "first") {
		if has {
			return fmt.Errorf("num_combine: weights require weighted or weighted_avg mode")
		}
		return nil
	}
	if !oneOf(mode, "weighted", "weighted_avg") {
		return fmt.Errorf("num_combine: unsupported mode")
	}
	if !has {
		return fmt.Errorf("num_combine: %s mode requires weights", mode)
	}
	v := reflect.ValueOf(weights)
	if (v.Kind() != reflect.Slice && v.Kind() != reflect.Array) || v.Len() != len(e.Args) {
		return fmt.Errorf("num_combine: weights must match argument count")
	}
	for i := 0; i < v.Len(); i++ {
		w, ok := finiteNumber(v.Index(i).Interface())
		if !ok {
			return fmt.Errorf("num_combine: weights must be finite numbers")
		}
		if mode == "weighted_avg" && w < 0 {
			return fmt.Errorf("num_combine: weighted_avg weights must be non-negative")
		}
	}
	return nil
}

func (e *Expr) validateHelper() error {
	if e.Name == "num_combine" {
		return e.validateNumCombine()
	}
	for _, a := range e.Args {
		c, ok := a.(ColumnRef)
		if !ok || c.Name == "" {
			return fmt.Errorf("%s arguments must be non-empty column references", e.Name)
		}
	}
	bad := func(s string) error { return fmt.Errorf("%s: %s", e.Name, s) }
	switch e.Name {
	case "boost_score":
		if len(e.Args) != 0 {
			return bad("does not accept public arguments")
		}
		if !numeric(e.Params["weight"]) {
			return bad("weight must be numeric")
		}
		weight := reflect.ValueOf(e.Params["weight"]).Convert(reflect.TypeOf(float64(0))).Float()
		if math.IsNaN(weight) || math.IsInf(weight, 0) || math.Abs(weight) > math.MaxFloat32 {
			return bad("weight must be a finite Float32 value")
		}
		if filter, exists := e.Params["filter"]; exists {
			if _, ok := filter.(string); !ok {
				return bad("filter must be a string")
			}
		}
		if random, exists := e.Params["random_score"]; exists {
			value, err := paramValue(random, 0)
			if err != nil {
				return bad("random_score: " + err.Error())
			}
			object := value.GetObjectValue()
			if object == nil {
				return bad("random_score must be an object")
			}
			for key, value := range object.Fields {
				switch key {
				case "field":
					if _, ok := value.Value.(*schemapb.FunctionParamValue_StringValue); !ok {
						return bad("random_score.field must be a string")
					}
				case "seed":
					if _, ok := value.Value.(*schemapb.FunctionParamValue_Int64Value); !ok {
						return bad("random_score.seed must be an int64")
					}
				default:
					return bad("unknown random_score parameter: " + key)
				}
			}
		}
	case "decay":
		if len(e.Args) != 1 {
			return bad("requires one column")
		}
		if !oneOf(e.Params["function"], "gauss", "exp", "linear") {
			return bad("unsupported function")
		}
		for _, k := range []string{"origin", "scale", "offset", "decay"} {
			if !numeric(e.Params[k]) {
				return bad(k + " must be numeric")
			}
		}
	case "round_decimal":
		if len(e.Args) != 1 {
			return bad("requires one column")
		}
		d, ok := e.Params["decimal"].(int)
		if !ok || d < 0 || d > 6 {
			return bad("decimal must be an integer in [0,6]")
		}
	case "xgboost":
		if len(e.Args) == 0 {
			return bad("requires at least one feature")
		}
		s, ok := e.Params["model_resource"].(string)
		if !ok || s == "" {
			return bad("model_resource must not be empty")
		}
		if !oneOf(e.Params["output"], "default", "raw") {
			return bad("unsupported output")
		}
	case "rerank_model":
		if len(e.Args) != 1 {
			return bad("requires one column")
		}
		q, ok := e.Params["queries"].([]string)
		if !ok || len(q) == 0 {
			return bad("queries must be a non-empty string slice")
		}
		for _, s := range q {
			if s == "" {
				return bad("queries must not contain empty strings")
			}
		}
	}
	return nil
}
