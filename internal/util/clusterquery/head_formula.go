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

package clusterquery

import (
	"context"
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/casbin/govaluate"

	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// ProbeShape pins the compiled formula, so all scopes of a request use
// the same policy even if the configuration changes during routing.
type headPolicy struct {
	fixed   int64
	formula *govaluate.EvaluableExpression
}

type cachedHeadPolicy struct {
	raw    string
	policy headPolicy
}

var (
	headVariable       = regexp.MustCompile(`\b__[a-z][a-z0-9_]*\b`)
	lastHeadPolicy     atomic.Pointer[cachedHeadPolicy]
	defaultHeadFormula = func() *govaluate.EvaluableExpression {
		expr, err := compileHeadFormula(paramtable.DefaultClusterHeadTopK)
		if err != nil {
			panic(err)
		}
		return expr
	}()
)

func headMath(n int, fn func(float64, float64) float64) govaluate.ExpressionFunction {
	return func(args ...any) (any, error) {
		if len(args) != n {
			return nil, merr.WrapErrServiceInternalMsg("wrong number of headTopK function arguments")
		}
		var values [2]float64
		for i, arg := range args {
			x, ok := arg.(float64)
			if !ok {
				return nil, merr.WrapErrServiceInternalMsg("headTopK requires numeric arguments")
			}
			values[i] = x
		}
		return fn(values[0], values[1]), nil
	}
}

func compileHeadFormula(raw string) (*govaluate.EvaluableExpression, error) {
	key, rhs, assigned := strings.Cut(raw, "=")
	if len(raw) > 4096 || (assigned && strings.TrimSpace(key) != "__head_topk") {
		return nil, merr.WrapErrServiceInternalMsg("expected a headTopK expression of up to 4096 bytes")
	}
	if !assigned {
		rhs = raw
	}
	unary := func(fn func(float64) float64) govaluate.ExpressionFunction {
		return headMath(1, func(x, _ float64) float64 { return fn(x) })
	}
	// govaluate requires brackets around names starting with underscores.
	expr, err := govaluate.NewEvaluableExpressionWithFunctions(headVariable.ReplaceAllString(rhs, "[$0]"), map[string]govaluate.ExpressionFunction{
		"sqrt": unary(math.Sqrt), "log2": unary(math.Log2), "exp": unary(math.Exp), "tanh": unary(math.Tanh),
		"ceil": unary(math.Ceil), "round": unary(math.Round), "floor": unary(math.Floor),
		"pow": headMath(2, math.Pow), "max": headMath(2, math.Max), "min": headMath(2, math.Min),
		"cap": headMath(2, func(x, limit float64) float64 {
			if limit > 0 {
				return min(x, limit)
			}
			return x
		}),
	})
	if err != nil {
		return nil, merr.Wrap(err, "invalid headTopK expression")
	}
	for _, token := range expr.Tokens() {
		switch token.Kind {
		case govaluate.VARIABLE:
			switch token.Value {
			case "__topk", "__nq", "__total_rows", "__active_centroids", "__pass_ratio":
			default:
				return nil, merr.WrapErrServiceInternalMsg("unknown headTopK input %v", token.Value)
			}
		case govaluate.MODIFIER, govaluate.PREFIX:
			switch token.Value {
			case "+", "-", "*", "/":
			default:
				return nil, merr.WrapErrServiceInternalMsg("unsupported headTopK operator %v", token.Value)
			}
		case govaluate.NUMERIC, govaluate.FUNCTION, govaluate.CLAUSE, govaluate.CLAUSE_CLOSE, govaluate.SEPARATOR:
		default:
			return nil, merr.WrapErrServiceInternalMsg("unsupported headTopK token %v", token.Kind)
		}
	}
	sentinel := map[string]any{
		"__topk":             10.0,
		"__nq":               1.0,
		"__total_rows":       10000.0,
		"__active_centroids": 100.0,
		"__pass_ratio":       0.5,
	}
	if _, ok := evalHead(expr, sentinel); !ok {
		return nil, merr.WrapErrServiceInternalMsg("invalid headTopK formula or function arity")
	}
	return expr, nil
}

func loadHeadPolicy(raw string) headPolicy {
	raw = strings.TrimSpace(raw)
	prev := lastHeadPolicy.Load()
	if prev != nil && prev.raw == raw {
		return prev.policy
	}
	next := &cachedHeadPolicy{raw: raw}
	switch raw {
	case "0", "", paramtable.DefaultClusterHeadTopK:
		// The zero policy selects the embedded default.
	default:
		if fixed, err := strconv.ParseInt(raw, 10, 64); err == nil && fixed > 0 {
			next.policy.fixed = fixed
		} else if expr, err := compileHeadFormula(raw); err == nil {
			next.policy.formula = expr
		} else {
			if prev != nil {
				next.policy = prev.policy
			}
			mlog.RatedWarn(context.TODO(), 1, "Ignoring invalid cluster headTopK", mlog.Err(err))
		}
	}
	lastHeadPolicy.CompareAndSwap(prev, next)
	return next.policy
}

func evalHead(expr *govaluate.EvaluableExpression, inputs map[string]any) (float64, bool) {
	value, err := expr.Evaluate(inputs)
	probes, ok := value.(float64)
	return probes, err == nil && ok && probes > 0 && !math.IsInf(probes, 0)
}

// Only the head formula expands K. The original K is retained in all hints.
func (s ProbeShape) probeCount(active int, rows int64, passRatio float64) int64 {
	if active <= 0 {
		return 0
	}
	if s.policy.fixed > 0 {
		return min(s.policy.fixed, int64(active))
	}
	if !(passRatio > 0 && passRatio <= 1) {
		passRatio = 1
	}
	inputs := map[string]any{
		"__topk": float64(s.topk), "__nq": float64(s.nq),
		"__active_centroids": float64(active), "__total_rows": float64(rows), "__pass_ratio": passRatio,
	}
	if expr := s.policy.formula; expr != nil {
		if result, ok := evalHead(expr, inputs); ok {
			return int64(min(float64(active), math.Ceil(result)))
		}
		mlog.RatedWarn(context.TODO(), 1, "Invalid headTopK result, using default formula")
	}
	probes, ok := evalHead(defaultHeadFormula, inputs)
	if !ok {
		return int64(active)
	}
	return int64(min(float64(active), math.Ceil(probes)))
}
