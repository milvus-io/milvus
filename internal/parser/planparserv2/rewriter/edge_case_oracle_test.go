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

package rewriter_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	parser "github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/parser/planparserv2/rewriter"
	"github.com/milvus-io/milvus/internal/util/exprutil"
)

// ---------------------------------------------------------------------------
// Main test entry point
// ---------------------------------------------------------------------------

func TestRewriterEdgeCaseOracle(t *testing.T) {
	ds := ecLoadDataset(t)
	helper := ecBuildSchemaHelper(t)
	rows := ecBuildTortureRows()

	// Partition cases cleanly into pure-rewriter suites vs cross-component suites
	// so `go test ... -run TestRewriterEdgeCaseOracle/Rewriter` runs cleanly even
	// on branches that have not yet rebased onto #56797 (NaN parser rejection) or
	// #56798 (exprutil/delete guards).
	var (
		okEquivCases         []ecCase
		astInvariantCases    []ecCase
		precedenceCases      []ecCase
		foldingGuardCases    []ecCase
		parserNaNCases       []ecCase
		crossCompProxyCases  []ecCase
		classifiedCaseCounts = map[string]int{}
	)

	pureFoldingProxyIDs := map[string]bool{
		"C09-04": true,
		"C09-05": true,
		"C09-06": true,
		"C09-07": true,
		"C09-08": true,
		"C09-15": true,
		"C09-16": true,
	}

	for _, tc := range ds.Cases {
		classifiedCaseCounts[tc.ID]++
		switch tc.ExpectedKind {
		case "ok_equiv":
			okEquivCases = append(okEquivCases, tc)
		case "ast_invariant":
			astInvariantCases = append(astInvariantCases, tc)
		case "parse_error":
			if tc.Category == "ieee754_nan_and_inf" {
				parserNaNCases = append(parserNaNCases, tc)
			} else {
				precedenceCases = append(precedenceCases, tc)
			}
		case "proxy_guard", "proxy_guard_error":
			if pureFoldingProxyIDs[tc.ID] {
				foldingGuardCases = append(foldingGuardCases, tc)
			} else {
				crossCompProxyCases = append(crossCompProxyCases, tc)
			}
		default:
			t.Fatalf("unknown expected_kind %q for case %s", tc.ExpectedKind, tc.ID)
		}
	}

	t.Run("DatasetCoverage", func(t *testing.T) {
		total := len(okEquivCases) + len(astInvariantCases) + len(precedenceCases) +
			len(foldingGuardCases) + len(parserNaNCases) + len(crossCompProxyCases)
		require.Equal(t, len(ds.Cases), total, "every case in testdata/rewriter_edge_cases/*.json must be classified")
		require.Equal(t, len(ds.Cases), len(classifiedCaseCounts), "duplicate case ID detected")
	})

	t.Run("Rewriter", func(t *testing.T) {
		t.Run("DifferentialEquivalence_And_Invariants", func(t *testing.T) {
			for _, tc := range okEquivCases {
				tc := tc
				t.Run(tc.ID+"_"+tc.Category, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)

					planNoOpt, rawNoOpt, err := ecParsePlan(t, helper, tc.Expr, tpl, false, false)
					require.NoError(t, err, "expr=%s", tc.Expr)
					exprNoOpt, err := exprutil.ParseExprFromPlan(planNoOpt)
					require.NoError(t, err)

					planOpt, rawOpt, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
					require.NoError(t, err, "expr=%s", tc.Expr)
					exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
					require.NoError(t, err)

					require.NotNil(t, rawNoOpt)
					require.NotNil(t, rawOpt)

					invOpts := ecInvariantOpts{rawHasJSONContains: ecHasRawJSONContains(rawOpt)}

					// 1. 3VL equivalence: raw == noopt == opt (+ reordered evaluation).
					ecAssertSameEval(t, rawNoOpt, exprNoOpt, rows, tc.ID+"[raw vs noopt]")
					ecAssertSameEval(t, rawOpt, exprOpt, rows, tc.ID+"[raw vs opt]")

					// 2. Execution-layer structural invariants on BOTH noopt and opt.
					ecAssertExecInvariants(t, exprNoOpt, invOpts, tc.ID+"[noopt]")
					ecAssertExecInvariants(t, exprOpt, invOpts, tc.ID+"[opt]")

					// 3. Idempotence: Rewrite(Rewrite(e)) == Rewrite(e) in 3VL semantics.
					exprOptAgain := ecRewriteExpr(t, exprOpt, true)
					ecAssertSameEval(t, exprOpt, exprOptAgain, rows, tc.ID+"[idempotent]")
					ecAssertExecInvariants(t, exprOptAgain, invOpts, tc.ID+"[idempotent]")

					// 4. Commutativity: swapping AND/OR operands before rewrite preserves 3VL semantics.
					swappedRaw := ecSwapAndOr(rawOpt)
					swappedOpt := ecRewriteExpr(t, swappedRaw, true)
					ecAssertSameEval(t, rawOpt, swappedOpt, rows, tc.ID+"[commuted]")
					ecAssertExecInvariants(t, swappedOpt, invOpts, tc.ID+"[commuted]")

					// 5. Negated 3VL probe: not (<expr>) must match ecTriNot(raw) across all rows.
					if tc.NegatedProbe {
						negStr := fmt.Sprintf("not (%s)", tc.Expr)
						negPlanNoOpt, negRaw, err := ecParsePlan(t, helper, negStr, tpl, false, false)
						require.NoError(t, err, "negated=%s", negStr)
						negExprNoOpt, err := exprutil.ParseExprFromPlan(negPlanNoOpt)
						require.NoError(t, err)

						negPlanOpt, _, err := ecParsePlan(t, helper, negStr, tpl, true, false)
						require.NoError(t, err, "negated=%s", negStr)
						negExprOpt, err := exprutil.ParseExprFromPlan(negPlanOpt)
						require.NoError(t, err)

						negInvOpts := ecInvariantOpts{rawHasJSONContains: ecHasRawJSONContains(negRaw)}
						ecAssertSameEval(t, negRaw, negExprNoOpt, rows, tc.ID+"[not raw vs noopt]")
						ecAssertSameEval(t, negRaw, negExprOpt, rows, tc.ID+"[not raw vs opt]")
						ecAssertExecInvariants(t, negExprNoOpt, negInvOpts, tc.ID+"[not noopt]")
						ecAssertExecInvariants(t, negExprOpt, negInvOpts, tc.ID+"[not opt]")

						for _, row := range rows {
							wantNeg := ecTriNot(ecEvalExpr(t, rawOpt, row))
							gotNeg := ecEvalExpr(t, negExprOpt, row)
							if wantNeg != gotNeg {
								t.Fatalf("%s[not oracle] mismatch on row %q: ecTriNot(raw)=%v negOpt=%v\nraw: %v\nnegOpt: %v",
									tc.ID, row.name, wantNeg, gotNeg, rawOpt, negExprOpt)
							}
						}
					}
				})
			}
		})

		t.Run("DirectAST_Invariants", func(t *testing.T) {
			for _, tc := range astInvariantCases {
				tc := tc
				t.Run(tc.ID+"_"+tc.Category, func(t *testing.T) {
					ecRunDirectASTCase(t, tc, helper, rows)
				})
			}
		})

		t.Run("PrecedenceAndFoldingContracts", func(t *testing.T) {
			for _, tc := range precedenceCases {
				tc := tc
				t.Run(tc.ID+"_precedence", func(t *testing.T) {
					for _, opt := range []bool{false, true} {
						_, _, err := ecParsePlan(t, helper, tc.Expr, nil, opt, false)
						require.Error(t, err, "%s(opt=%v): expected parse error for %s", tc.ID, opt, tc.Expr)
					}
				})
			}

			for _, tc := range foldingGuardCases {
				tc := tc
				t.Run(tc.ID+"_folding", func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
					require.NoError(t, err, tc.Expr)
					exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
					require.NoError(t, err)
					ecAssertExecInvariants(t, exprOpt, ecInvariantOpts{}, tc.ID)

					switch tc.ID {
					case "C09-04", "C09-05":
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt), "%s must fold to root AlwaysFalse: %v", tc.ID, exprOpt)
					case "C09-06", "C09-15", "C09-16":
						require.True(t, parser.IsAlwaysTruePlan(planOpt), "%s must fold to AlwaysTruePlan so Delete/unlimited Query guard triggers: %v", tc.ID, exprOpt)
					case "C09-07", "C09-08":
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt), "%s dead OR branch should leave valid key_field == 20: %v", tc.ID, exprOpt)
						keys := exprutil.ParseKeys(exprOpt, exprutil.PartitionKey)
						require.Len(t, keys, 1)
						require.Equal(t, int64(20), keys[0].GetInt64Val())
					default:
						t.Fatalf("unhandled folding guard case %s", tc.ID)
					}
				})
			}
		})
	})

	t.Run("CrossComponent", func(t *testing.T) {
		t.Run("ParserNaNRejection", func(t *testing.T) {
			for _, tc := range parserNaNCases {
				tc := tc
				t.Run(tc.ID, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					for _, opt := range []bool{false, true} {
						_, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
						require.Error(t, err, "%s(opt=%v): NaN expression must be rejected: %s", tc.ID, opt, tc.Expr)
					}
				})
			}
		})

		t.Run("PartitionKeyAndDeleteGuards", func(t *testing.T) {
			for _, tc := range crossCompProxyCases {
				tc := tc
				t.Run(tc.ID, func(t *testing.T) {
					tpl := ecBuildTemplateValues(t, tc.TemplateValues)
					switch tc.ID {
					case "C09-01", "C09-02", "C09-03":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt))
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))
					case "C09-09":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))
					case "C09-10", "C09-11":
						planOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, false)
						require.NoError(t, err)
						exprOpt, err := exprutil.ParseExprFromPlan(planOpt)
						require.NoError(t, err)
						require.True(t, rewriter.IsAlwaysFalseExpr(exprOpt))
						require.NoError(t, exprutil.ValidatePartitionKeyIsolation(exprOpt))

						planNoOpt, _, err := ecParsePlan(t, helper, tc.Expr, tpl, false, false)
						require.NoError(t, err)
						exprNoOpt, err := exprutil.ParseExprFromPlan(planNoOpt)
						require.NoError(t, err)
						require.Error(t, exprutil.ValidatePartitionKeyIsolation(exprNoOpt))
					case "C09-12", "C09-13":
						for _, opt := range []bool{false, true} {
							plan, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
							require.NoError(t, err, "opt=%v", opt)
							expr, err := exprutil.ParseExprFromPlan(plan)
							require.NoError(t, err)
							require.NoError(t, exprutil.ValidatePartitionKeyIsolation(expr), "opt=%v", opt)
							keys := exprutil.ParseKeys(expr, exprutil.PartitionKey)
							require.NotEmpty(t, keys, "opt=%v", opt)
							require.Equal(t, int64(10), keys[0].GetInt64Val(), "opt=%v", opt)
						}
					case "C09-14":
						for _, opt := range []bool{false, true} {
							plan, _, err := ecParsePlan(t, helper, tc.Expr, tpl, opt, false)
							require.NoError(t, err, "opt=%v", opt)
							expr, err := exprutil.ParseExprFromPlan(plan)
							require.NoError(t, err)
							require.Error(t, exprutil.ValidatePartitionKeyIsolation(expr), "opt=%v", opt)
						}
					case "C09-17", "C09-18":
						// Delete must reject approximate MBF1 bloom filter before constant folding erases it.
						_, _, err := ecParsePlan(t, helper, tc.Expr, tpl, true, true)
						require.Error(t, err, "%s: delete path must reject approximate bloom filter before folding", tc.ID)
					default:
						t.Fatalf("unhandled cross-component proxy guard case %s", tc.ID)
					}
				})
			}
		})
	})
}
