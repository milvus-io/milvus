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

package execution

import (
	"context"
	"fmt"

	"github.com/apache/arrow/go/v17/arrow"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/internal/util/function/chain"
	"github.com/milvus-io/milvus/internal/util/function/chain/expr"
	"github.com/milvus-io/milvus/internal/util/function/chain/types"
	"github.com/milvus-io/milvus/internal/util/segcore"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const (
	boostScoreColumnPrefix = "boost_score_"
	functionScoreColumn    = "function_score"
)

func boostScoreColumn(index int) string {
	return fmt.Sprintf("%s%d", boostScoreColumnPrefix, index)
}

func extractPlanScorers(serializedPlan []byte) ([]*planpb.ScoreFunction, error) {
	plan, err := extractPlanWithScorers(serializedPlan)
	if err != nil || plan == nil {
		return nil, err
	}
	return plan.GetScorers(), nil
}

const (
	planNodeFieldVectorAnns              = 1
	planNodeFieldPredicates              = 2
	planNodeFieldQuery                   = 4
	vectorAnnsFieldQueryInfo             = 4
	planNodeFieldScorers                 = 6
	planNodeFieldScoreOption             = 8
	planNodeFieldQuerynodeFunctionChains = 10
)

// visitPlanFields skips length-delimited expression trees without decoding them.
func visitPlanFields(data []byte, visit func(protowire.Number, []byte) error) error {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return protowire.ParseError(n)
		}
		// ConsumeTag also accepts MessageSet field numbers, which exceed
		// the maximum for an ordinary PlanNode field.
		if num > protowire.MaxValidNumber {
			return protowire.ParseError(-2) // invalid field number
		}
		data = data[n:]
		if typ == protowire.BytesType {
			value, size := protowire.ConsumeBytes(data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			if err := visit(num, value); err != nil {
				return err
			}
			data = data[size:]
		} else {
			size := protowire.ConsumeFieldValue(num, typ, data)
			if size < 0 {
				return protowire.ParseError(size)
			}
			data = data[size:]
		}
	}
	return nil
}

func extractPlanWithScorers(serializedPlan []byte) (*planpb.PlanNode, error) {
	plan, _, err := scanSearchPlan(serializedPlan, false)
	return plan, err
}

// scanSearchPlan decodes reranking inputs and, for view searches, scheduling
// metadata. In particular, VectorANNS.predicates is skipped as a single field.
func scanSearchPlan(serializedPlan []byte, withQueryInfo bool) (*planpb.PlanNode, *planpb.QueryInfo, error) {
	var plan *planpb.PlanNode
	var info *planpb.QueryInfo
	err := visitPlanFields(serializedPlan, func(num protowire.Number, value []byte) error {
		switch num {
		case planNodeFieldVectorAnns:
			if !withQueryInfo {
				return nil
			}
			return visitPlanFields(value, func(field protowire.Number, data []byte) error {
				if field != vectorAnnsFieldQueryInfo {
					return nil
				}
				if info == nil {
					info = &planpb.QueryInfo{}
				}
				return proto.UnmarshalOptions{Merge: true}.Unmarshal(data, info)
			})
		case planNodeFieldPredicates, planNodeFieldQuery:
			info = nil // A different oneof member replaces vector_anns.
			return nil
		case planNodeFieldScorers, planNodeFieldScoreOption, planNodeFieldQuerynodeFunctionChains:
		default:
			return nil
		}
		if plan == nil {
			plan = &planpb.PlanNode{}
		}
		switch num {
		case planNodeFieldScorers:
			scorer := &planpb.ScoreFunction{}
			plan.Scorers = append(plan.Scorers, scorer)
			return proto.Unmarshal(value, scorer)
		case planNodeFieldScoreOption:
			if plan.ScoreOption == nil {
				plan.ScoreOption = &planpb.ScoreOption{}
			}
			return proto.UnmarshalOptions{Merge: true}.Unmarshal(value, plan.ScoreOption)
		default:
			fc := &schemapb.FunctionChain{}
			plan.QuerynodeFunctionChains = append(plan.QuerynodeFunctionChains, fc)
			return proto.Unmarshal(value, fc)
		}
	})
	if err != nil {
		return nil, nil, err
	}
	return plan, info, nil
}

func functionModeToScoreCombineMode(mode planpb.FunctionMode) (string, error) {
	switch mode {
	case planpb.FunctionMode_FunctionModeMultiply:
		return expr.ModeMultiply, nil
	case planpb.FunctionMode_FunctionModeSum:
		return expr.ModeSum, nil
	default:
		return "", merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: unknown function mode %s", mode.String()))
	}
}

func boostModeToScoreCombineMode(mode planpb.BoostMode) (string, error) {
	switch mode {
	case planpb.BoostMode_BoostModeMultiply:
		return expr.ModeMultiply, nil
	case planpb.BoostMode_BoostModeSum:
		return expr.ModeSum, nil
	default:
		return "", merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: unknown boost mode %s", mode.String()))
	}
}

type preparedBoostScore struct {
	scorers      []*planpb.ScoreFunction
	functionMode string
	boostMode    string
}

func prepareBoostScore(plan *planpb.PlanNode) (*preparedBoostScore, error) {
	if plan == nil || len(plan.GetScorers()) == 0 {
		return nil, nil
	}

	functionMode, err := functionModeToScoreCombineMode(plan.GetScoreOption().GetFunctionMode())
	if err != nil {
		return nil, err
	}
	boostMode, err := boostModeToScoreCombineMode(plan.GetScoreOption().GetBoostMode())
	if err != nil {
		return nil, err
	}
	return &preparedBoostScore{
		scorers:      plan.GetScorers(),
		functionMode: functionMode,
		boostMode:    boostMode,
	}, nil
}

var boostScoreRunnerFactory = newSegmentBoostScoreRunner

type boostScoreFunc func(context.Context, segments.Segment, *segcore.SearchRequest, *planpb.ScoreFunction, *arrow.Chunked) (*arrow.Chunked, error)

func newSegmentBoostScoreRunner(scoreFunc boostScoreFunc, segment segments.Segment, searchReq *segcore.SearchRequest, scorer *planpb.ScoreFunction) expr.BoostScoreRunner {
	return func(ctx context.Context, offsets *arrow.Chunked) (*arrow.Chunked, error) {
		return scoreFunc(ctx, segment, searchReq, scorer, offsets)
	}
}

func buildBoostScoreChain(
	df *chain.DataFrame,
	segment segments.Segment,
	searchReq *segcore.SearchRequest,
	scorers []*planpb.ScoreFunction,
	scoreFunc boostScoreFunc,
	functionMode string,
	boostMode string,
) (*chain.FuncChain, error) {
	boostChain := chain.NewFuncChainWithAllocator(defaultAllocator).
		SetName("l0-rerank").
		SetStage(types.StageL0Rerank)

	boostScoreColumns, err := appendBoostScoreColumns(boostChain, segment, searchReq, scorers, scoreFunc)
	if err != nil {
		return nil, err
	}

	functionScoreCol, err := appendFunctionScoreColumn(boostChain, boostScoreColumns, functionMode)
	if err != nil {
		return nil, err
	}

	if err := appendFinalBoostScore(boostChain, functionScoreCol, boostMode); err != nil {
		return nil, err
	}

	return appendL0RerankReduceContract(boostChain), nil
}

func appendBoostScoreColumns(
	boostChain *chain.FuncChain,
	segment segments.Segment,
	searchReq *segcore.SearchRequest,
	scorers []*planpb.ScoreFunction,
	scoreFunc boostScoreFunc,
) ([]string, error) {
	boostScoreColumns := make([]string, 0, len(scorers))
	for scorerIdx, scorer := range scorers {
		outputCol := boostScoreColumn(scorerIdx)
		boostExpr, err := expr.NewBoostScoreExpr(boostScoreRunnerFactory(scoreFunc, segment, searchReq, scorer))
		if err != nil {
			return nil, err
		}
		boostChain.Map(boostExpr, []string{types.SegOffsetFieldName}, []string{outputCol})
		boostScoreColumns = append(boostScoreColumns, outputCol)
	}
	return boostScoreColumns, nil
}

func appendFunctionScoreColumn(boostChain *chain.FuncChain, boostScoreColumns []string, functionMode string) (string, error) {
	if len(boostScoreColumns) == 1 {
		return boostScoreColumns[0], nil
	}

	functionCombineExpr, err := expr.NewNumCombineExpr(functionMode, nil, expr.WithNullPolicy(expr.NumCombineNullSkip))
	if err != nil {
		return "", err
	}
	boostChain.Map(functionCombineExpr, boostScoreColumns, []string{functionScoreColumn})
	return functionScoreColumn, nil
}

func appendFinalBoostScore(boostChain *chain.FuncChain, functionScoreCol string, boostMode string) error {
	finalCombineExpr, err := expr.NewNumCombineExpr(boostMode, nil, expr.WithNullPolicy(expr.NumCombineNullSkip))
	if err != nil {
		return err
	}
	boostChain.Map(finalCombineExpr,
		[]string{types.ScoreFieldName, functionScoreCol},
		[]string{types.ScoreFieldName})
	return nil
}

func (t *Search) applyBoostScores(segDFs []*chain.DataFrame, searchedSegments []segments.Segment, searchReq *segcore.SearchRequest) error {
	plan, err := extractPlanWithScorers(t.req.GetReq().GetSerializedExprPlan())
	if err != nil {
		return merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: failed to parse search plan scorers: %v", err))
	}
	prepared, err := prepareBoostScore(plan)
	if err != nil {
		return err
	}
	return t.applyPreparedBoostScores(segDFs, prepared, searchedSegments, searchReq)
}

func (t *Search) applyPreparedBoostScores(segDFs []*chain.DataFrame, prepared *preparedBoostScore, searchedSegments []segments.Segment, searchReq *segcore.SearchRequest) error {
	if len(segDFs) != len(searchedSegments) {
		return merr.WrapErrServiceInternal(fmt.Sprintf("boost_score: DataFrame count %d does not match segment count %d", len(segDFs), len(searchedSegments)))
	}
	if prepared == nil {
		return nil
	}

	scoreFunc := segments.AsyncComputeScorerScoresOnChunkedOffsets
	return executeL0RerankChains(t.ctx, segDFs, func(_ context.Context, i int, df *chain.DataFrame) (*chain.FuncChain, error) {
		return buildBoostScoreChain(
			df,
			searchedSegments[i],
			searchReq,
			prepared.scorers,
			scoreFunc,
			prepared.functionMode,
			prepared.boostMode,
		)
	}, "boost_score")
}
