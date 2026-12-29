/*
 * # Licensed to the LF AI & Data foundation under one
 * # or more contributor license agreements. See the NOTICE file
 * # distributed with this work for additional information
 * # regarding copyright ownership. The ASF licenses this file
 * # to you under the Apache License, Version 2.0 (the
 * # "License"); you may not use this file except in compliance
 * # with the License. You may obtain a copy of the License at
 * #
 * #     http://www.apache.org/licenses/LICENSE-2.0
 * #
 * # Unless required by applicable law or agreed to in writing, software
 * # distributed under the License is distributed on an "AS IS" BASIS,
 * # WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * # See the License for the specific language governing permissions and
 * # limitations under the License.
 */

package function

import (
	"context"
	"math"
	"sync"

	"github.com/samber/lo"

	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/pkg/v3/config"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/util/conc"
	"github.com/milvus-io/milvus/pkg/v3/util/hardware"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const analyzerParams = "analyzer_params"

var (
	getAnalyzerPool = sync.OnceValue(func() *conc.Pool[struct{}] {
		return newAnalyzerPool(&paramtable.Get().FunctionCfg.AnalyzerConcurrencyPerCPUCore)
	})
	getWriteAnalyzerPool = sync.OnceValue(func() *conc.Pool[struct{}] {
		return newAnalyzerPool(&paramtable.Get().FunctionCfg.AnalyzerWriteConcurrencyPerCPUCore)
	})
)

func newAnalyzerPool(cfg *paramtable.ParamItem) *conc.Pool[struct{}] {
	pool := conc.NewPool[struct{}](1)
	var mu sync.Mutex
	resize := func(_ *config.Event) {
		mu.Lock()
		defer mu.Unlock()

		cpuNum := hardware.GetCPUNum()
		size := int(float64(cpuNum) * cfg.GetAsFloat())
		// ants stores the worker limit as an int32.
		if size <= 0 || size > math.MaxInt32 {
			mlog.Warn(context.TODO(), "invalid analyzer pool size, falling back to CPU count",
				mlog.String("key", cfg.Key), mlog.Int("cpuNum", cpuNum))
			size = cpuNum
		}
		if size == pool.Cap() {
			return
		}
		logger := mlog.With(mlog.String("key", cfg.Key), mlog.Int("newSize", size))
		if err := pool.Resize(size); err != nil {
			logger.Warn(context.TODO(), "failed to resize analyzer pool", mlog.Err(err))
			return
		}
		logger.Info(context.TODO(), "analyzer pool resize successfully")
	}
	paramtable.Get().Watch(cfg.Key, config.NewHandler(cfg.Key, resize))
	resize(nil)
	return pool
}

func runAnalyzerTasks(pool *conc.Pool[struct{}], rows int, run func(start, end int) error) error {
	concurrency := min(rows, paramtable.Get().FunctionCfg.GetAnalyzerRunnerConcurrency())
	futures := make([]*conc.Future[struct{}], 0, concurrency)
	for i, j := 0, 0; i < concurrency; i++ {
		start := j
		end := start + rows/concurrency
		if i < rows%concurrency {
			end++
		}
		futures = append(futures, pool.Submit(func() (struct{}, error) {
			return struct{}{}, run(start, end)
		}))
		j = end
	}
	// Even on error, all workers must finish before the caller releases the native analyzer.
	return conc.BlockOnAll(futures...)
}

// RunBM25Search selects the read pool per call because writes and searches can share a runner.
func RunBM25Search(runner FunctionRunner, inputs ...any) ([]any, error) {
	bm25, ok := runner.(interface {
		batchRunBM25(pool *conc.Pool[struct{}], inputs ...any) ([]any, error)
	})
	if !ok {
		return nil, merr.WrapErrFunctionFailedMsg("expected a BM25 function runner, got %T", runner)
	}
	return bm25.batchRunBM25(getAnalyzerPool(), inputs...)
}

type Analyzer interface {
	BatchAnalyze(withDetail bool, withHash bool, inputs ...any) ([][]*milvuspb.AnalyzerToken, error)
	GetInputFields() []*schemapb.FieldSchema
}

// BM25 Runner
// Input: string
// Output: map[uint32]float32
type BM25FunctionRunner struct {
	mu     sync.RWMutex
	closed bool

	tokenizer   analyzer.Analyzer
	schema      *schemapb.FunctionSchema
	outputField *schemapb.FieldSchema
	inputField  *schemapb.FieldSchema
}

func getAnalyzerParams(field *schemapb.FieldSchema) string {
	for _, param := range field.GetTypeParams() {
		if param.Key == analyzerParams {
			return param.Value
		}
	}
	return "{}"
}

func NewAnalyzerRunner(field *schemapb.FieldSchema, extraInfo ...string) (Analyzer, error) {
	params := getAnalyzerParams(field)
	tokenizer, err := analyzer.NewAnalyzer(params, analyzerExtraInfo(extraInfo))
	if err != nil {
		return nil, err
	}

	return &BM25FunctionRunner{
		inputField: field,
		tokenizer:  tokenizer,
	}, nil
}

func NewBM25FunctionRunner(coll *schemapb.CollectionSchema, schema *schemapb.FunctionSchema, extraInfo ...string) (FunctionRunner, error) {
	if len(schema.GetOutputFieldIds()) != 1 {
		return nil, merr.WrapErrParameterInvalidMsg("bm25 function should only have one output field, but now %d", len(schema.GetOutputFieldIds()))
	}

	var inputField, outputField *schemapb.FieldSchema
	var params string
	for _, field := range coll.GetFields() {
		if field.GetFieldID() == schema.GetOutputFieldIds()[0] {
			outputField = field
		}

		if field.GetFieldID() == schema.GetInputFieldIds()[0] {
			inputField = field
		}
	}

	if outputField == nil {
		return nil, merr.WrapErrParameterInvalidMsg("no output field")
	}

	if params, ok := getMultiAnalyzerParams(inputField); ok {
		return NewMultiAnalyzerBM25FunctionRunner(coll, schema, inputField, outputField, params, extraInfo...)
	}

	params = getAnalyzerParams(inputField)
	tokenizer, err := analyzer.NewAnalyzer(params, analyzerExtraInfo(extraInfo))
	if err != nil {
		return nil, err
	}

	return &BM25FunctionRunner{
		schema:      schema,
		inputField:  inputField,
		outputField: outputField,
		tokenizer:   tokenizer,
	}, nil
}

func (v *BM25FunctionRunner) run(data []string, dst []map[uint32]float32) error {
	tokenizer, err := v.tokenizer.Clone()
	if err != nil {
		return err
	}
	defer tokenizer.Destroy()

	for i := 0; i < len(data); i++ {
		if len(data[i]) == 0 {
			dst[i] = map[uint32]float32{}
			continue
		}

		if !typeutil.IsUTF8(data[i]) {
			return merr.WrapErrParameterInvalidMsg("string data must be utf8 format: %v", data[i])
		}
		embeddingMap := map[uint32]float32{}
		tokenStream, err := tokenizer.NewTokenStream(data[i])
		if err != nil {
			return err
		}
		for tokenStream.Advance() {
			token := tokenStream.Token()
			// TODO More Hash Option
			hash := typeutil.HashString2LessUint32(token)
			embeddingMap[hash] += 1
		}
		tokenStream.Destroy()
		dst[i] = embeddingMap
	}
	return nil
}

func (v *BM25FunctionRunner) BatchRun(inputs ...any) ([]any, error) {
	return v.batchRunBM25(getWriteAnalyzerPool(), inputs...)
}

func (v *BM25FunctionRunner) batchRunBM25(pool *conc.Pool[struct{}], inputs ...any) ([]any, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, merr.WrapErrServiceInternalMsg("analyzer receview request after function closed")
	}

	if len(inputs) > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("BM25 function received more than one input column")
	}

	text, ok := inputs[0].([]string)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("BM25 function batch input not string list")
	}

	embedData := make([]map[uint32]float32, len(text))
	err := runAnalyzerTasks(pool, len(text), func(start, end int) error {
		return v.run(text[start:end], embedData[start:end])
	})
	if err != nil {
		return nil, err
	}

	return []any{buildSparseFloatArray(embedData)}, nil
}

func (v *BM25FunctionRunner) analyze(data []string, dst [][]*milvuspb.AnalyzerToken, withDetail bool, withHash bool) error {
	tokenizer, err := v.tokenizer.Clone()
	if err != nil {
		return err
	}
	defer tokenizer.Destroy()

	for i := 0; i < len(data); i++ {
		result := []*milvuspb.AnalyzerToken{}
		tokenStream, err := tokenizer.NewTokenStream(data[i])
		if err != nil {
			return err
		}
		for tokenStream.Advance() {
			var token *milvuspb.AnalyzerToken
			if withDetail {
				token = tokenStream.DetailedToken()
			} else {
				token = &milvuspb.AnalyzerToken{
					Token: tokenStream.Token(),
				}
			}

			if withHash {
				token.Hash = typeutil.HashString2LessUint32(token.GetToken())
			}
			result = append(result, token)
		}
		tokenStream.Destroy()
		dst[i] = result
	}
	return nil
}

func (v *BM25FunctionRunner) BatchAnalyze(withDetail bool, withHash bool, inputs ...any) ([][]*milvuspb.AnalyzerToken, error) {
	v.mu.RLock()
	defer v.mu.RUnlock()

	if v.closed {
		return nil, merr.WrapErrServiceInternalMsg("analyzer receview request after function closed")
	}

	if len(inputs) > 1 {
		return nil, merr.WrapErrParameterInvalidMsg("analyze received should only receive text input column(not set analyzer name)")
	}

	text, ok := inputs[0].([]string)
	if !ok {
		return nil, merr.WrapErrParameterInvalidMsg("batch input not string list")
	}

	result := make([][]*milvuspb.AnalyzerToken, len(text))
	err := runAnalyzerTasks(getAnalyzerPool(), len(text), func(start, end int) error {
		return v.analyze(text[start:end], result[start:end], withDetail, withHash)
	})
	if err != nil {
		return nil, err
	}
	return result, nil
}

func (v *BM25FunctionRunner) GetSchema() *schemapb.FunctionSchema {
	return v.schema
}

func (v *BM25FunctionRunner) GetOutputFields() []*schemapb.FieldSchema {
	return []*schemapb.FieldSchema{v.outputField}
}

func (v *BM25FunctionRunner) GetInputFields() []*schemapb.FieldSchema {
	return []*schemapb.FieldSchema{v.inputField}
}

func (v *BM25FunctionRunner) Close() {
	v.mu.Lock()
	defer v.mu.Unlock()

	v.closed = true
	v.tokenizer.Destroy()
}

func buildSparseFloatArray(mapdata []map[uint32]float32) *schemapb.SparseFloatArray {
	dim := int64(0)
	bytes := lo.Map(mapdata, func(sparseMap map[uint32]float32, _ int) []byte {
		row := typeutil.CreateAndSortSparseFloatRow(sparseMap)
		rowDim := typeutil.SparseFloatRowDim(row)
		if rowDim > dim {
			dim = rowDim
		}
		return row
	})

	return &schemapb.SparseFloatArray{
		Contents: bytes,
		Dim:      dim,
	}
}
