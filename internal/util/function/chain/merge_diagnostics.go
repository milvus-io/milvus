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

package chain

import (
	"time"

	"github.com/apache/arrow/go/v17/arrow"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/milvus-io/milvus/internal/util/function/chain/types"
)

type fusionCandidateState struct {
	firstInput int
	shared     bool
}

type fusionChunkCounts struct {
	seen   map[candidateKey]fusionCandidateState
	shared int64
}

func (c *fusionChunkCounts) observe(key candidateKey, input int) {
	state, exists := c.seen[key]
	if !exists {
		c.seen[key] = fusionCandidateState{firstInput: input}
		return
	}
	if !state.shared && state.firstInput != input {
		state.shared = true
		c.seen[key] = state
		c.shared++
	}
}

// mergeDiagnostics accumulates counts across independent query chunks.
// Candidate identities are retained only in the current chunk's local map,
// never in the trace event or the operator.
type mergeDiagnostics struct {
	started   time.Time
	inputRows []int64
	unique    int64
	shared    int64
}

func newMergeDiagnostics(inputCount int) *mergeDiagnostics {
	return &mergeDiagnostics{
		started:   time.Now(),
		inputRows: make([]int64, inputCount),
	}
}

func (d *mergeDiagnostics) addChunk(inputs []*DataFrame, chunkIdx int, layout *mergeInputLayout) {
	counts := fusionChunkCounts{seen: make(map[candidateKey]fusionCandidateState)}
	for inputIdx, df := range inputs {
		ids := df.Column(types.IDFieldName).Chunk(chunkIdx)
		d.inputRows[inputIdx] += int64(ids.Len())
		var elements arrow.Array
		if layout.hasElement {
			elements = df.Column(types.ElementIndicesFieldName).Chunk(chunkIdx)
		}
		for row := 0; row < ids.Len(); row++ {
			counts.observe(readCandidateKey(ids, elements, row), inputIdx)
		}
	}
	d.unique += int64(len(counts.seen))
	d.shared += counts.shared
}

func (d *mergeDiagnostics) emit(span trace.Span, strategy MergeStrategy, chunks int) {
	span.AddEvent("function_chain.merge.diagnostics", trace.WithAttributes(
		attribute.String("merge.strategy", string(strategy)),
		attribute.Int("merge.query_chunks", chunks),
		attribute.Int64Slice("merge.input_rows", d.inputRows),
		attribute.Int64("merge.unique_candidates", d.unique),
		attribute.Int64("merge.shared_candidates", d.shared),
		attribute.Int64("merge.single_input_candidates", d.unique-d.shared),
		attribute.Int64("merge.elapsed_ns", time.Since(d.started).Nanoseconds()),
	))
}
