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

package function

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/util/analyzer"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

func TestWordMinHashReturnsTokenizerError(t *testing.T) {
	tokenizer, err := analyzer.NewAnalyzer("{}", "")
	require.NoError(t, err)
	runner := &MinHashFunctionRunner{tokenizer: tokenizer, numHashes: 1, shingleSize: 1}
	t.Cleanup(runner.Close)
	runner.permA, runner.permB = initializePermutations(runner.numHashes, defaultSeed)

	output, err := runner.BatchRun([]string{"valid", "\xff"})
	require.Error(t, err)
	require.Equal(t, merr.InputError, merr.GetErrorType(err))
	require.Nil(t, output)
}
