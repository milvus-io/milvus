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

package compaction

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/compaction/coverage"
	"github.com/milvus-io/milvus/internal/storage"
)

func TestMergeWindowBeforeDeduplication(t *testing.T) {
	dst := map[any]uint64{int64(2): 260}
	pk := storage.NewInt64PrimaryKey
	b := &storage.DeleteBatch{Pks: []storage.PrimaryKey{pk(1), pk(1), pk(2), pk(3), pk(4)}, Tss: []uint64{201, 180, 190, 100, 200}}
	mergeWindow(dst, coverage.Window{After: 100, Through: 200}, b)
	require.Equal(t, map[any]uint64{int64(1): 180, int64(2): 260, int64(4): 200}, dst)
}
