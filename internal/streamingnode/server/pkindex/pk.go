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

package pkindex

import (
	"github.com/milvus-io/milvus/internal/pkindex/dedup"
	"github.com/milvus-io/milvus/internal/streamingnode/server/wal/utility/primarykey"
)

// PKsOf translates the primary keys that wal/utility/primarykey reads from
// legacy Insert V1 or Delete messages into the PK values of the dedup package.
func PKsOf(keys primarykey.Keys) []dedup.PK {
	if keys.Len() == 0 {
		return nil
	}
	pks := make([]dedup.PK, 0, keys.Len())
	for _, v := range keys.Int64Values {
		pks = append(pks, dedup.Int64PK(v))
	}
	for _, v := range keys.StringValues {
		pks = append(pks, dedup.VarCharPK(v))
	}
	return pks
}
