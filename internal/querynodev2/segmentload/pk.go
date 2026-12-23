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

package segmentload

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/querynodev2/segments"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type pkLoadMode int

const (
	reusePK pkLoadMode = iota
	skipPK
	externalPK // Encoded virtual PK, no Bloom filter.
	lazyPK
	eagerPK
	milvusTablePK // Always read the real PK stats from the source table.
)

func (mode pkLoadMode) readsStats() bool {
	return mode == eagerPK || mode == milvusTablePK
}

// Use the same PK strategy for estimation and execution, even after a config update.
func newBasePKMode(schema *schemapb.CollectionSchema) pkLoadMode {
	if typeutil.NewStorageColumnResolver(schema).IsMilvusTable() && segments.HasExternalPrimaryKey(schema) {
		return milvusTablePK
	}
	if typeutil.IsExternalCollection(schema) {
		return externalPK
	}
	params := paramtable.Get()
	if !params.CommonCfg.BloomFilterEnabled.GetAsBool() {
		return skipPK
	}
	if params.QueryNodeCfg.TieredLazyBloomFilterEnabled.GetAsBool() {
		return lazyPK
	}
	return eagerPK
}
