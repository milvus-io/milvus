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

package datacoord

import (
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Catalog is the DataCoord catalog over a meta KV: the generic catalog of
// the registered model types (model.go). metaRootpath is the KV's root, which
// keys read back from it carry.
type Catalog struct {
	MetaKv kv.MetaKv

	paginationSize int
	metaRootpath   string
}

func NewCatalog(MetaKv kv.MetaKv, metaRootpath string) *Catalog {
	return &Catalog{
		MetaKv:         MetaKv,
		paginationSize: paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt(),
		metaRootpath:   metaRootpath,
	}
}

// MaxTxnOps returns the current operation limit of the backing store.
func (kc *Catalog) MaxTxnOps() int {
	return kc.MetaKv.MaxTxnOps()
}
