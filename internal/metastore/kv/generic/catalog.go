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

// Package generic is the catalog engine: metastore.GenericCatalog over a
// meta KV, for the model types registered in package metastore
// (docs/design-docs/design_docs/20261110-unified-datacoord-catalog.md). It
// holds no per-type code.
package generic

import (
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// Catalog is the generic catalog over a meta KV. metaRootpath is the KV's
// root, which keys read back from it carry.
//
// Pass the raw MetaKv, not a wrapper such as kv.ReliableWriteMetaKv: the
// catalog finds the backend's optional capabilities (revisions, snapshot
// pages, watches, mixed deletes) by type assertion, and a wrapper that
// embeds kv.MetaKv hides them. Use WithRetry for the wrapper's
// retry-until-done writes.
type Catalog struct {
	MetaKv kv.MetaKv

	paginationSize int
	metaRootpath   string
	retry          bool
}

var _ metastore.GenericCatalog = (*Catalog)(nil)

// Option configures a Catalog.
type Option func(*Catalog)

// WithRetry makes a write without a condition retry with backoff until it
// succeeds or its ctx is done, as kv.ReliableWriteMetaKv does; on the
// chunked fallback each chunk retries on its own. A write with a condition
// is never retried: an attempt that landed but reported an error has
// consumed its condition, so only the caller, which re-reads, can decide.
func WithRetry() Option {
	return func(c *Catalog) { c.retry = true }
}

// NewCatalog returns a catalog over metaKV, whose root path is metaRootpath.
func NewCatalog(metaKV kv.MetaKv, metaRootpath string, opts ...Option) *Catalog {
	c := &Catalog{
		MetaKv:         metaKV,
		paginationSize: paramtable.Get().MetaStoreCfg.PaginationSize.GetAsInt(),
		metaRootpath:   metaRootpath,
	}
	for _, opt := range opts {
		opt(c)
	}
	return c
}

// MaxTxnOps returns the current operation limit of the backing store.
func (kc *Catalog) MaxTxnOps() int {
	return kc.MetaKv.MaxTxnOps()
}
