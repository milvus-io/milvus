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

package rootcoord

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus/internal/kv/mocks"
)

// Expectations on the KV calls of the generic catalog: every write of a
// migrated RootCoord record is one MultiSaveAndRemove (saves, exact
// removals), after MaxTxnOps.

// newMockMetaKv returns a MetaKv mock rooted at "", as NewCatalog reads
// the root path of its store. The catalog lists with WalkWithPrefix; the
// mock serves it from the LoadWithPrefix the test expects, so a test sets
// the stored records once, as a prefix load.
func newMockMetaKv(t *testing.T) *mocks.MetaKv {
	metaKV := mocks.NewMetaKv(t)
	metaKV.EXPECT().GetPath("").Return("").Maybe()
	metaKV.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
		func(ctx context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
			keys, values, err := metaKV.LoadWithPrefix(ctx, prefix)
			if err != nil {
				return err
			}
			for i := range keys {
				if err := fn([]byte(keys[i]), []byte(values[i])); err != nil {
					return err
				}
			}
			return nil
		}).Maybe()
	return metaKV
}

// expectWrites expects any number of catalog writes and answers err.
func expectWrites(kvmock *mocks.MetaKv, err error) *mock.Call {
	kvmock.EXPECT().MaxTxnOps().Return(128).Maybe()
	return kvmock.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).Return(err).Call
}

// expectSaveOf expects a catalog write that saves key with a value match
// accepts, and answers err.
func expectSaveOf(kvmock *mocks.MetaKv, key string, match func(value string) bool, err error) *mock.Call {
	kvmock.EXPECT().MaxTxnOps().Return(128).Maybe()
	return kvmock.EXPECT().MultiSaveAndRemove(mock.Anything, mock.MatchedBy(func(saves map[string]string) bool {
		value, ok := saves[key]
		return ok && (match == nil || match(value))
	}), mock.Anything).Return(err).Call
}

// expectRemoveOf expects a catalog write that removes key, and answers err.
func expectRemoveOf(kvmock *mocks.MetaKv, key string, err error) *mock.Call {
	kvmock.EXPECT().MaxTxnOps().Return(128).Maybe()
	return kvmock.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.MatchedBy(func(removals []string) bool {
		return slices.Contains(removals, key)
	})).Return(err).Call
}
