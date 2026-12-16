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
	"context"
	"os"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	basekv "github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

type snapshotExportJobMetaKV struct {
	basekv.MetaKv

	mu        sync.Mutex
	values    map[string]string
	saveErr   error
	walkErr   error
	removeErr error
}

func newSnapshotExportJobMetaKV() *snapshotExportJobMetaKV {
	return &snapshotExportJobMetaKV{values: make(map[string]string)}
}

func (m *snapshotExportJobMetaKV) Save(_ context.Context, key, value string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.saveErr != nil {
		return m.saveErr
	}
	m.values[key] = value
	return nil
}

func (m *snapshotExportJobMetaKV) WalkWithPrefix(
	_ context.Context,
	prefix string,
	_ int,
	fn func([]byte, []byte) error,
) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.walkErr != nil {
		return m.walkErr
	}
	keys := make([]string, 0, len(m.values))
	for key := range m.values {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := fn([]byte(key), []byte(m.values[key])); err != nil {
			return err
		}
	}
	return nil
}

func (m *snapshotExportJobMetaKV) Remove(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.removeErr != nil {
		return m.removeErr
	}
	delete(m.values, key)
	return nil
}

var Params = paramtable.Get()

func TestMain(m *testing.M) {
	paramtable.Init()
	code := m.Run()
	os.Exit(code)
}

func TestCatalog_DropIndexes(t *testing.T) {
	actions := []metastore.UpdateAction{
		metastore.DropIndex(1, 10),
		metastore.DropIndex(2, 20),
		metastore.DropIndex(3, 30),
	}

	t.Run("bounded exact keys", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(2)
		var calls [][]string
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, saves map[string]string, keys []string, _ ...predicates.Predicate) error {
				assert.Empty(t, saves)
				calls = append(calls, append([]string(nil), keys...))
				return nil
			}).Times(2)
		catalog := &Catalog{MetaKv: metakv}

		err := catalog.Update(context.Background(), actions...)

		require.NoError(t, err)
		require.Len(t, calls, 2)
		assert.Equal(t, []string{BuildIndexKey(1, 10), BuildIndexKey(2, 20)}, calls[0])
		assert.Equal(t, []string{BuildIndexKey(3, 30)}, calls[1])
	})

	t.Run("failure", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(2)
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
			Return(errors.New("batch remove failed")).Once()
		catalog := &Catalog{MetaKv: metakv}

		assert.Error(t, catalog.Update(context.Background(), actions...))
	})
}

func TestCatalog_DropSegmentIndexes(t *testing.T) {
	actions := []metastore.UpdateAction{
		metastore.DropSegmentIndex(&model.SegmentIndex{CollectionID: 1, PartitionID: 10, SegmentID: 100, BuildID: 1000}),
		metastore.DropSegmentIndex(&model.SegmentIndex{CollectionID: 2, PartitionID: 20, SegmentID: 200, BuildID: 2000}),
		metastore.DropSegmentIndex(&model.SegmentIndex{CollectionID: 3, PartitionID: 30, SegmentID: 300, BuildID: 3000}),
	}

	t.Run("bounded exact keys", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(2)
		var calls [][]string
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).RunAndReturn(
			func(_ context.Context, saves map[string]string, keys []string, _ ...predicates.Predicate) error {
				assert.Empty(t, saves)
				calls = append(calls, append([]string(nil), keys...))
				return nil
			}).Times(2)
		catalog := &Catalog{MetaKv: metakv}

		err := catalog.Update(context.Background(), actions...)

		require.NoError(t, err)
		require.Len(t, calls, 2)
		assert.Equal(t, []string{
			BuildSegmentIndexKey(1, 10, 100, 1000),
			BuildSegmentIndexKey(2, 20, 200, 2000),
		}, calls[0])
		assert.Equal(t, []string{BuildSegmentIndexKey(3, 30, 300, 3000)}, calls[1])
	})

	t.Run("failure", func(t *testing.T) {
		metakv := mocks.NewMetaKv(t)
		metakv.EXPECT().MaxTxnOps().Return(2)
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything).
			Return(errors.New("batch remove failed")).Once()
		catalog := &Catalog{MetaKv: metakv}

		assert.Error(t, catalog.Update(context.Background(), actions...))
	})
}
