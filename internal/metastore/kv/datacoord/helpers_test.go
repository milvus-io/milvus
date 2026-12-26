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
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/mock"

	"github.com/milvus-io/milvus/internal/kv/mocks"
	"github.com/milvus-io/milvus/internal/metastore"
	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// The recording MetaKv below is a copy of the engine tests' (kv/generic),
// so the DataCoord type tests do not depend on another package's tests.

// recordingMetaKv is an in-memory MetaKv without the revision and watch
// capabilities (the non-etcd fallback path). It records every write call, in
// order, so tests can pin the exact KV traffic.
type recordingMetaKv struct {
	mu     sync.Mutex
	values map[string]string
	calls  []kvCall
}

// kvCall is one recorded MetaKv write. removals are exact keys, or prefixes
// for MultiSaveAndRemoveWithPrefix; preds are "target key [revision]".
type kvCall struct {
	op       string
	saves    map[string]string
	removals []string
	preds    []string
}

func (r *recordingMetaKv) apply(op string, saves map[string]string, removals []string, preds ...predicates.Predicate) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, k := range removals {
		if op != "MultiSaveAndRemoveWithPrefix" {
			delete(r.values, k)
			continue
		}
		for key := range r.values {
			if strings.HasPrefix(key, k) {
				delete(r.values, key)
			}
		}
	}
	for k, v := range saves {
		r.values[k] = v
	}
	sortedRemovals := append([]string(nil), removals...)
	sort.Strings(sortedRemovals)
	if len(sortedRemovals) == 0 {
		sortedRemovals = nil
	}
	var predStrings []string
	for _, p := range preds {
		str := fmt.Sprintf("%v %s", p.Target(), p.Key())
		if p.Target() == predicates.PredTargetUnchangedSince {
			str += fmt.Sprintf(" %v", p.TargetValue())
		}
		predStrings = append(predStrings, str)
	}
	r.calls = append(r.calls, kvCall{op: op, saves: saves, removals: sortedRemovals, preds: predStrings})
}

// newRecordingCatalog returns the DataCoord catalog over a recording
// MetaKv whose txn limit is maxTxnOps.
func newRecordingCatalog(t *testing.T, maxTxnOps int) (*Catalog, *recordingMetaKv) {
	r := &recordingMetaKv{values: make(map[string]string)}
	metakv := mocks.NewMetaKv(t)
	metakv.EXPECT().MaxTxnOps().Return(maxTxnOps).Maybe()
	saveAndRemove := func(_ context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
		r.apply("MultiSaveAndRemove", saves, removals, preds...)
		return nil
	}
	for n := 0; n <= 4; n++ {
		preds := make([]interface{}, n)
		for i := range preds {
			preds[i] = mock.Anything
		}
		metakv.EXPECT().MultiSaveAndRemove(mock.Anything, mock.Anything, mock.Anything, preds...).RunAndReturn(saveAndRemove).Maybe()
	}
	metakv.EXPECT().MultiSaveAndRemoveWithPrefix(mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string, prefixes []string, _ ...predicates.Predicate) error {
			r.apply("MultiSaveAndRemoveWithPrefix", saves, prefixes)
			return nil
		}).Maybe()
	metakv.EXPECT().MultiSave(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, saves map[string]string) error {
			r.apply("MultiSave", saves, nil)
			return nil
		}).Maybe()
	metakv.EXPECT().WalkWithPrefix(mock.Anything, mock.Anything, mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, prefix string, _ int, fn func([]byte, []byte) error) error {
			r.mu.Lock()
			keys := make([]string, 0, len(r.values))
			for k := range r.values {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			values := make([]string, len(keys))
			for i, k := range keys {
				values[i] = r.values[k]
			}
			r.mu.Unlock()
			for i, k := range keys {
				if err := fn([]byte(k), []byte(values[i])); err != nil {
					return err
				}
			}
			return nil
		}).Maybe()
	metakv.EXPECT().Load(mock.Anything, mock.Anything).
		RunAndReturn(func(_ context.Context, key string) (string, error) {
			r.mu.Lock()
			defer r.mu.Unlock()
			v, ok := r.values[key]
			if !ok {
				return "", merr.WrapErrIoKeyNotFound(key)
			}
			return v, nil
		}).Maybe()
	return NewCatalog(metakv, ""), r
}

func (r *recordingMetaKv) set(key, value string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.values[key] = value
}

func (r *recordingMetaKv) del(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.values, key)
}

func (r *recordingMetaKv) recorded() []kvCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]kvCall(nil), r.calls...)
}

// scgKey is a key below the segment change group root.
func scgKey(rest string) string {
	return "datacoord-meta/segment-change-group/" + rest
}

// listTestGroups lists every segment change group the way DataCoord recovery
// does: a typed List, failing on a corrupt record.
func listTestGroups(ctx context.Context, store metastore.GenericCatalog) ([]*model.SegmentChangeGroup, error) {
	listed, err := store.List(ctx, metastore.SegmentGroupType, nil, metastore.ListOptions{})
	if err != nil {
		return nil, err
	}
	groups := make([]*model.SegmentChangeGroup, 0, len(listed.Values))
	for _, v := range listed.Values {
		groups = append(groups, v.(*model.SegmentChangeGroup))
	}
	return groups, nil
}

// recordKeyOf is the key of the record of typ at coord.
func recordKeyOf(t *testing.T, typ *metastore.ModelType, coord []string) string {
	key, err := typ.RecordKey(coord)
	if err != nil {
		t.Fatal(err)
	}
	return key
}
