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

package meta

import (
	"context"
	"strings"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	memkv "github.com/milvus-io/milvus/internal/kv/mem"
	"github.com/milvus-io/milvus/internal/metastore"
	datacoordkv "github.com/milvus-io/milvus/internal/metastore/kv/datacoord"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/viewpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

// A binding is a completion proof only if its DataView was committed as well.
// Flush a segment whose binlogs exceed the txn limit, so they take the
// chunked fallback, and fail the final atomic Update of its record and the
// DataView.
func TestUpdateSegmentsInfoAndDataView_BindingCommitsWithDataView(t *testing.T) {
	m, err := NewMemoryMeta(t)
	require.NoError(t, err)
	require.NoError(t, m.AddSegment(context.Background(), NewSegmentInfo(&datapb.SegmentInfo{
		ID: 10, CollectionID: 100, PartitionID: 10, InsertChannel: "ch-1", NumOfRows: 10, State: commonpb.SegmentState_Growing,
	})))
	version := &viewpb.DataVersion{StreamingVersion: 2}
	view := &viewpb.DataViewOfCollection{CollectionId: 100, DataVersion: version}
	var binlogs []*datapb.FieldBinlog
	for field := int64(100); field < 106; field++ {
		binlogs = append(binlogs, &datapb.FieldBinlog{FieldID: field, Binlogs: []*datapb.Binlog{{LogID: field, EntriesNum: 10}}})
	}
	flush := func(ctx context.Context) (bool, error) {
		return m.UpdateSegmentsInfoAndDataView(ctx, view,
			AddBinlogsOperator(10, binlogs, nil, nil, nil),
			UpdateStatusOperator(10, commonpb.SegmentState_Flushed),
			SetSealedAtDataVersion(10, version))
	}

	limit := mockey.Mock((*memkv.MemoryKV).MaxTxnOps).Return(2).Build()
	defer limit.UnPatch()
	// The final Update is the only atomic write; the binlogs land in chunks.
	failed, cancel := context.WithCancel(context.Background())
	fail := true
	finalCalls := 0
	var original func(*memkv.MemoryKV, context.Context, map[string]string, []string, ...predicates.Predicate) error
	patch := mockey.Mock((*memkv.MemoryKV).MultiSaveAndRemove).Origin(&original).To(
		func(kv *memkv.MemoryKV, ctx context.Context, saves map[string]string, removals []string, preds ...predicates.Predicate) error {
			finalCalls++
			require.Len(t, saves, 2, "the version binding and DataView must commit together")
			for key, value := range saves {
				if strings.HasPrefix(key, datacoordkv.SegmentPrefix+"/") {
					record := &datapb.SegmentInfo{}
					require.NoError(t, proto.Unmarshal([]byte(value), record))
					require.True(t, proto.Equal(version, record.GetSealedAtDataVersion()))
				}
			}
			if fail {
				// Stop the in-function retry after this attempt.
				cancel()
				return merr.WrapErrServiceUnavailableMsg("injected final transaction failure")
			}
			return original(kv, ctx, saves, removals, preds...)
		}).Build()
	defer patch.UnPatch()

	_, err = flush(failed)
	require.Error(t, err)
	ctx := context.Background()
	stored, err := metastore.ListSegments(ctx, m.Catalog, 100, "")
	require.NoError(t, err)
	require.Len(t, stored, 1)
	require.Nil(t, stored[0].GetSealedAtDataVersion(), "the binlog writes must not publish the version")
	require.Equal(t, commonpb.SegmentState_Growing, stored[0].GetState())
	require.Len(t, stored[0].GetBinlogs(), 6, "the binlogs land before the final Update")
	views, err := metastore.ListDataViews(ctx, m.Catalog)
	require.NoError(t, err)
	require.Empty(t, views)

	fail = false
	committed, err := flush(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	require.Equal(t, 2, finalCalls)
	stored, err = metastore.ListSegments(ctx, m.Catalog, 100, "")
	require.NoError(t, err)
	require.True(t, proto.Equal(version, stored[0].GetSealedAtDataVersion()))
	views, err = metastore.ListDataViews(ctx, m.Catalog)
	require.NoError(t, err)
	require.Len(t, views, 1)
	require.True(t, proto.Equal(version, views[0].GetDataVersion()))
}
