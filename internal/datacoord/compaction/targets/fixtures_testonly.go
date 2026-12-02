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

//go:build test

package targets

import (
	"context"
	"strconv"
	"testing"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type compactionTargetCatalogUpdate struct {
	targetID        int64
	state           datapb.TargetState
	inactivatedAtTS uint64
}

func NewCompactionTargetTestCatalog(
	t *testing.T,
	records ...*datapb.CompactionTarget,
) (*metastoremocks.DataCoordCatalog, map[int64]*datapb.CompactionTarget, *[]compactionTargetCatalogUpdate, *[]int64) {
	catalog := metastoremocks.NewDataCoordCatalog(t)
	stored := make(map[int64]*datapb.CompactionTarget)
	for _, record := range records {
		stored[record.GetTargetID()] = proto.Clone(record).(*datapb.CompactionTarget)
	}
	updates := make([]compactionTargetCatalogUpdate, 0)
	dropped := make([]int64, 0)

	catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).RunAndReturn(
		func(context.Context, *metastore.ModelType, []string, metastore.ListOptions) (metastore.ListResult, error) {
			return metastoremocks.ListResultOf(cloneCompactionTargetSlice(records)), nil
		}).Maybe()
	catalog.EXPECT().Get(mock.Anything, metastore.CompactionTargetType, mock.Anything).RunAndReturn(
		func(_ context.Context, _ *metastore.ModelType, coordinate []string) (any, metastore.Revision, error) {
			for targetID, record := range stored {
				if coordinate[0] == strconv.FormatInt(targetID, 10) {
					return proto.Clone(record), 0, nil
				}
			}
			return nil, 0, merr.WrapErrIoKeyNotFound(coordinate[0])
		}).Maybe()
	// A save of a stored target whose state changed is a state update.
	catalog.EXPECT().Update(mock.Anything, metastoremocks.SaveOf(metastore.CompactionTargetType)).RunAndReturn(
		metastoremocks.OnSaved(func(_ context.Context, record *datapb.CompactionTarget) error {
			if old, ok := stored[record.GetTargetID()]; ok &&
				(old.GetState() != record.GetState() || old.GetInactivatedAtTS() != record.GetInactivatedAtTS()) {
				updates = append(updates, compactionTargetCatalogUpdate{
					targetID:        record.GetTargetID(),
					state:           record.GetState(),
					inactivatedAtTS: record.GetInactivatedAtTS(),
				})
			}
			stored[record.GetTargetID()] = proto.Clone(record).(*datapb.CompactionTarget)
			return nil
		})).Maybe()
	catalog.EXPECT().Update(mock.Anything, metastoremocks.DropOf(metastore.CompactionTargetType)).RunAndReturn(
		func(_ context.Context, actions ...metastore.UpdateAction) error {
			targetID := actions[0].Entry.(*datapb.CompactionTarget).GetTargetID()
			dropped = append(dropped, targetID)
			delete(stored, targetID)
			return nil
		}).Maybe()

	return catalog, stored, &updates, &dropped
}

func cloneCompactionTargetSlice(records []*datapb.CompactionTarget) []*datapb.CompactionTarget {
	cloned := make([]*datapb.CompactionTarget, 0, len(records))
	for _, record := range records {
		cloned = append(cloned, proto.Clone(record).(*datapb.CompactionTarget))
	}
	return cloned
}

func NewLoadedCompactionTargetMeta(t *testing.T, ctx context.Context, records ...*datapb.CompactionTarget) *CompactionTargetMeta {
	t.Helper()
	catalog, _, _, _ := NewCompactionTargetTestCatalog(t, records...)
	targetMeta, err := NewCompactionTargetMeta(ctx, catalog)
	require.NoError(t, err)
	return targetMeta
}
