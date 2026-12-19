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

package targets

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore"
	metastoremocks "github.com/milvus-io/milvus/internal/metastore/mocks"
	"github.com/milvus-io/milvus/pkg/v3/kv/predicates"
	"github.com/milvus-io/milvus/pkg/v3/proto/datapb"
)

// TestStateUpdateGuardedByReadRevision: the read-modify-write of a target's
// state is guarded by the revision it read, when the backend reports one,
// and a target changed after the read is not overwritten.
func TestStateUpdateGuardedByReadRevision(t *testing.T) {
	ctx := context.Background()
	record := &datapb.CompactionTarget{TargetID: 10, CollectionID: 100, State: datapb.TargetState_TARGET_STATE_ACTIVE}
	for _, tc := range []struct {
		name     string
		revision metastore.Revision
		writeErr error
		want     metastore.Condition
	}{
		{"guarded", 7, nil, metastore.UnchangedSince(7)},
		{"changed after the read", 7, predicates.ErrNotMet, metastore.UnchangedSince(7)},
		{"no revisions", 0, nil, metastore.Condition{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			catalog := metastoremocks.NewGenericCatalog(t)
			catalog.EXPECT().List(mock.Anything, metastore.CompactionTargetType, mock.Anything, mock.Anything).
				Return(metastoremocks.ListResultOf([]*datapb.CompactionTarget{proto.Clone(record).(*datapb.CompactionTarget)}), nil)
			catalog.EXPECT().Get(mock.Anything, metastore.CompactionTargetType, []string{"10"}).
				Return(proto.Clone(record), tc.revision, nil)
			var written metastore.UpdateAction
			catalog.EXPECT().Update(mock.Anything, mock.Anything).RunAndReturn(
				func(_ context.Context, actions ...metastore.UpdateAction) error {
					written = actions[0]
					return tc.writeErr
				})
			mt, err := NewCompactionTargetMeta(ctx, catalog)
			require.NoError(t, err)

			err = mt.UpdateCompactionTargetState(ctx, 10, datapb.TargetState_TARGET_STATE_INACTIVE)
			require.Equal(t, tc.want, written.Cond)
			require.Equal(t, datapb.TargetState_TARGET_STATE_INACTIVE, written.Entry.(*datapb.CompactionTarget).GetState())
			if tc.writeErr != nil {
				require.True(t, errors.Is(err, predicates.ErrNotMet), "%v", err)
				require.Equal(t, datapb.TargetState_TARGET_STATE_ACTIVE, mt.GetCompactionTarget(10).GetState(),
					"memory keeps the stored state when the write fails")
				return
			}
			require.NoError(t, err)
		})
	}
}
