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

package walsummary

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
)

func TestDurabilityLegacySummaryWire(t *testing.T) {
	// Produced by the parent revision's VChannelSummaryTransformRecord.
	wire := []byte{0x0a, 0x10, 0x08, 0x6f, 0x12, 0x0c, 0x0a, 0x0a, 0x08, 0x2a, 0x12, 0x06, 0x0a, 0x04, 0x0a, 0x02, 0x95, 0x06}
	var section streamingpb.VChannelSummaryTransformSection
	require.NoError(t, proto.Unmarshal(wire, &section))
	require.Len(t, section.Records, 1)
	e := section.Records[0]
	require.EqualValues(t, 111, e.GetTimeTick())
	require.Nil(t, e.GetUpdate())
	require.Len(t, e.GetDelete().GetBlocks(), 1)
	b := e.GetDelete().Blocks[0]
	require.EqualValues(t, 42, b.PartitionId)
	require.Equal(t, []int64{789}, b.PrimaryKeys.GetIntId().Data)
}

func TestDurabilitySummaryPrefix(t *testing.T) {
	m, store := newTransformTestManagerWithStore(t)
	ctx := t.Context()
	m.ObserveMessage(ctx, schemaLookupUpdate(100, 7))
	m.ObserveMessage(ctx, newTestDeleteMessage(t, "other", 105, 10, 111))
	m.ObserveMessage(ctx, schemaLookupUpdate(110, 7))
	require.NoError(t, persistSummary(ctx, m))
	restored := newTestManager(t, store, 1<<30)
	require.NoError(t, restored.Restore(ctx))
	restored.ObserveMessage(ctx, schemaLookupUpdate(120, 7))
	after := uint64(99)
	for _, tt := range []uint64{100, 110, 120} {
		batch, err := restored.ReadTransform(ctx, "p_1v0", after, 120, ReadLimits{MaxRows: 1})
		require.NoError(t, err)
		require.Len(t, batch.Entries, 1, "missing UPDATE on replay")
		require.Equal(t, tt, batch.CoveredThrough, "page skipped pending mutations")
		e := batch.Entries[0]
		require.Equal(t, tt, e.TimeTick)
		require.Len(t, e.GetUpdate().GetBlocks(), 1, "mutation body missing")
		b := e.GetUpdate().Blocks[0]
		require.EqualValues(t, 10, b.PartitionId)
		require.EqualValues(t, 7, b.GetSchemaVersion())
		require.Equal(t, []int64{1}, b.PrimaryKeys.GetIntId().Data)
		require.Len(t, b.Assignments, 1)
		require.EqualValues(t, 105, b.Assignments[0].FieldId)
		require.EqualValues(t, 18, b.Assignments[0].Literal.GetScalarValue().GetLongData(), "assignment changed across restart")
		// Returned entries must not mutate the cached chunk or staged WAL.
		b.Assignments[0].FieldId = 987
		reread, err := restored.ReadTransform(ctx, "p_1v0", after, tt, ReadLimits{})
		require.NoError(t, err)
		require.Len(t, reread.Entries, 1)
		require.EqualValues(t, 105, reread.Entries[0].GetUpdate().Blocks[0].Assignments[0].FieldId, "read aliases retained payload")
		after = batch.CoveredThrough
	}
}

// The index stays intact. Change just the transform section's protobuf wire tag.
func damageSummaryTag(t *testing.T, tag byte) *Manager {
	t.Helper()
	m, store := newTransformTestManagerWithStore(t)
	ctx := t.Context()
	m.ObserveMessage(ctx, schemaLookupUpdate(100, 7))
	require.NoError(t, persistSummary(ctx, m))
	key := buildChunkKey(store.chunkManager, store.pchannel, 0, store.Term())
	payload, err := store.chunkManager.Read(ctx, key)
	require.NoError(t, err)
	payload = bytes.Clone(payload)
	ref := vchannelChunkIndex(m.manifest.Chunks[0], "p_1v0").Transform.Ref
	body := payload[ref.Offset : ref.Offset+ref.Length]
	require.Equal(t, []byte{8, 100, 0x1a}, body[2:5], "fixture needs the UPDATE wire tag")
	body[4] = tag
	require.NoError(t, store.chunkManager.Write(ctx, key, payload))
	restored := newTestManager(t, store, 1<<30)
	require.NoError(t, restored.Restore(ctx))
	return restored
}

func TestDurabilityInvalidWireStopsRead(t *testing.T) {
	for name, tag := range map[string]byte{"invalid tag": 0, "unknown mutation": 0x22} {
		t.Run(name, func(t *testing.T) {
			restored := damageSummaryTag(t, tag)
			b, err := restored.ReadTransform(t.Context(), "p_1v0", 0, 100, ReadLimits{})
			require.ErrorIs(t, err, ErrStoreCorrupted, "invalid wire accepted")
			require.Empty(t, b.Entries)
			require.Zero(t, b.CoveredThrough)
		})
	}
}
