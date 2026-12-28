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

package message

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	"github.com/milvus-io/milvus-proto/go-api/v3/msgpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
)

func TestWithFilteredDeleteBody_Int64AndVarChar(t *testing.T) {
	ctx := context.Background()

	t.Run("int64 partial filter leaves original untouched", func(t *testing.T) {
		origBody := &msgpb.DeleteRequest{
			Base:             &commonpb.MsgBase{MsgType: commonpb.MsgType_Delete, Timestamp: 42},
			ShardName:        "ch0_v0",
			DbName:           "default",
			CollectionName:   "coll",
			PartitionName:    "p1",
			DbID:             1,
			CollectionID:     100,
			PartitionID:      200,
			Int64PrimaryKeys: []int64{10, 20, 30, 40},
			PrimaryKeys:      &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20, 30, 40}}}},
			Timestamps:       []uint64{1, 2, 3, 4},
			NumRows:          4,
			SegmentId:        999,
		}
		orig := NewDeleteMessageBuilderV1().
			WithVChannel("ch0_v0").
			WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 4}).
			WithBody(origBody).
			MustBuildMutable().
			WithTimeTick(500).
			WithWALTerm(7)

		filtered, err := WithFilteredDeleteBody(ctx, orig, nil, []int{1, 3})
		require.NoError(t, err)
		require.NotSame(t, orig, filtered)

		fDel, err := AsMutableDeleteMessageV1(filtered)
		require.NoError(t, err)
		assert.Equal(t, uint64(2), fDel.Header().GetRows())
		assert.Equal(t, uint64(500), fDel.TimeTick())
		term, ok := fDel.Properties().Get(messageWALTerm)
		assert.True(t, ok)
		assert.Equal(t, "7", term)
		assert.Equal(t, "ch0_v0", fDel.VChannel())

		fBody, err := fDel.Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, int64(2), fBody.GetNumRows())
		assert.Equal(t, []int64{20, 40}, fBody.GetPrimaryKeys().GetIntId().GetData())
		assert.Equal(t, []int64{20, 40}, fBody.GetInt64PrimaryKeys())
		assert.Equal(t, []uint64{2, 4}, fBody.GetTimestamps())
		assert.Equal(t, int64(200), fBody.GetPartitionID())
		assert.Equal(t, int64(100), fBody.GetCollectionID())
		assert.Equal(t, int64(999), fBody.GetSegmentId())

		// Verify original message is 100% untouched.
		origDel := MustAsMutableDeleteMessageV1(orig)
		assert.Equal(t, uint64(4), origDel.Header().GetRows())
		checkOrigBody, err := origDel.Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, []int64{10, 20, 30, 40}, checkOrigBody.GetPrimaryKeys().GetIntId().GetData())
		assert.Equal(t, int64(4), checkOrigBody.GetNumRows())
	})

	t.Run("varchar partial filter with pre-decoded body and single timestamp", func(t *testing.T) {
		origBody := &msgpb.DeleteRequest{
			CollectionID: 100,
			PartitionID:  200,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_StrId{StrId: &schemapb.StringArray{Data: []string{"a", "b", "c"}}}},
			Timestamps:   []uint64{77},
			NumRows:      3,
		}
		orig := NewDeleteMessageBuilderV1().
			WithVChannel("ch0_v0").
			WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 3}).
			WithBody(origBody).
			MustBuildMutable()

		filtered, err := WithFilteredDeleteBody(ctx, orig, origBody, []int{0, 2})
		require.NoError(t, err)
		fBody, err := MustAsMutableDeleteMessageV1(filtered).Body(ctx)
		require.NoError(t, err)
		assert.Equal(t, []string{"a", "c"}, fBody.GetPrimaryKeys().GetStrId().GetData())
		assert.Equal(t, []uint64{77}, fBody.GetTimestamps())
		assert.Equal(t, int64(2), fBody.GetNumRows())
		assert.Equal(t, uint64(2), MustAsMutableDeleteMessageV1(filtered).Header().GetRows())
	})

	t.Run("empty timestamps preserved", func(t *testing.T) {
		origBody := &msgpb.DeleteRequest{
			CollectionID: 100,
			PartitionID:  200,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			NumRows:      2,
		}
		orig := NewDeleteMessageBuilderV1().
			WithVChannel("ch0_v0").
			WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 2}).
			WithBody(origBody).
			MustBuildMutable()
		filtered, err := WithFilteredDeleteBody(ctx, orig, origBody, []int{1})
		require.NoError(t, err)
		fBody, err := MustAsMutableDeleteMessageV1(filtered).Body(ctx)
		require.NoError(t, err)
		assert.Empty(t, fBody.GetTimestamps())
		assert.Equal(t, []int64{2}, fBody.GetPrimaryKeys().GetIntId().GetData())
	})
}

type xorCodec struct{ mask byte }

func (x xorCodec) Encrypt(plain []byte) ([]byte, error) {
	out := make([]byte, len(plain))
	for i, b := range plain {
		out[i] = b ^ x.mask
	}
	return out, nil
}

func (x xorCodec) Decrypt(cipherText []byte) ([]byte, error) {
	return x.Encrypt(cipherText)
}

func TestWithFilteredDeleteBody_Encrypted(t *testing.T) {
	ctx := context.Background()
	callCount := byte(0)
	cipherMock := mockey.Mock(getCipher).Return(&mockCipher{
		getEncryptorFunc: func(int64, int64) (hook.Encryptor, []byte, error) {
			callCount++
			return xorCodec{mask: callCount}, []byte{callCount}, nil
		},
		getDecryptorFunc: func(_ int64, _ int64, safeKey []byte) (hook.Decryptor, error) {
			return xorCodec{mask: safeKey[0]}, nil
		},
	}, nil).Build()
	defer cipherMock.UnPatch()

	orig := NewDeleteMessageBuilderV1().
		WithVChannel("ch0_v0").
		WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 3}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 100,
			PartitionID:  200,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{10, 20, 30}}}},
			Timestamps:   []uint64{1, 2, 3},
			NumRows:      3,
		}).
		WithCipher(&CipherConfig{EzID: 9, CollectionID: 100}).
		MustBuildMutable()

	filtered, err := WithFilteredDeleteBody(ctx, orig, nil, []int{2})
	require.NoError(t, err)

	origCH, err := orig.(interface{ rawMessageImpl() *messageImpl }).rawMessageImpl().decodeCipherHeader()
	require.NoError(t, err)
	require.NotNil(t, origCH)

	filtCH, err := filtered.(interface{ rawMessageImpl() *messageImpl }).rawMessageImpl().decodeCipherHeader()
	require.NoError(t, err)
	require.NotNil(t, filtCH)
	assert.Equal(t, origCH.GetEzId(), filtCH.GetEzId())
	assert.Equal(t, origCH.GetCollectionId(), filtCH.GetCollectionId())
	assert.Less(t, filtCH.GetPayloadBytes(), origCH.GetPayloadBytes())

	fBody, err := MustAsMutableDeleteMessageV1(filtered).Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int64{30}, fBody.GetPrimaryKeys().GetIntId().GetData())
	assert.Equal(t, []uint64{3}, fBody.GetTimestamps())

	// Original encrypted message still decrypts to original rows.
	oBody, err := MustAsMutableDeleteMessageV1(orig).Body(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int64{10, 20, 30}, oBody.GetPrimaryKeys().GetIntId().GetData())
}

func TestWithFilteredDeleteBody_Errors(t *testing.T) {
	ctx := context.Background()
	orig := NewDeleteMessageBuilderV1().
		WithVChannel("ch0_v0").
		WithHeader(&DeleteMessageHeader{CollectionId: 100, Rows: 2}).
		WithBody(&msgpb.DeleteRequest{
			CollectionID: 100,
			PartitionID:  200,
			PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2}}}},
			Timestamps:   []uint64{1, 2},
			NumRows:      2,
		}).
		MustBuildMutable()

	_, err := WithFilteredDeleteBody(ctx, nil, nil, []int{0})
	assert.Error(t, err)
	_, err = WithFilteredDeleteBody(ctx, orig, nil, nil)
	assert.Error(t, err)
	_, err = WithFilteredDeleteBody(ctx, orig, nil, []int{-1})
	assert.Error(t, err)
	_, err = WithFilteredDeleteBody(ctx, orig, nil, []int{2})
	assert.Error(t, err)

	badTS := &msgpb.DeleteRequest{
		CollectionID: 100,
		PartitionID:  200,
		PrimaryKeys:  &schemapb.IDs{IdField: &schemapb.IDs_IntId{IntId: &schemapb.LongArray{Data: []int64{1, 2, 3}}}},
		Timestamps:   []uint64{1, 2},
		NumRows:      3,
	}
	_, err = WithFilteredDeleteBody(ctx, orig, badTS, []int{0})
	assert.Error(t, err)
}
