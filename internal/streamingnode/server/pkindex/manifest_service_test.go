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

package pkindex

import (
	"context"
	"testing"

	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	pkroot "github.com/milvus-io/milvus/internal/pkindex"
	"github.com/milvus-io/milvus/internal/pkindex/codec"
	"github.com/milvus-io/milvus/internal/pkindex/sst"
	"github.com/milvus-io/milvus/pkg/v3/proto/pkindexpb"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

type fakeManifestService struct {
	flushReq    *pkindexpb.CommitFlushRequest
	flushResp   *pkindexpb.Manifest
	flushErr    error
	lookupReq   *pkindexpb.GetRecoveryManifestsRequest
	lookupCalls int
	lookupResp  []*pkindexpb.ManifestPointerEntry
	lookupErr   error
}

func (f *fakeManifestService) CommitFlush(_ context.Context, req *pkindexpb.CommitFlushRequest) (*pkindexpb.Manifest, error) {
	f.flushReq = req
	return f.flushResp, f.flushErr
}

func (f *fakeManifestService) GetRecoveryManifests(_ context.Context, req *pkindexpb.GetRecoveryManifestsRequest) ([]*pkindexpb.ManifestPointerEntry, error) {
	f.lookupReq = req
	f.lookupCalls++
	return f.lookupResp, f.lookupErr
}

type fakeObjectReader struct {
	objects map[string][]byte
	err     error
}

func (f *fakeObjectReader) ReadObject(_ context.Context, key string) ([]byte, error) {
	if f.err != nil {
		return nil, f.err
	}
	b, ok := f.objects[key]
	if !ok {
		return nil, errors.Mark(errors.Newf("object %s does not exist", key), pkroot.ErrCorrupted)
	}
	return b, nil
}

func TestNewManifestServiceCommitterPanicsOnNil(t *testing.T) {
	assert.Panics(t, func() { NewManifestServiceCommitter(nil, &fakeObjectReader{}) })
	assert.Panics(t, func() { NewManifestServiceCommitter(&fakeManifestService{}, nil) })
}

func TestManifestServiceCommitFlushTranslatesFieldsAndErrors(t *testing.T) {
	ctx := context.Background()
	svc := &fakeManifestService{
		flushResp: &pkindexpb.Manifest{
			CollectionId:       7,
			IndexId:            11,
			Vchannel:           "ch_0_7v0",
			Version:            3,
			CheckpointTimeTick: 900,
			SstBasePath:        "root/pk_index/7/11/ch_0_7v0/sst",
			CodecVersion:       codec.CurrentVersion,
			Ssts: []*pkindexpb.SSTRef{
				{Id: 42, Size: 100, MinKey: []byte("a"), MaxKey: []byte("z"), NumEntries: 5},
			},
		},
	}
	c := NewManifestServiceCommitter(svc, &fakeObjectReader{})

	view, err := c.CommitFlush(ctx, FlushArgs{
		CollectionID:       7,
		IndexID:            11,
		VChannel:           "ch_0_7v0",
		PChannelTerm:       2,
		AddSSTs:            []sst.Info{{ID: 42, Size: 100, MinKey: []byte("a"), MaxKey: []byte("z"), NumEntries: 5}},
		CheckpointTimeTick: 900,
		ResetTimeTick:      800,
	})
	require.NoError(t, err)
	assert.EqualValues(t, 11, svc.flushReq.GetIndexId())
	assert.EqualValues(t, 800, svc.flushReq.GetResetTimeTick())
	assert.EqualValues(t, 3, view.Version)
	assert.EqualValues(t, 900, view.CheckpointTimeTick)
	assert.Equal(t, codec.CurrentVersion, view.CodecVersion)
	require.Len(t, view.SSTs, 1)
	assert.Equal(t, sst.ID(42), view.SSTs[0].ID)

	// Nil manifest is rejected.
	svc.flushResp = nil
	_, err = c.CommitFlush(ctx, FlushArgs{VChannel: "ch_0_7v0"})
	require.ErrorIs(t, err, ErrRejected)

	// Error classification:
	cases := []struct {
		name      string
		err       error
		wantIs    error
		wantFatal bool
	}{
		{"fenced", merr.WrapErrChannelNotAvailable("ch"), ErrFenced, true},
		{"sst reclaimed", merr.WrapErrChannelPKIndexSSTReclaimed("ch", "sst 42 reclaimed"), ErrSSTReclaimed, false},
		{"non-retryable merr", merr.WrapErrServiceInternal("bad"), ErrRejected, true},
		{"retryable merr", merr.WrapErrServiceUnavailable("down"), nil, false},
		{"canceled", context.Canceled, context.Canceled, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc.flushErr = tc.err
			_, err := c.CommitFlush(ctx, FlushArgs{VChannel: "ch_0_7v0"})
			require.Error(t, err)
			if tc.wantIs != nil {
				assert.True(t, errors.Is(err, tc.wantIs), "got %v, want %v", err, tc.wantIs)
			}
			assert.Equal(t, tc.wantFatal, IsFatal(err))
		})
	}
}

func TestManifestServiceGetAndReadManifests(t *testing.T) {
	ctx := context.Background()
	body, err := proto.Marshal(&pkindexpb.Manifest{
		Version:            2,
		SstBasePath:        "root/pk_index/7/11/v0/sst",
		CheckpointTimeTick: 500,
		CodecVersion:       codec.CurrentVersion,
		Ssts:               []*pkindexpb.SSTRef{{Id: 9, Size: 10}},
	})
	require.NoError(t, err)
	reader := &fakeObjectReader{objects: map[string][]byte{
		"k1":  body,
		"bad": []byte("not-proto"),
	}}
	svc := &fakeManifestService{
		lookupResp: []*pkindexpb.ManifestPointerEntry{
			{Status: merr.Success(), Found: true, Pointer: &pkindexpb.ManifestPointer{Version: 2, BodyKey: "k1"}},
			{Status: merr.Success(), Found: false},
			{Status: merr.Status(merr.WrapErrDataIntegrity(errors.New("corrupt"), "bad pointer"))},
		},
	}
	c := NewManifestServiceCommitter(svc, reader)

	got, err := c.GetRecoveryManifests(ctx, []VChannelRef{
		{CollectionID: 7, IndexID: 11, VChannel: "v0"},
		{CollectionID: 7, IndexID: 11, VChannel: "v1"},
		{CollectionID: 7, IndexID: 11, VChannel: "v2"},
	})
	require.NoError(t, err)
	require.Len(t, got, 3)
	assert.EqualValues(t, 11, svc.lookupReq.GetTargets()[0].GetIndexId())
	assert.False(t, svc.lookupReq.GetAllowCache())
	assert.True(t, got[0].Found)
	assert.Equal(t, "k1", got[0].BodyKey)
	assert.False(t, got[1].Found)
	assert.True(t, errors.Is(got[2].Err, ErrRejected), "got %v", got[2].Err)

	cached, err := c.GetCachedManifests(ctx, []VChannelRef{
		{CollectionID: 7, IndexID: 11, VChannel: "v0"},
		{CollectionID: 7, IndexID: 11, VChannel: "v1"},
		{CollectionID: 7, IndexID: 11, VChannel: "v2"},
	})
	require.NoError(t, err)
	require.Len(t, cached, 3)
	assert.True(t, svc.lookupReq.GetAllowCache())
	assert.True(t, cached[0].Found)

	view, err := c.ReadManifest(ctx, "k1")
	require.NoError(t, err)
	assert.EqualValues(t, 2, view.Version)
	assert.EqualValues(t, 500, view.CheckpointTimeTick)
	assert.Equal(t, codec.CurrentVersion, view.CodecVersion)

	_, err = c.ReadManifest(ctx, "bad")
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted), "got %v", err)

	_, err = c.ReadManifest(ctx, "missing")
	assert.True(t, errors.Is(err, pkroot.ErrCorrupted), "got %v", err)
}
