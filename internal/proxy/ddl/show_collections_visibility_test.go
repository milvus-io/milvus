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

package ddl

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/milvuspb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/proxy/metacache"
	"github.com/milvus-io/milvus/internal/types"
	"github.com/milvus-io/milvus/pkg/v3/proto/querypb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/crypto"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

// listingCaller is the user showInMemory runs as.
const listingCaller = "alice"

// listingCoordinator lists, like RootCoord, only the collections the caller
// may see, while describing any collection to the shared metadata cache.
type listingCoordinator struct {
	types.MixCoordClient
	collections map[string]int64 // name -> ID, all in the default database
	aliases     map[string]string
	listable    map[int64]bool
	// dropping holds collections being dropped or restored. RootCoord
	// describes them by name as not found, naming their ID.
	dropping map[string]int64

	listRequests  []*milvuspb.ShowCollectionsRequest
	loadRequests  [][]int64
	describeUsers []string // user of each DescribeCollection, "" for none
	listUsers     []string // user of each ShowCollections, "" for none

	// listErr, when set, fails every ShowCollections.
	listErr error
}

// outgoingUser returns the user an RPC carries, or "" if it carries none.
func outgoingUser(ctx context.Context) string {
	md, _ := metadata.FromOutgoingContext(ctx)
	values := md.Get(strings.ToLower(util.HeaderAuthorize))
	if len(values) == 0 {
		return ""
	}
	credential, err := crypto.Base64Decode(values[len(values)-1])
	if err != nil {
		return "undecodable"
	}
	return strings.SplitN(credential, util.CredentialSeparator, 2)[0]
}

func (c *listingCoordinator) DescribeCollection(ctx context.Context, req *milvuspb.DescribeCollectionRequest, _ ...grpc.CallOption) (*milvuspb.DescribeCollectionResponse, error) {
	c.describeUsers = append(c.describeUsers, outgoingUser(ctx))
	name := req.GetCollectionName()
	if target, ok := c.aliases[name]; ok {
		name = target
	}
	if id, ok := c.dropping[name]; ok {
		return &milvuspb.DescribeCollectionResponse{Status: merr.Status(merr.WrapErrCollectionNotFound(id))}, nil
	}
	for collectionName, collectionID := range c.collections {
		if req.GetCollectionID() != 0 && collectionID == req.GetCollectionID() {
			name = collectionName
		}
	}
	id, ok := c.collections[name]
	if !ok {
		return &milvuspb.DescribeCollectionResponse{
			Status: merr.Status(merr.WrapErrCollectionNotFoundWithDB(req.GetDbName(), req.GetCollectionName())),
		}, nil
	}
	resp := &milvuspb.DescribeCollectionResponse{
		Status: merr.Success(), CollectionID: id, DbName: util.DefaultDBName, ShardsNum: 1,
		Schema: &schemapb.CollectionSchema{Name: name, Fields: []*schemapb.FieldSchema{
			{FieldID: 100, Name: "pk", DataType: schemapb.DataType_Int64, IsPrimaryKey: true},
		}},
	}
	// RootCoord declares the aliases, which lets the cache resolve them.
	for alias, target := range c.aliases {
		if target == name {
			resp.Aliases = append(resp.Aliases, alias)
		}
	}
	return resp, nil
}

func (c *listingCoordinator) ShowCollections(ctx context.Context, req *milvuspb.ShowCollectionsRequest, _ ...grpc.CallOption) (*milvuspb.ShowCollectionsResponse, error) {
	c.listRequests = append(c.listRequests, proto.Clone(req).(*milvuspb.ShowCollectionsRequest))
	user := outgoingUser(ctx)
	c.listUsers = append(c.listUsers, user)
	if c.listErr != nil {
		return &milvuspb.ShowCollectionsResponse{Status: merr.Status(c.listErr)}, nil
	}
	selected := map[string]bool{}
	for _, name := range req.GetCollectionNames() {
		selected[name] = true
	}
	resp := &milvuspb.ShowCollectionsResponse{Status: merr.Success()}
	for name, id := range c.collections {
		// RootCoord lists every collection for a request without a user.
		if (user != "" && !c.listable[id]) || (len(selected) > 0 && !selected[name]) {
			continue
		}
		resp.CollectionNames = append(resp.CollectionNames, name)
		resp.CollectionIds = append(resp.CollectionIds, id)
		resp.CreatedTimestamps = append(resp.CreatedTimestamps, 1)
		resp.CreatedUtcTimestamps = append(resp.CreatedUtcTimestamps, 1)
		resp.ShardsNum = append(resp.ShardsNum, 1)
	}
	return resp, nil
}

func (c *listingCoordinator) ShowLoadCollections(_ context.Context, req *querypb.ShowCollectionsRequest, _ ...grpc.CallOption) (*querypb.ShowCollectionsResponse, error) {
	c.loadRequests = append(c.loadRequests, req.GetCollectionIDs())
	ids := req.GetCollectionIDs()
	if len(ids) == 0 {
		// Without IDs QueryCoord reports every loaded collection.
		for _, id := range c.collections {
			ids = append(ids, id)
		}
	}
	resp := &querypb.ShowCollectionsResponse{Status: merr.Success()}
	for _, id := range ids {
		resp.CollectionIDs = append(resp.CollectionIDs, id)
		resp.InMemoryPercentages = append(resp.InMemoryPercentages, 100)
		resp.QueryServiceAvailable = append(resp.QueryServiceAvailable, true)
	}
	return resp, nil
}

func showInMemory(t *testing.T, coord *listingCoordinator, cache Cache, names ...string) (*milvuspb.ShowCollectionsResponse, error) {
	ctx := GetContext(context.Background(), listingCaller+util.CredentialSeparator+"password")
	task := &ShowCollectionsTask{
		baseTask:  baseTask{MetaCache: cache},
		Condition: NewTaskCondition(ctx),
		ShowCollectionsRequest: &milvuspb.ShowCollectionsRequest{
			DbName: util.DefaultDBName, Type: milvuspb.ShowType_InMemory, CollectionNames: names,
		},
		ctx:      ctx,
		mixCoord: coord,
	}
	require.NoError(t, task.OnEnqueue())
	require.NoError(t, task.PreExecute(ctx))
	if err := task.Execute(ctx); err != nil {
		return nil, err
	}
	return task.result, nil
}

// probeCoordinator lists "visible" for the caller and, if withProbe, also has
// "probe", which the caller may not list.
func probeCoordinator(withProbe bool) *listingCoordinator {
	coord := &listingCoordinator{
		collections: map[string]int64{"visible": 1},
		aliases:     map[string]string{},
		listable:    map[int64]bool{1: true},
	}
	if withProbe {
		coord.collections["probe"] = 2
	}
	return coord
}

func newListingCache(t *testing.T, coord *listingCoordinator) *metacache.MetaCache {
	cache, err := metacache.NewMetaCache(coord)
	require.NoError(t, err)
	t.Cleanup(cache.Close)
	return cache
}

// notFoundStatus is the status of a name that resolves to no collection. It is
// written out, not taken from the code under test, and it is what the
// metadata cache itself returns for such a name, which
// TestShowCollectionsInMemoryReportsFirstUnreturnableName checks.
func notFoundStatus(collectionName string) *commonpb.Status {
	reason := "collection not found[database=" + util.DefaultDBName + "][collection=" + collectionName + "]"
	return &commonpb.Status{
		ErrorCode: commonpb.ErrorCode_CollectionNotExists,
		Reason:    reason,
		Code:      100,
		Retriable: false,
		Detail:    reason,
		ExtraInfo: map[string]string{merr.InputErrorFlagKey: "true"},
	}
}

func assertNotFound(t *testing.T, err error, collectionName string) {
	t.Helper()
	assert.True(t, proto.Equal(notFoundStatus(collectionName), merr.Status(err)),
		"want %v, got %v", notFoundStatus(collectionName), merr.Status(err))
}

// A collection the caller may not list must not become visible because the
// shared metadata cache can resolve its name, whether or not another caller
// has already warmed the cache.
func TestShowCollectionsInMemoryHidesUnlistedCollections(t *testing.T) {
	paramtable.Init()
	metacache.MockPublishedSchemaForTest(t)
	newCoord := func(withHidden bool) *listingCoordinator {
		coord := &listingCoordinator{
			collections: map[string]int64{"visible": 1},
			aliases:     map[string]string{"visible_alias": "visible"},
			listable:    map[int64]bool{1: true},
		}
		if withHidden {
			coord.collections["hidden"] = 2
			coord.aliases["hidden_alias"] = "hidden"
		}
		return coord
	}
	newCache := func(coord *listingCoordinator) *metacache.MetaCache {
		cache, err := metacache.NewMetaCache(coord)
		require.NoError(t, err)
		t.Cleanup(cache.Close)
		return cache
	}

	for _, warm := range []bool{false, true} {
		for _, name := range []string{"hidden", "hidden_alias"} {
			coord := newCoord(true)
			cache := newCache(coord)
			if warm {
				for _, warmed := range []string{"visible", name} {
					_, err := cache.GetCollectionID(context.Background(), util.DefaultDBName, warmed)
					require.NoError(t, err)
				}
			}
			describes := len(coord.describeUsers)
			_, hiddenErr := showInMemory(t, coord, cache, "visible", name)
			require.Error(t, hiddenErr)
			assert.Empty(t, coord.loadRequests, "load state of an unlisted collection must not be read")
			for _, user := range coord.describeUsers {
				assert.Empty(t, user, "names are resolved with the cluster identity")
			}
			require.Len(t, coord.listUsers, 1)
			assert.Equal(t, listingCaller, coord.listUsers[0], "RootCoord lists for the caller")
			if warm {
				assert.Equal(t, describes, len(coord.describeUsers), "%s: a warm name is not described again", name)
			}

			absent := newCoord(false)
			_, absentErr := showInMemory(t, absent, newCache(absent), "visible", name)
			require.Error(t, absentErr)
			assert.True(t, proto.Equal(merr.Status(hiddenErr), merr.Status(absentErr)),
				"warm=%v %s: an unlisted collection must look absent: %v / %v", warm, name, hiddenErr, absentErr)
			assertNotFound(t, absentErr, name)
		}
	}

	coord := newCoord(true)
	resp, err := showInMemory(t, coord, newCache(coord), "visible_alias")
	require.NoError(t, err)
	assert.Equal(t, []string{"visible_alias"}, resp.GetCollectionNames())
	assert.Equal(t, []int64{1}, resp.GetCollectionIds())
	assert.Equal(t, []int64{100}, resp.GetInMemoryPercentages())
	require.Len(t, coord.listRequests, 1)
	assert.Equal(t, []string{"visible"}, coord.listRequests[0].GetCollectionNames(), "RootCoord selects by collection name, not alias")

	// Without names the listing is RootCoord's, as before, even though the
	// hidden collection is loaded too.
	coord = newCoord(true)
	resp, err = showInMemory(t, coord, newCache(coord))
	require.NoError(t, err)
	assert.Equal(t, []string{"visible"}, resp.GetCollectionNames())
	assert.Empty(t, coord.listRequests[0].GetCollectionNames())

	// Every listed collection stays visible, so callers that may see a
	// collection are unaffected.
	coord = newCoord(true)
	coord.listable[2] = true
	resp, err = showInMemory(t, coord, newCache(coord), "visible", "hidden_alias")
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"visible", "hidden_alias"}, resp.GetCollectionNames())
	assert.Equal(t, commonpb.ErrorCode_Success, resp.GetStatus().GetErrorCode())
}

// In a batch, the first name that cannot be returned is reported, and it is
// the same name whether the other names are absent or only hidden.
func TestShowCollectionsInMemoryReportsFirstUnreturnableName(t *testing.T) {
	paramtable.Init()
	metacache.MockPublishedSchemaForTest(t)
	// The metadata cache reports an absent name with notFoundStatus.
	_, err := newListingCache(t, probeCoordinator(false)).GetCollectionInfo(context.Background(), util.DefaultDBName, "never_existed", 0)
	assertNotFound(t, err, "never_existed")

	for _, tc := range []struct {
		names    []string
		reported string
	}{
		{[]string{"probe", "never_existed"}, "probe"},
		{[]string{"visible", "probe", "never_existed"}, "probe"},
		{[]string{"never_existed", "probe"}, "never_existed"},
	} {
		for _, warm := range []bool{false, true} {
			hidden := probeCoordinator(true)
			cache := newListingCache(t, hidden)
			if warm {
				_, err := cache.GetCollectionID(context.Background(), util.DefaultDBName, "probe")
				require.NoError(t, err)
			}
			_, hiddenErr := showInMemory(t, hidden, cache, tc.names...)
			require.ErrorIs(t, hiddenErr, merr.ErrCollectionNotFound)
			assert.Empty(t, hidden.loadRequests)

			absent := probeCoordinator(false)
			_, absentErr := showInMemory(t, absent, newListingCache(t, absent), tc.names...)
			require.ErrorIs(t, absentErr, merr.ErrCollectionNotFound)
			assert.True(t, proto.Equal(merr.Status(hiddenErr), merr.Status(absentErr)),
				"warm=%v %v: a hidden collection must look absent: %v / %v", warm, tc.names, hiddenErr, absentErr)
			assertNotFound(t, absentErr, tc.reported)
		}
	}
}

// A collection being dropped or restored is reported by name, like an absent
// one, not by the ID RootCoord names.
func TestShowCollectionsInMemoryDroppingCollectionLooksAbsent(t *testing.T) {
	paramtable.Init()
	metacache.MockPublishedSchemaForTest(t)
	for _, names := range [][]string{{"gone"}, {"visible", "gone"}} {
		newCoord := func() *listingCoordinator {
			return &listingCoordinator{
				collections: map[string]int64{"visible": 1},
				aliases:     map[string]string{},
				listable:    map[int64]bool{1: true},
			}
		}
		dropping := newCoord()
		dropping.dropping = map[string]int64{"gone": 449000000000000123}
		droppingCache, err := metacache.NewMetaCache(dropping)
		require.NoError(t, err)
		t.Cleanup(droppingCache.Close)
		_, droppingErr := showInMemory(t, dropping, droppingCache, names...)
		require.ErrorIs(t, droppingErr, merr.ErrCollectionNotFound)

		absent := newCoord()
		absentCache, err := metacache.NewMetaCache(absent)
		require.NoError(t, err)
		t.Cleanup(absentCache.Close)
		_, absentErr := showInMemory(t, absent, absentCache, names...)
		require.ErrorIs(t, absentErr, merr.ErrCollectionNotFound)
		assert.True(t, proto.Equal(merr.Status(droppingErr), merr.Status(absentErr)),
			"%v: %v / %v", names, droppingErr, absentErr)
		assert.NotContains(t, droppingErr.Error(), "449000000000000123")
		assertNotFound(t, absentErr, "gone")
	}
}

// A cached name is checked by the collection ID it resolves to. When the name
// has since passed to another collection, the cached collection is not the
// one RootCoord lists under the name, and its load state is not read.
func TestShowCollectionsInMemoryChecksCachedCollectionID(t *testing.T) {
	paramtable.Init()
	metacache.MockPublishedSchemaForTest(t)
	for _, names := range [][]string{{"probe"}, {"visible", "probe"}} {
		coord := probeCoordinator(true)
		cache := newListingCache(t, coord)
		_, err := cache.GetCollectionID(context.Background(), util.DefaultDBName, "probe")
		require.NoError(t, err)

		// Collection 2 is renamed, and a collection the caller may list
		// takes its old name.
		coord.collections["renamed"] = 2
		coord.collections["probe"] = 5
		coord.listable[5] = true

		_, err = showInMemory(t, coord, cache, names...)
		assertNotFound(t, err, "probe")
		assert.Empty(t, coord.loadRequests, "%v: load state of the cached collection must not be read", names)
	}
}

// RootCoord is asked whether or not the names resolve, so a failed listing
// fails a request the same way whether a name is absent or only hidden, and
// an absent name never selects every collection.
func TestShowCollectionsInMemoryListingFailureLooksTheSame(t *testing.T) {
	paramtable.Init()
	metacache.MockPublishedSchemaForTest(t)
	listErr := merr.WrapErrServiceUnavailable("listing failed")
	for _, names := range [][]string{{"probe"}, {"never_existed", "probe"}, {"visible", "probe"}} {
		hidden := probeCoordinator(true)
		hidden.listErr = listErr
		_, hiddenErr := showInMemory(t, hidden, newListingCache(t, hidden), names...)
		require.ErrorIs(t, hiddenErr, merr.ErrServiceUnavailable)

		absent := probeCoordinator(false)
		absent.listErr = listErr
		_, absentErr := showInMemory(t, absent, newListingCache(t, absent), names...)
		assert.True(t, proto.Equal(merr.Status(hiddenErr), merr.Status(absentErr)),
			"%v: %v / %v", names, hiddenErr, absentErr)
		require.Len(t, absent.listRequests, 1)
		assert.Equal(t, names, absent.listRequests[0].GetCollectionNames(), "an absent name is selected as given")
	}
}
