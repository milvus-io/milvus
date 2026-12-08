package discoverer

import (
	"context"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/json"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/sessionutil"
	"github.com/milvus-io/milvus/internal/util/streamingutil/service/attributes"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestMembershipWatchIgnoresOnlyWALRoutes(t *testing.T) {
	membership := NewSessionDiscoverer(nil, OptSDPrefix("sn"), OptSDVersionRange(">=2.6.0-dev"), OptSDIgnoreWALRoutes())
	routes := NewSessionDiscoverer(nil, OptSDPrefix("sn"), OptSDVersionRange(">=2.6.0-dev"))
	session := sessionutil.SessionRaw{ServerID: 1, Address: "one", Version: "3.0.0"}
	var rev int64
	update := func(eventType mvccpb.Event_EventType, membershipChanged bool) {
		t.Helper()
		rev++
		value, err := json.Marshal(session)
		require.NoError(t, err)
		resp := clientv3.WatchResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: rev},
			Events: []*clientv3.Event{{Type: eventType, Kv: &mvccpb.KeyValue{Key: []byte("sn/1"), Value: value, ModRevision: rev}}},
		}
		changed, err := membership.handleETCDEvent(resp)
		require.NoError(t, err)
		require.Equal(t, membershipChanged, changed)
		require.Equal(t, rev, membership.revision)
		changed, err = routes.handleETCDEvent(resp)
		require.NoError(t, err)
		require.True(t, changed)
		if eventType == mvccpb.PUT {
			require.Nil(t, membership.peerSessions["sn/1"].WAL)
			require.Equal(t, session.WAL, routes.peerSessions["sn/1"].WAL)
		}
	}
	update(mvccpb.PUT, true)
	session.WAL = &sessionutil.WALRoutes{WriterTerms: map[string]int64{"p": 1}}
	update(mvccpb.PUT, false)
	session.WAL.WriterTerms["p"] = 2
	update(mvccpb.PUT, false)
	session.Address = "two"
	update(mvccpb.PUT, true)
	session.ServerLabels = map[string]string{sessionutil.LabelResourceGroup: "rg"}
	update(mvccpb.PUT, true)
	session.Stopping = true
	update(mvccpb.PUT, true)
	update(mvccpb.DELETE, true)
}

func TestSessionWatchVersionTracksAppliedEvents(t *testing.T) {
	d := NewSessionDiscoverer(nil, OptSDPrefix("sn"), OptSDVersionRange(">=2.6.0-dev"))
	put := func(id, term, rev int64) *clientv3.Event {
		value, err := json.Marshal(sessionutil.SessionRaw{
			ServerID: id, Version: "3.0.0", WAL: &sessionutil.WALRoutes{WriterTerms: map[string]int64{"p": term}},
		})
		require.NoError(t, err)
		return &clientv3.Event{Type: mvccpb.PUT, Kv: &mvccpb.KeyValue{Key: []byte(fmt.Sprintf("sn/%d", id)), Value: value, ModRevision: rev}}
	}
	apply := func(events ...*clientv3.Event) VersionedState {
		t.Helper()
		changed, err := d.handleETCDEvent(clientv3.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: 12}, Events: events})
		require.NoError(t, err)
		require.Equal(t, len(events) != 0, changed)
		return d.parseState()
	}
	first := apply(put(1, 6, 10), put(1, 7, 11))
	require.Equal(t, typeutil.VersionInt64(11), first.Version)
	require.Equal(t, first.Version, apply().Version)
	last := apply(&clientv3.Event{Type: mvccpb.DELETE, Kv: &mvccpb.KeyValue{Key: []byte("sn/1"), ModRevision: 12}}, put(2, 8, 12))
	require.True(t, last.Version.GT(first.Version))
	require.NotContains(t, last.Sessions(), int64(1))
	require.Equal(t, int64(8), last.Sessions()[2].WAL.WriterTerms["p"])
}

func TestMembershipWatchRemovesMalformedSession(t *testing.T) {
	cli, _ := kvfactory.GetEtcdAndPath()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	key := funcutil.RandomString(10) + "/sn"
	defer cli.Delete(context.Background(), key)
	put := func(value string) {
		t.Helper()
		_, err := cli.Put(ctx, key, value)
		require.NoError(t, err)
	}
	put(`{"ServerID":1,"Version":"3.0.0","WAL":{}}`)
	d := NewSessionDiscoverer(cli, OptSDPrefix(key), OptSDVersionRange(">=2.6.0-dev"), OptSDIgnoreWALRoutes())
	updates := 0
	err := d.Discover(ctx, func(state VersionedState) error {
		updates++
		if updates == 1 {
			require.Contains(t, state.Sessions(), int64(1))
			put(`{"ServerID":1,"Version":"3.0.0","WAL":{"WriterTerms":{"p":2}}}`)
			put("malformed")
			return nil
		}
		require.Empty(t, state.Sessions())
		return io.EOF
	})
	require.ErrorIs(t, err, io.EOF)
	require.Equal(t, 2, updates)
}

func TestSessionDiscovererClearsStaleSessionsOnRetry(t *testing.T) {
	etcdClient, _ := kvfactory.GetEtcdAndPath()
	prefix := funcutil.RandomString(10) + "/"
	ctx := context.Background()

	// Put 3 sessions into etcd.
	sessions := map[int64]*sessionutil.SessionRaw{
		1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
		2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.3.0"},
		3: {ServerID: 3, Address: "127.0.0.1:12347", Version: "0.4.0"},
	}
	for id, s := range sessions {
		val, err := json.Marshal(s)
		assert.NoError(t, err)
		_, err = etcdClient.Put(ctx, fmt.Sprintf("%s%d", prefix, id), string(val))
		assert.NoError(t, err)
	}

	d := NewSessionDiscoverer(etcdClient, OptSDPrefix(prefix), OptSDVersionRange(">=0.1.0"))

	// First initDiscover: should see all 3 sessions.
	err := d.initDiscover(ctx)
	assert.NoError(t, err)
	assert.Len(t, d.peerSessions, 3)

	// Delete session 2 from etcd (simulating a node going down during watch gap).
	_, err = etcdClient.Delete(ctx, fmt.Sprintf("%s%d", prefix, 2))
	assert.NoError(t, err)

	// Second initDiscover (retry after watch break): stale session 2 must be gone.
	err = d.initDiscover(ctx)
	assert.NoError(t, err)
	assert.Len(t, d.peerSessions, 2)
	for _, s := range d.peerSessions {
		assert.NotEqual(t, int64(2), s.ServerID, "stale session should have been cleared")
	}
}

func TestSessionDiscovererFiltersSessions(t *testing.T) {
	etcdClient, _ := kvfactory.GetEtcdAndPath()
	prefix := funcutil.RandomString(10) + "/"
	ctx := context.Background()

	sessions := map[int64]*sessionutil.SessionRaw{
		1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
		2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.2.0", ServerLabels: map[string]string{"skip": "true"}},
	}
	for id, s := range sessions {
		val, err := json.Marshal(s)
		assert.NoError(t, err)
		_, err = etcdClient.Put(ctx, fmt.Sprintf("%s%d", prefix, id), string(val))
		assert.NoError(t, err)
	}

	d := NewSessionDiscoverer(
		etcdClient,
		OptSDPrefix(prefix),
		OptSDVersionRange(">=0.1.0"),
		OptSDSessionFilter(func(session *sessionutil.SessionRaw) bool {
			return session.ServerLabels["skip"] != "true"
		}),
	)

	err := d.Discover(ctx, func(state VersionedState) error {
		sessions := state.Sessions()
		assert.Equal(t, map[int64]*sessionutil.SessionRaw{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
		}, sessions)
		return io.EOF
	})
	assert.ErrorIs(t, err, io.EOF)
}

func TestSessionDiscoverer(t *testing.T) {
	etcdClient, _ := kvfactory.GetEtcdAndPath()
	targetVersion := "0.1.0"
	prefix := funcutil.RandomString(10) + "/"
	d := NewSessionDiscoverer(etcdClient, OptSDPrefix(prefix), OptSDVersionRange(">="+targetVersion))

	expected := []map[int64]*sessionutil.SessionRaw{
		{},
		{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
		},
		{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
			2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.4.0"},
		},
		{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
			2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.4.0"},
			3: {ServerID: 3, Address: "127.0.0.1:12347", Version: "0.3.0"},
		},
		{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
			2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.4.0"},
			3: {ServerID: 3, Address: "127.0.0.1:12347", Version: "0.3.0", Stopping: true},
		},
		{
			1: {ServerID: 1, Address: "127.0.0.1:12345", Version: "0.2.0"},
			2: {ServerID: 2, Address: "127.0.0.1:12346", Version: "0.4.0"},
			3: {ServerID: 3, Address: "127.0.0.1:12347", Version: "0.3.0"},
			4: {ServerID: 4, Address: "127.0.0.1:12348", Version: "0.0.1"}, // version filtering
		},
	}

	idx := 0
	var lastVersion typeutil.Version = typeutil.VersionInt64(-1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	err := d.Discover(ctx, func(state VersionedState) error {
		sessions := state.Sessions()

		expectedSessions := make(map[int64]*sessionutil.SessionRaw, len(expected[idx]))
		for k, v := range expected[idx] {
			if semver.MustParse(v.Version).GT(semver.MustParse(targetVersion)) {
				expectedSessions[k] = v
			}
		}
		assert.Equal(t, expectedSessions, sessions)
		assert.True(t, state.Version.GT(lastVersion))

		lastVersion = state.Version
		if idx < len(expected)-1 {
			ops := make([]clientv3.Op, 0, len(expected[idx+1]))
			for k, v := range expected[idx+1] {
				sessionStr, err := json.Marshal(v)
				assert.NoError(t, err)
				ops = append(ops, clientv3.OpPut(fmt.Sprintf("%s%d", prefix, k), string(sessionStr)))
			}

			resp, err := etcdClient.Txn(ctx).Then(
				ops...,
			).Commit()
			assert.NoError(t, err)
			assert.NotNil(t, resp)
			idx++
			return nil
		}
		return io.EOF
	})
	assert.ErrorIs(t, err, io.EOF)

	// Do a init discover here.
	d = NewSessionDiscoverer(etcdClient, OptSDPrefix(prefix), OptSDVersionRange(">="+targetVersion))
	err = d.Discover(ctx, func(state VersionedState) error {
		// balance attributes
		sessions := state.Sessions()
		expectedSessions := make(map[int64]*sessionutil.SessionRaw, len(expected[idx]))
		for k, v := range expected[idx] {
			if semver.MustParse(v.Version).GT(semver.MustParse(targetVersion)) {
				expectedSessions[k] = v
			}
		}
		assert.Equal(t, expectedSessions, sessions)

		// resolver attributes
		for _, addr := range state.State.Addresses {
			serverID := attributes.GetServerID(addr.Attributes)
			assert.NotNil(t, serverID)
		}
		return io.EOF
	})
	assert.ErrorIs(t, err, io.EOF)

	d = NewSessionDiscoverer(etcdClient, OptSDPrefix(prefix), OptSDVersionRange(">="+targetVersion), OptSDForcePort(12345))
	err = d.Discover(ctx, func(state VersionedState) error {
		// balance attributes
		expectedSessions := make(map[int64]*sessionutil.SessionRaw, len(expected[idx]))
		for k, v := range expected[idx] {
			if semver.MustParse(v.Version).GT(semver.MustParse(targetVersion)) {
				expectedSessions[k] = v
			}
		}
		assert.NotZero(t, len(expectedSessions))

		// resolver attributes
		for _, addr := range state.State.Addresses {
			serverID := attributes.GetServerID(addr.Attributes)
			assert.NotNil(t, serverID)
			_, port, err := net.SplitHostPort(addr.Addr)
			assert.NoError(t, err)
			assert.Equal(t, "12345", port)
		}
		return io.EOF
	})
	assert.ErrorIs(t, err, io.EOF)
}
