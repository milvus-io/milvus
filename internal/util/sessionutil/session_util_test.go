package sessionutil

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/blang/semver/v4"
	"github.com/cockroachdb/errors"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"go.etcd.io/etcd/api/v3/mvccpb"
	v3rpc "go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/milvus-io/milvus/internal/json"
	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/proto/streamingpb"
	"github.com/milvus-io/milvus/pkg/v3/util/etcd"
	"github.com/milvus-io/milvus/pkg/v3/util/funcutil"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestGetServerIDConcurrently(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)

	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	err := etcdKV.RemoveWithPrefix(ctx, "")
	assert.NoError(t, err)

	defer etcdKV.RemoveWithPrefix(ctx, "")

	var wg sync.WaitGroup
	muList := sync.Mutex{}

	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	res := make([]int64, 0)

	getIDFunc := func() {
		id, err := s.getServerID()
		assert.NoError(t, err)
		muList.Lock()
		res = append(res, id)
		muList.Unlock()
		wg.Done()
	}

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go getIDFunc()
	}
	wg.Wait()
	assert.ElementsMatch(t, []int64{1, 1, 1, 1, 1, 1, 1, 1, 1, 1}, res)
}

func TestInit(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)

	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	err := etcdKV.RemoveWithPrefix(ctx, "")
	assert.NoError(t, err)

	defer etcdKV.RemoveWithPrefix(ctx, "")

	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	s.Init("inittest", "testAddr", false)
	assert.NotEqual(t, int64(0), s.LeaseID)
	assert.NotEqual(t, int64(0), s.ServerID)
	s.Register()
	sessions, _, err := s.GetSessions(ctx, "inittest")
	assert.NoError(t, err)
	assert.Contains(t, sessions, "inittest-"+strconv.FormatInt(s.ServerID, 10))
}

func TestInitNoArgs(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)

	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	err := etcdKV.RemoveWithPrefix(ctx, "")
	assert.NoError(t, err)

	defer etcdKV.RemoveWithPrefix(ctx, "")

	s := NewSession(ctx)
	s.Init("inittest", "testAddr", false)
	assert.NotEqual(t, int64(0), s.LeaseID)
	assert.NotEqual(t, int64(0), s.ServerID)
	s.Register()
	sessions, _, err := s.GetSessions(ctx, "inittest")
	assert.NoError(t, err)
	assert.Contains(t, sessions, "inittest-"+strconv.FormatInt(s.ServerID, 10))
}

func TestUpdateSessions(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)

	defer etcdKV.RemoveWithPrefix(ctx, "")

	var wg sync.WaitGroup
	muList := sync.Mutex{}

	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))

	sessions, rev, err := s.GetSessions(ctx, "test")
	assert.NoError(t, err)
	assert.Equal(t, len(sessions), 0)
	watcher := s.WatchServices("test", rev, nil)

	sList := []*Session{}

	getIDFunc := func() {
		singleS := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
		singleS.Init("test", "testAddr", false)
		singleS.Register()
		muList.Lock()
		sList = append(sList, singleS)
		muList.Unlock()
		wg.Done()
	}

	for i := 0; i < 10; i++ {
		wg.Add(1)
		go getIDFunc()
	}
	wg.Wait()

	assert.Eventually(t, func() bool {
		sessions, _, _ := s.GetSessions(ctx, "test")
		return len(sessions) == 10
	}, 10*time.Second, 100*time.Millisecond)
	notExistSessions, _, _ := s.GetSessions(ctx, "testt")
	assert.Equal(t, len(notExistSessions), 0)

	etcdKV.RemoveWithPrefix(ctx, "")
	assert.Eventually(t, func() bool {
		sessions, _, _ := s.GetSessions(ctx, "test")
		return len(sessions) == 0
	}, 10*time.Second, 100*time.Millisecond)

	sessionEvents := []*SessionEvent{}
	addEventLen := 0
	delEventLen := 0

	ch := time.After(time.Second * 5)
LOOP:
	for {
		select {
		case <-ch:
			t.FailNow()
		case sessionEvent := <-watcher.EventChannel():

			if sessionEvent.EventType == SessionAddEvent {
				addEventLen++
			}
			if sessionEvent.EventType == SessionDelEvent {
				delEventLen++
			}
			sessionEvents = append(sessionEvents, sessionEvent)
			if len(sessionEvents) == 20 {
				break LOOP
			}
		}
	}
	assert.Equal(t, addEventLen, 10)
	assert.Equal(t, delEventLen, 10)
}

func TestWatcherHandleWatchResp(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()

	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
	etcdCli, _ := kvfactory.GetEtcdAndPath()

	etcdKV := etcdkv.NewEtcdKV(etcdCli, "/by-dev/session-ut")
	defer etcdKV.RemoveWithPrefix(ctx, "/by-dev/session-ut")
	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	defer s.Stop()

	getWatcher := func(s *Session, rewatch Rewatch) *sessionWatcher {
		return &sessionWatcher{
			s:        s,
			ctx:      s.ctx,
			prefix:   "test",
			rewatch:  rewatch,
			eventCh:  make(chan *SessionEvent, 10),
			validate: func(*Session) bool { return true },
		}
	}

	t.Run("handle normal events", func(t *testing.T) {
		w := getWatcher(s, nil)
		wresp := clientv3.WatchResponse{
			Events: []*clientv3.Event{
				{
					Type: mvccpb.PUT,
					Kv: &mvccpb.KeyValue{
						Value: []byte(`{"ServerID": 1, "ServerName": "test1"}`),
					},
				},
				{
					Type: mvccpb.DELETE,
					PrevKv: &mvccpb.KeyValue{
						Value: []byte(`{"ServerID": 2, "ServerName": "test2"}`),
					},
				},
			},
		}
		assert.NotPanics(t, func() {
			w.handleWatchResponse(wresp)
		})

		assert.Equal(t, 2, len(w.eventCh))
	})

	t.Run("handle abnormal events", func(t *testing.T) {
		w := getWatcher(s, nil)
		wresp := clientv3.WatchResponse{
			Events: []*clientv3.Event{
				{
					Type: mvccpb.PUT,
					Kv: &mvccpb.KeyValue{
						Value: []byte(``),
					},
				},
				{
					Type: mvccpb.DELETE,
					PrevKv: &mvccpb.KeyValue{
						Value: []byte(``),
					},
				},
			},
		}
		assert.NotPanics(t, func() {
			w.handleWatchResponse(wresp)
		})
		assert.Equal(t, 0, len(w.eventCh))
	})

	t.Run("err compacted resp, nil Rewatch", func(t *testing.T) {
		w := getWatcher(s, nil)
		wresp := clientv3.WatchResponse{
			CompactRevision: 1,
		}
		assert.NotPanics(t, func() {
			w.handleWatchResponse(wresp)
		})
	})

	t.Run("err compacted resp, valid Rewatch", func(t *testing.T) {
		w := getWatcher(s, func(sessions map[string]*Session) error {
			return nil
		})
		wresp := clientv3.WatchResponse{
			CompactRevision: 1,
		}
		assert.NotPanics(t, func() {
			w.handleWatchResponse(wresp)
		})
	})

	t.Run("err canceled", func(t *testing.T) {
		w := getWatcher(s, nil)
		wresp := clientv3.WatchResponse{
			Canceled: true,
		}

		assert.Panics(t, func() {
			w.handleWatchResponse(wresp)
		})
	})

	t.Run("error during shutdown does not panic", func(t *testing.T) {
		// When the session ctx is canceled (graceful shutdown), the etcd watch
		// delivers a final error response; handling it must exit quietly instead
		// of crashing the process.
		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		downSession := NewSessionWithEtcd(cctx, metaRoot, etcdCli)
		w := getWatcher(downSession, nil)
		wresp := clientv3.WatchResponse{
			Canceled: true,
		}
		assert.NotPanics(t, func() {
			w.handleWatchResponse(wresp)
		})
	})

	t.Run("err handled but rewatch failed", func(t *testing.T) {
		w := getWatcher(s, func(sessions map[string]*Session) error {
			return errors.New("mocked")
		})
		wresp := clientv3.WatchResponse{
			CompactRevision: 1,
		}
		assert.Panics(t, func() {
			w.handleWatchResponse(wresp)
		})
	})

	t.Run("invalid auth token triggers rewatch instead of close", func(t *testing.T) {
		rewatched := false
		w := getWatcher(s, func(sessions map[string]*Session) error {
			rewatched = true
			return nil
		})
		// An Unauthenticated watch error is recoverable: the watcher must
		// re-establish the watch (which refreshes the etcd auth token via the
		// unary path) rather than close the channel and panic.
		err := w.handleWatchErr(v3rpc.ErrInvalidAuthToken)
		assert.NoError(t, err)
		assert.True(t, rewatched)
		assert.NotNil(t, w.rch)
	})

	t.Run("non-retriable error closes channel", func(t *testing.T) {
		w := getWatcher(s, nil)
		err := w.handleWatchErr(errors.New("some fatal error"))
		assert.Error(t, err)
	})
}

func TestSession_Registered(t *testing.T) {
	session := &Session{}
	session.UpdateRegistered(false)
	assert.False(t, session.Registered())
	session.UpdateRegistered(true)
	assert.True(t, session.Registered())
}

func TestSession_String(t *testing.T) {
	s := &Session{}
	mlog.Debug(context.TODO(), "log session", mlog.Any("session", s))
}

func TestSesssionMarshal(t *testing.T) {
	s := &Session{
		SessionRaw: SessionRaw{
			ServerID:   1,
			ServerName: "test",
			Address:    "localhost",
		},
		Version: common.Version,
	}

	bs, err := json.Marshal(s)
	require.NoError(t, err)

	s2 := &Session{}
	err = json.Unmarshal(bs, s2)
	assert.NoError(t, err)
	assert.Equal(t, s.ServerID, s2.ServerID)
	assert.Equal(t, s.ServerName, s2.ServerName)
	assert.Equal(t, s.Address, s2.Address)
	assert.Equal(t, s.Version.String(), s2.Version.String())
}

func TestSessionWALAdvertisements(t *testing.T) {
	term := int64(8)
	s := &Session{SessionRaw: SessionRaw{WALReplicas: []*streamingpb.WALAdvertisement{
		{Pchannel: "control", WalReplicaId: 10, WriterTerm: &term},
		{Pchannel: "data", WalReplicaId: 20},
	}}}

	data, err := json.Marshal(s)
	require.NoError(t, err)
	var raw struct {
		WALReplicas []map[string]interface{}
	}
	require.NoError(t, json.Unmarshal(data, &raw))
	require.Len(t, raw.WALReplicas, 2)
	assert.NotContains(t, raw.WALReplicas[1], "writer_term")

	var decoded Session
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Len(t, decoded.WALReplicas, 2)
	assert.Equal(t, term, decoded.WALReplicas[0].GetWriterTerm())
	assert.Equal(t, int64(20), decoded.WALReplicas[1].GetWalReplicaId())
	assert.Nil(t, decoded.WALReplicas[1].WriterTerm)
}

func TestSessionUnmarshal(t *testing.T) {
	t.Run("json failure", func(t *testing.T) {
		s := &Session{}
		err := json.Unmarshal([]byte("garbage"), s)
		assert.Error(t, err)
	})

	t.Run("version error", func(t *testing.T) {
		s := &Session{}
		err := json.Unmarshal([]byte(`{"Version": "a.b.c"}`), s)
		assert.Error(t, err)
	})
}

type SessionWithVersionSuite struct {
	suite.Suite
	tmpDir string

	metaRoot   string
	serverName string
	sessions   []*Session
	client     *clientv3.Client
}

func (suite *SessionWithVersionSuite) SetupSuite() {
	client, _ := kvfactory.GetEtcdAndPath()
	suite.client = client
}

func (suite *SessionWithVersionSuite) SetupTest() {
	ctx := context.Background()
	suite.metaRoot = "sessionWithVersion"
	suite.serverName = "sessionComp"

	s1 := NewSessionWithEtcd(ctx, suite.metaRoot, suite.client, WithResueNodeID(false))
	s1.Version.Major, s1.Version.Minor, s1.Version.Patch = 0, 0, 0
	s1.Init(suite.serverName, "s1", false)
	assert.Panics(suite.T(), func() {
		s1.GetRegisteredRevision()
	})
	s1.Register()
	assert.Greater(suite.T(), s1.GetRegisteredRevision(), int64(0))

	suite.sessions = append(suite.sessions, s1)

	s2 := NewSessionWithEtcd(ctx, suite.metaRoot, suite.client, WithResueNodeID(false))
	s2.Version.Major, s2.Version.Minor, s2.Version.Patch = 2, 1, 0
	s2.Init(suite.serverName, "s2", false)
	s2.Register()

	suite.sessions = append(suite.sessions, s2)

	s3 := NewSessionWithEtcd(ctx, suite.metaRoot, suite.client, WithResueNodeID(false))
	s3.Version.Major, s3.Version.Minor, s3.Version.Patch = 2, 2, 0
	s3.Version.Build = []string{"dev"}
	s3.Init(suite.serverName, "s3", false)
	s3.Register()

	suite.sessions = append(suite.sessions, s3)
}

func (suite *SessionWithVersionSuite) TearDownTest() {
	for _, s := range suite.sessions {
		s.Stop()
	}

	suite.sessions = nil
	client, _ := kvfactory.GetEtcdAndPath()
	_, err := client.Delete(context.Background(), suite.metaRoot, clientv3.WithPrefix())
	suite.Require().NoError(err)
}

func (suite *SessionWithVersionSuite) TestGetSessionsWithRangeVersion() {
	s := NewSessionWithEtcd(context.Background(), suite.metaRoot, suite.client, WithResueNodeID(false))

	suite.Run(">1.0.0", func() {
		r, err := semver.ParseRange(">1.0.0")
		suite.Require().NoError(err)

		result, _, err := s.GetSessionsWithVersionRange(suite.serverName, r)
		suite.Require().NoError(err)
		suite.Equal(2, len(result))
	})

	suite.Run(">2.1.0", func() {
		r, err := semver.ParseRange(">2.1.0")
		suite.Require().NoError(err)

		result, _, err := s.GetSessionsWithVersionRange(suite.serverName, r)
		suite.Require().NoError(err)
		suite.Equal(1, len(result))
	})

	suite.Run(">2.2.0", func() {
		r, err := semver.ParseRange(">2.2.0")
		suite.Require().NoError(err)

		result, _, err := s.GetSessionsWithVersionRange(suite.serverName, r)
		suite.Require().NoError(err)
		suite.Equal(0, len(result))
		suite.T().Log(result)
	})

	suite.Run(">=0.0.0 with garbage", func() {
		ctx := context.Background()
		r, err := semver.ParseRange(">=0.0.0")
		suite.Require().NoError(err)

		suite.client.Put(ctx, path.Join(suite.metaRoot, DefaultServiceRoot, suite.serverName, "garbage"), "garbage")
		suite.client.Put(ctx, path.Join(suite.metaRoot, DefaultServiceRoot, suite.serverName, "garbage_1"), `{"Version": "a.b.c"}`)

		_, _, err = s.GetSessionsWithVersionRange(suite.serverName, r)
		suite.Error(err)
	})
}

func (suite *SessionWithVersionSuite) TestWatchServicesWithVersionRange() {
	s := NewSessionWithEtcd(context.Background(), suite.metaRoot, suite.client, WithResueNodeID(false))

	suite.Run(">1.0.0 <=2.1.0", func() {
		r, err := semver.ParseRange(">1.0.0 <=2.1.0")
		suite.Require().NoError(err)

		_, rev, err := s.GetSessionsWithVersionRange(suite.serverName, r)
		suite.Require().NoError(err)

		watcher := s.WatchServicesWithVersionRange(suite.serverName, r, rev, nil)

		// remove all sessions
		go func() {
			for _, s := range suite.sessions {
				s.Stop()
			}
		}()

		select {
		case evt := <-watcher.EventChannel():
			suite.Equal(suite.sessions[1].ServerID, evt.Session.ServerID)
		case <-time.After(time.Second):
			suite.Fail("no event received, failing")
		}
	})
}

func TestSessionWithVersionRange(t *testing.T) {
	suite.Run(t, new(SessionWithVersionSuite))
}

func TestSessionProcessActiveStandBy(t *testing.T) {
	ctx := context.TODO()
	// initial etcd
	paramtable.Init()
	metaRoot := fmt.Sprintf("%d/%s1", rand.Int(), DefaultServiceRoot)

	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	err := etcdKV.RemoveWithPrefix(ctx, "")
	assert.NoError(t, err)

	defer etcdKV.RemoveWithPrefix(ctx, "")

	var wg sync.WaitGroup
	flag := false

	// register session 1, will be active
	ctx1 := context.Background()
	s1 := NewSessionWithEtcd(ctx1, metaRoot, etcdCli, WithResueNodeID(false))

	s1.Init("inittest", "testAddr", true)
	s1.SetEnableActiveStandBy(true)
	s1.Register()
	assert.Panics(t, func() {
		s1.GetRegisteredRevision()
	})
	wg.Add(1)
	s1.ProcessActiveStandBy(func() error {
		mlog.Debug(context.TODO(), "Session 1 become active")
		wg.Done()
		return nil
	})
	wg.Wait()
	assert.Greater(t, s1.GetRegisteredRevision(), int64(0))
	assert.False(t, s1.isStandby.Load().(bool))

	// register session 2, will be standby
	ctx2 := context.Background()
	s2 := NewSessionWithEtcd(ctx2, metaRoot, etcdCli, WithResueNodeID(false))
	s2.Init("inittest", "testAddr", true)
	s2.SetEnableActiveStandBy(true)
	s2.Register()
	wg.Add(1)
	go s2.ProcessActiveStandBy(func() error {
		mlog.Debug(context.TODO(), "Session 2 become active")
		wg.Done()
		return nil
	})
	assert.True(t, s2.isStandby.Load().(bool))

	// assert.True(t, s2.watchingPrimaryKeyLock)
	// stop session 1, session 2 will take over primary service
	mlog.Debug(context.TODO(), "Stop session 1, session 2 will take over primary service")
	assert.False(t, flag)

	s1.Stop()

	wg.Wait()
	mlog.Debug(context.TODO(), "session s2 wait done")
	assert.False(t, s2.isStandby.Load().(bool))
	s2.Stop()
}

// A transient etcd error (e.g. leader changed) can be reported for a
// registration txn that was applied. The retried registration then finds the
// active key already held by this session's lease and must become active
// instead of waiting for its own key to be deleted.
func TestSessionProcessActiveStandBy_ActiveKeyHeldByOwnLease(t *testing.T) {
	ctx := context.TODO()
	paramtable.Init()
	metaRoot := fmt.Sprintf("%d/%s1", rand.Int(), DefaultServiceRoot)

	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	require.NoError(t, etcdKV.RemoveWithPrefix(ctx, ""))
	defer etcdKV.RemoveWithPrefix(ctx, "")

	s := NewSessionWithEtcd(context.Background(), metaRoot, etcdCli, WithResueNodeID(false))
	s.Init("inittest", "testAddr", true)
	s.SetEnableActiveStandBy(true)
	s.Register()
	defer s.Stop()

	// The state left behind by an applied attempt whose response was lost.
	activeKey := path.Join(metaRoot, DefaultServiceRoot, s.ServerName)
	resp, err := etcdCli.Put(ctx, activeKey, "applied", clientv3.WithLease(*s.LeaseID))
	require.NoError(t, err)

	activated := make(chan struct{})
	go s.ProcessActiveStandBy(func() error {
		close(activated)
		return nil
	})
	select {
	case <-activated:
	case <-time.After(10 * time.Second):
		t.Fatal("session waits for its own active key instead of becoming active")
	}
	assert.False(t, s.isStandby.Load().(bool))
	assert.Equal(t, resp.Header.GetRevision(), s.GetRegisteredRevision())
}

func TestSessionEventType_String(t *testing.T) {
	tests := []struct {
		name string
		t    SessionEventType
		want string
	}{
		{t: SessionNoneEvent, want: ""},
		{t: SessionAddEvent, want: "SessionAddEvent"},
		{t: SessionDelEvent, want: "SessionDelEvent"},
		{t: SessionUpdateEvent, want: "SessionUpdateEvent"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equalf(t, tt.want, tt.t.String(), "String()")
		})
	}
}

func TestServerInfoOp(t *testing.T) {
	t.Run("test with specified pid", func(t *testing.T) {
		pid := 9999999
		serverID := int64(999)

		filePath := GetServerInfoFilePath(pid)
		defer os.RemoveAll(filePath)

		saveServerInfoInternal(typeutil.QueryCoordRole, serverID, pid)
		saveServerInfoInternal(typeutil.DataCoordRole, serverID, pid)
		saveServerInfoInternal(typeutil.ProxyRole, serverID, pid)

		sessions := GetSessions(pid)
		assert.Equal(t, 3, len(sessions))
		assert.ElementsMatch(t, sessions, []string{
			"querycoord-999",
			"datacoord-999",
			"proxy-999",
		})

		RemoveServerInfoFile(pid)
		sessions = GetSessions(pid)
		assert.Equal(t, 0, len(sessions))
	})

	t.Run("test with os pid", func(t *testing.T) {
		serverID := int64(9999)
		filePath := GetServerInfoFilePath(os.Getpid())
		defer os.RemoveAll(filePath)

		SaveServerInfo(typeutil.QueryCoordRole, serverID)
		sessions := GetSessions(os.Getpid())
		assert.Equal(t, 1, len(sessions))
	})
}

func TestSession_apply(t *testing.T) {
	session := &Session{}
	opts := []SessionOption{WithTTL(100), WithRetryTimes(200)}
	session.apply(opts...)
	assert.Equal(t, int64(100), session.sessionTTL)
	assert.Equal(t, int64(200), session.sessionRetryTimes)
}

func TestIntegrationMode(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	params := paramtable.Get()
	params.Save(params.IntegrationTestCfg.IntegrationMode.Key, "true")

	endpoints := params.EtcdCfg.Endpoints.GetValue()
	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)

	etcdEndpoints := strings.Split(endpoints, ",")
	etcdCli, err := etcd.GetRemoteEtcdClient(etcdEndpoints)
	require.NoError(t, err)
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	err = etcdKV.RemoveWithPrefix(ctx, "")
	assert.NoError(t, err)

	s1 := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	assert.Equal(t, false, s1.reuseNodeID)
	s2 := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	assert.Equal(t, false, s2.reuseNodeID)
	s1.Init("inittest1", "testAddr1", false)
	s1.Init("inittest2", "testAddr2", false)
	assert.NotEqual(t, s1.ServerID, s2.ServerID)
}

type SessionSuite struct {
	suite.Suite
	tmpDir string

	metaRoot   string
	serverName string
	client     *clientv3.Client
}

func (s *SessionSuite) SetupSuite() {
	paramtable.Init()
}

func (s *SessionSuite) TearDownSuite() {
}

func (s *SessionSuite) SetupTest() {
	s.client, _ = kvfactory.GetEtcdAndPath()
	s.metaRoot = fmt.Sprintf("milvus-ut/session-%s/", funcutil.GenRandomStr())
}

func (s *SessionSuite) TearDownTest() {
	_, err := s.client.Delete(context.Background(), s.metaRoot, clientv3.WithPrefix())
	s.Require().NoError(err)
}

func (s *SessionSuite) TestDisconnected() {
	st := &Session{}
	st.SetDisconnected(true)
	sf := &Session{}
	sf.SetDisconnected(false)

	cases := []struct {
		tag    string
		input  *Session
		expect bool
	}{
		{"not_set", &Session{}, false},
		{"set_true", st, true},
		{"set_false", sf, false},
	}

	for _, c := range cases {
		s.Run(c.tag, func() {
			s.Equal(c.expect, c.input.Disconnected())
		})
	}
}

func (s *SessionSuite) TestWALRegistration() {
	t := s.T()
	ctx := t.Context()
	session := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init(typeutil.StreamingNodeRole, "localhost", false)
	session.Register()
	defer session.Stop()
	key := session.getCompleteKey()
	read := func() (SessionRaw, int64) {
		r, err := s.client.Get(ctx, key)
		require.NoError(t, err)
		require.Len(t, r.Kvs, 1)
		require.EqualValues(t, *session.LeaseID, r.Kvs[0].Lease)
		var stored SessionRaw
		require.NoError(t, json.Unmarshal(r.Kvs[0].Value, &stored))
		return stored, r.Kvs[0].ModRevision
	}

	results := make(chan error, 2)
	for _, name := range []string{"a", "b"} {
		go func() {
			results <- session.SetWALAdvertisement(ctx, name, &streamingpb.WALAdvertisement{Pchannel: name, WalReplicaId: 42})
		}()
	}
	require.NoError(t, <-results)
	require.NoError(t, <-results)
	stored, _ := read()
	require.Len(t, stored.WALReplicas, 2)
	term := int64(8)
	writer := &streamingpb.WALAdvertisement{Pchannel: "a", WalReplicaId: 42, WriterTerm: &term}
	require.NoError(t, session.SetWALAdvertisement(ctx, "a", writer))
	_, rev := read()
	require.NoError(t, session.SetWALAdvertisement(ctx, "a", writer))
	require.NoError(t, session.SetWALAdvertisement(ctx, "absent", nil))
	_, after := read()
	require.Equal(t, rev, after)
	require.NoError(t, session.SetWALAdvertisement(ctx, "b", nil))
	stored, _ = read()
	require.Len(t, stored.WALReplicas, 1)
	require.Equal(t, term, stored.WALReplicas[0].GetWriterTerm())
	require.Error(t, session.SetWALAdvertisement(ctx, "wrong", writer))
	require.NoError(t, session.GoingStop())
	require.NoError(t, session.GoingStop())
	require.NoError(t, session.SetWALAdvertisement(ctx, "a", nil))
	stored, _ = read()
	require.True(t, stored.Stopping)
	_, err := s.client.Delete(ctx, key)
	require.NoError(t, err)
	require.Error(t, session.SetWALAdvertisement(ctx, "a", writer))
	r, err := s.client.Get(ctx, key)
	require.NoError(t, err)
	require.Empty(t, r.Kvs)
}

func (s *SessionSuite) TestGoingStop() {
	ctx := context.Background()
	sdisconnect := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	sdisconnect.SetDisconnected(true)

	sess := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	sess.Init("test", "normal", false)
	sess.Register()

	cases := []struct {
		tag         string
		input       *Session
		expectError bool
	}{
		{"nil", nil, true},
		{"not_inited", &Session{}, true},
		{"disconnected", sdisconnect, true},
		{"normal", sess, false},
	}

	for _, c := range cases {
		s.Run(c.tag, func() {
			err := c.input.GoingStop()
			if c.expectError {
				s.Error(err)
			} else {
				s.NoError(err)
			}
		})
	}
}

func (s *SessionSuite) TestKeepAliveRetryActiveCancel() {
	ctx := context.Background()
	session := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init("test", "normal", false)

	// Register
	err := session.registerService()
	s.Require().NoError(err)
	session.startKeepAliveLoop()
	session.Stop()

	// wait workers exit
	session.wg.Wait()
}

func (s *SessionSuite) TestKeepAliveRetryChannelClose() {
	ctx := context.Background()
	session := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init("test", "normal", false)

	// Register
	err := session.registerService()
	if err != nil {
		panic(err)
	}
	closeChan := make(chan *clientv3.LeaseKeepAliveResponse)
	session.startKeepAliveLoop()
	// close channel, should retry connect
	close(closeChan)

	// sleep a while wait goroutine process
	time.Sleep(time.Millisecond * 100)
	// expected Disconnected = false, means session is not closed
	assert.Equal(s.T(), false, session.Disconnected())
	time.Sleep(time.Second * 1)
	// expected Disconnected = false, means session is not closed, keepalive keeps working
	assert.Equal(s.T(), false, session.Disconnected())
}

func (s *SessionSuite) TestGetSessions() {
	os.Setenv("MILVUS_SERVER_LABEL_key1", "value1")
	os.Setenv("MILVUS_SERVER_LABEL_key2", "value2")
	os.Setenv("MILVUS_SERVER_LABEL_key3", "value3")
	os.Setenv("MILVUS_SERVER_LABEL_qn_key3", "value33")
	os.Setenv("MILVUS_SERVER_LABEL_sn_key3", "value33")
	os.Setenv("key4", "value4")
	os.Setenv("MILVUS_SERVER_LABEL_", "value5")
	os.Setenv("MILVUS_SERVER_LABEL_qn", "value6")

	defer os.Unsetenv("MILVUS_SERVER_LABEL_key1")
	defer os.Unsetenv("MILVUS_SERVER_LABEL_key2")
	defer os.Unsetenv("MILVUS_SERVER_LABEL_qn_key3")
	defer os.Unsetenv("MILVUS_SERVER_LABEL_sn_key3")
	defer os.Unsetenv("key4")

	roles := []string{typeutil.QueryNodeRole, typeutil.MixCoordRole, typeutil.StreamingNodeRole, typeutil.ProxyRole}

	for _, role := range roles {
		ret := getServerLabelsFromEnv(role)
		switch role {
		case typeutil.QueryNodeRole, typeutil.StreamingNodeRole:
			assert.Equal(s.T(), 3, len(ret))
			assert.Equal(s.T(), "value1", ret["key1"])
			assert.Equal(s.T(), "value2", ret["key2"])
			assert.Equal(s.T(), "value33", ret["key3"], "role: %s", role)
		default:
			assert.Equal(s.T(), 3, len(ret))
			assert.Equal(s.T(), "value1", ret["key1"])
			assert.Equal(s.T(), "value2", ret["key2"])
			assert.Equal(s.T(), "value3", ret["key3"])
		}
	}
}

func (s *SessionSuite) TestVersionKey() {
	ctx := context.Background()
	session := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init(typeutil.MixCoordRole, "normal", false)

	session.Register()

	resp, err := s.client.Get(ctx, session.versionKey)
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	s.Equal(common.Version.String(), string(resp.Kvs[0].Value))

	common.Version = semver.MustParse("2.5.6")

	session2 := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session2.Init(typeutil.MixCoordRole, "normal", false)
	err = session2.Register()
	s.ErrorIs(err, errSessionVersionCheckFailure)
	s.False(session2.Registered())
	s.Nil(session2.LeaseID)

	session.Stop()

	common.Version = semver.MustParse("3.0.0-beta")
	session = NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init(typeutil.MixCoordRole, "normal", false)
	session.Register()

	resp, err = s.client.Get(ctx, session.versionKey)
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	s.Equal(common.Version.String(), string(resp.Kvs[0].Value))

	session.Stop()

	common.Version = semver.MustParse("3.1.0")
	session = NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init(typeutil.MixCoordRole, "normal", false)
	session.Register()

	resp, err = s.client.Get(ctx, session.versionKey)
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	s.Equal(common.Version.String(), string(resp.Kvs[0].Value))
	session.Stop()

	common.Version = semver.MustParse("4.0.0")
	session = NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init(typeutil.MixCoordRole, "normal", false)
	session.Register()

	resp, err = s.client.Get(ctx, session.versionKey)
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	s.Equal(common.Version.String(), string(resp.Kvs[0].Value))
}

func (s *SessionSuite) TestSessionLifetime() {
	ctx := context.Background()
	session := NewSessionWithEtcd(ctx, s.metaRoot, s.client)
	session.Init("test", "normal", false)
	session.Register()

	resp, err := s.client.Get(ctx, session.getCompleteKey())
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	str, err := json.Marshal(session.SessionRaw)
	s.Require().NoError(err)
	s.Equal(string(resp.Kvs[0].Value), string(str))

	ttlResp, err := s.client.TimeToLive(ctx, *session.LeaseID)
	s.Require().NoError(err)
	s.Greater(ttlResp.TTL, int64(0))

	session.GoingStop()
	resp, err = s.client.Get(ctx, session.getCompleteKey())
	s.Require().True(session.Stopping)
	s.Require().NoError(err)
	s.Equal(1, len(resp.Kvs))
	str, err = json.Marshal(session.SessionRaw)
	s.Require().NoError(err)
	s.Equal(string(resp.Kvs[0].Value), string(str))

	session.Stop()
	session.wg.Wait()

	resp, err = s.client.Get(ctx, session.getCompleteKey())
	s.Require().NoError(err)
	s.Equal(0, len(resp.Kvs))

	ttlResp, err = s.client.TimeToLive(ctx, *session.LeaseID)
	s.Require().NoError(err)
	s.Equal(int64(-1), ttlResp.TTL)
}

func TestSessionSuite(t *testing.T) {
	suite.Run(t, new(SessionSuite))
}

func TestForceKill(t *testing.T) {
	if os.Getenv("TEST_EXIT") == "1" {
		testForceKill("testForceKill")
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=TestForceKill") /* #nosec G204 */ //nolint:gosec // os.Args[0] is the test binary, not user input
	cmd.Env = append(os.Environ(), "TEST_EXIT=1")

	err := cmd.Run()

	// 子进程退出码
	if e, ok := err.(*exec.ExitError); ok {
		if e.ExitCode() != ExitCodeEtcd {
			t.Fatalf("expected exit %d, got %d", ExitCodeEtcd, e.ExitCode())
		}
	} else {
		t.Fatalf("unexpected error: %#v", err)
	}
}

func testForceKill(serverName string) {
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	session := NewSessionWithEtcd(context.Background(), "test", etcdCli)
	session.Init(serverName, "normal", false)
	session.Register()

	// trigger a force kill
	etcdCli.Revoke(context.Background(), *session.LeaseID)

	// The force kill is asynchronous: the keepalive loop must observe the lost
	// lease and call os.Exit(ExitCodeEtcd). Block long enough for that to fire,
	// otherwise this function returns and the subprocess exits 0, racing (and
	// usually beating) the force kill. The sleep is only paid in full on a
	// regression; on success os.Exit terminates the process well before it ends.
	time.Sleep(30 * time.Second)
}

func TestGetResourceGroupName(t *testing.T) {
	t.Run("nil server labels returns empty", func(t *testing.T) {
		s := &SessionRaw{ServerLabels: nil}
		assert.Equal(t, "", s.GetResourceGroupName())
	})

	t.Run("empty server labels returns empty", func(t *testing.T) {
		s := &SessionRaw{ServerLabels: map[string]string{}}
		assert.Equal(t, "", s.GetResourceGroupName())
	})

	t.Run("missing resource group label returns empty", func(t *testing.T) {
		s := &SessionRaw{ServerLabels: map[string]string{"OTHER_LABEL": "value"}}
		assert.Equal(t, "", s.GetResourceGroupName())
	})

	t.Run("valid resource group label returns value", func(t *testing.T) {
		s := &SessionRaw{ServerLabels: map[string]string{LabelResourceGroup: "my_rg"}}
		assert.Equal(t, "my_rg", s.GetResourceGroupName())
	})
}

func TestLiveSessionsFollowKeepAliveLoop(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	defer etcdKV.RemoveWithPrefix(ctx, "")

	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	s.Init("livetest", "testAddr", false)
	s.Register()
	_, live := liveSessions.Load(s)
	require.True(t, live)

	s.Stop()
	_, live = liveSessions.Load(s)
	require.False(t, live)
}

type blockingGrantLease struct {
	clientv3.Lease
	entered chan struct{}
	once    sync.Once
}

func (l *blockingGrantLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	l.once.Do(func() { close(l.entered) })
	<-ctx.Done()
	return nil, ctx.Err()
}

type failingOnceLease struct {
	clientv3.Lease
	cancel func()
	once   sync.Once
}

func (l *failingOnceLease) Grant(ctx context.Context, ttl int64) (*clientv3.LeaseGrantResponse, error) {
	l.once.Do(func() {
		if l.cancel != nil {
			l.cancel()
		}
	})
	return nil, v3rpc.ErrTimeout
}

type blockingTxn struct {
	clientv3.Txn
	entered chan struct{}
	once    *sync.Once
	ctx     context.Context
}

func (t *blockingTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	t.Txn = t.Txn.If(cs...)
	return t
}

func (t *blockingTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	t.Txn = t.Txn.Then(ops...)
	return t
}

func (t *blockingTxn) Commit() (*clientv3.TxnResponse, error) {
	t.once.Do(func() { close(t.entered) })
	<-t.ctx.Done()
	return nil, t.ctx.Err()
}

type blockingTxnKV struct {
	clientv3.KV
	entered chan struct{}
	once    sync.Once
	enabled atomic.Bool
	cancel  func()
	err     error
}

func (k *blockingTxnKV) Txn(ctx context.Context) clientv3.Txn {
	if !k.enabled.Load() {
		return k.KV.Txn(ctx)
	}
	if k.err != nil {
		return &failingOnceTxn{
			Txn:    k.KV.Txn(ctx),
			once:   &k.once,
			cancel: k.cancel,
			err:    k.err,
		}
	}
	return &blockingTxn{
		Txn:     k.KV.Txn(ctx),
		entered: k.entered,
		once:    &k.once,
		ctx:     ctx,
	}
}

type failingOnceTxn struct {
	clientv3.Txn
	once   *sync.Once
	cancel func()
	err    error
}

func (t *failingOnceTxn) If(cs ...clientv3.Cmp) clientv3.Txn {
	t.Txn = t.Txn.If(cs...)
	return t
}

func (t *failingOnceTxn) Then(ops ...clientv3.Op) clientv3.Txn {
	t.Txn = t.Txn.Then(ops...)
	return t
}

func (t *failingOnceTxn) Commit() (*clientv3.TxnResponse, error) {
	t.once.Do(func() {
		if t.cancel != nil {
			t.cancel()
		}
	})
	return nil, t.err
}

func TestRegisterCancellationAndCleanup(t *testing.T) {
	paramtable.Init()
	etcdCli, _ := kvfactory.GetEtcdAndPath()

	t.Run("cancel before Grant", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		s := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
		s.Init(typeutil.StreamingNodeRole, "127.0.0.1:0", false)
		cancel()

		err := s.Register()
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, s.Registered())
		assert.Nil(t, s.LeaseID)
		_, live := liveSessions.Load(s)
		assert.False(t, live)
	})

	t.Run("cancel during Grant", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		entered := make(chan struct{})
		wrappedCli, cliErr := clientv3.New(clientv3.Config{Endpoints: etcdCli.Endpoints()})
		require.NoError(t, cliErr)
		defer wrappedCli.Close()
		wrappedCli.Lease = &blockingGrantLease{Lease: wrappedCli.Lease, entered: entered}

		s := NewSessionWithEtcd(ctx, metaRoot, wrappedCli, WithResueNodeID(false))
		s.Init(typeutil.StreamingNodeRole, "127.0.0.1:0", false)

		errCh := make(chan error, 1)
		go func() {
			errCh <- s.Register()
		}()

		<-entered
		cancel()

		err := <-errCh
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, s.Registered())
		assert.Nil(t, s.LeaseID)
		_, live := liveSessions.Load(s)
		assert.False(t, live)
	})

	t.Run("cancel after Grant before Txn completion revokes lease", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		entered := make(chan struct{})
		wrappedCli, cliErr := clientv3.New(clientv3.Config{Endpoints: etcdCli.Endpoints()})
		require.NoError(t, cliErr)
		defer wrappedCli.Close()
		kv := &blockingTxnKV{KV: wrappedCli.KV, entered: entered}
		wrappedCli.KV = kv

		s := NewSessionWithEtcd(ctx, metaRoot, wrappedCli, WithResueNodeID(false))
		s.Init(typeutil.StreamingNodeRole, "127.0.0.1:0", false)
		kv.enabled.Store(true)

		errCh := make(chan error, 1)
		go func() {
			errCh <- s.Register()
		}()

		<-entered
		require.NotNil(t, s.LeaseID)
		grantedLeaseID := *s.LeaseID
		cancel()

		err := <-errCh
		require.ErrorIs(t, err, context.Canceled)
		assert.False(t, s.Registered())
		assert.Nil(t, s.LeaseID)
		_, live := liveSessions.Load(s)
		assert.False(t, live)

		ttlResp, ttlErr := etcdCli.TimeToLive(context.Background(), grantedLeaseID)
		require.NoError(t, ttlErr)
		assert.Equal(t, int64(-1), ttlResp.TTL)

		resp, getErr := etcdCli.Get(context.Background(), s.getCompleteKey())
		require.NoError(t, getErr)
		assert.Empty(t, resp.Kvs)
	})

	t.Run("non-cancellation error returns error and revokes lease", func(t *testing.T) {
		ctx := context.Background()
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(ctx, "")

		s1 := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
		s1.Init(typeutil.MixCoordRole, "addr-1", true)
		require.NoError(t, s1.Register())
		defer s1.Stop()

		s2 := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false), WithRetryTimes(1))
		s2.Init(typeutil.MixCoordRole, "addr-2", true)
		err := s2.Register()
		require.Error(t, err)
		assert.False(t, errors.Is(err, context.Canceled))
		assert.False(t, s2.Registered())
		assert.Nil(t, s2.LeaseID)
		_, live := liveSessions.Load(s2)
		assert.False(t, live)
	})

	t.Run("cancel during retry backoff returns context.Canceled and etcd error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		wrappedCli, cliErr := clientv3.New(clientv3.Config{Endpoints: etcdCli.Endpoints()})
		require.NoError(t, cliErr)
		defer wrappedCli.Close()
		wrappedCli.Lease = &failingOnceLease{Lease: wrappedCli.Lease, cancel: cancel}

		s := NewSessionWithEtcd(ctx, metaRoot, wrappedCli, WithResueNodeID(false), WithRetryTimes(5))
		require.NoError(t, s.Init(typeutil.StreamingNodeRole, "127.0.0.1:0", false))

		err := s.Register()
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, v3rpc.ErrTimeout)
		assert.False(t, s.Registered())
		assert.Nil(t, s.LeaseID)
		_, live := liveSessions.Load(s)
		assert.False(t, live)
	})
}

func TestInitCancellationReturnsErrorWithoutPanic(t *testing.T) {
	paramtable.Init()
	etcdCli, _ := kvfactory.GetEtcdAndPath()

	t.Run("cancel during Txn", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		entered := make(chan struct{})
		wrappedCli, cliErr := clientv3.New(clientv3.Config{Endpoints: etcdCli.Endpoints()})
		require.NoError(t, cliErr)
		defer wrappedCli.Close()
		kv := &blockingTxnKV{KV: wrappedCli.KV, entered: entered}
		kv.enabled.Store(true)
		wrappedCli.KV = kv

		s := NewSessionWithEtcd(ctx, metaRoot, wrappedCli, WithResueNodeID(false))
		errCh := make(chan error, 1)
		go func() {
			errCh <- s.Init(typeutil.QueryNodeRole, "127.0.0.1:0", false)
		}()

		<-entered
		cancel()

		err := <-errCh
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("cancel during retry backoff returns context.Canceled and etcd error", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
		defer etcdkv.NewEtcdKV(etcdCli, metaRoot).RemoveWithPrefix(context.Background(), "")

		wrappedCli, cliErr := clientv3.New(clientv3.Config{Endpoints: etcdCli.Endpoints()})
		require.NoError(t, cliErr)
		defer wrappedCli.Close()
		kv := &blockingTxnKV{KV: wrappedCli.KV, cancel: cancel, err: v3rpc.ErrTimeout}
		kv.enabled.Store(true)
		wrappedCli.KV = kv

		s := NewSessionWithEtcd(ctx, metaRoot, wrappedCli, WithResueNodeID(false), WithRetryTimes(5))
		err := s.Init(typeutil.QueryNodeRole, "127.0.0.1:0", false)
		require.ErrorIs(t, err, context.Canceled)
		require.ErrorIs(t, err, v3rpc.ErrTimeout)
	})
}

func TestRevokeLeasesBeforeExit(t *testing.T) {
	ctx := context.Background()
	paramtable.Init()
	metaRoot := fmt.Sprintf("%d/%s", rand.Int(), DefaultServiceRoot)
	etcdCli, _ := kvfactory.GetEtcdAndPath()
	etcdKV := etcdkv.NewEtcdKV(etcdCli, metaRoot)
	defer etcdKV.RemoveWithPrefix(ctx, "")

	// Revoking the lease of a session with a running keepalive loop exits the
	// process through checkKeepaliveTTL. Other tests leave such sessions behind,
	// so track only a session registered without a loop.
	liveSessions.Clear()
	s := NewSessionWithEtcd(ctx, metaRoot, etcdCli)
	s.Init("revoketest", "testAddr", false)
	require.NoError(t, s.registerService())
	liveSessions.Store(s, struct{}{})
	defer liveSessions.Delete(s)
	sessions, _, err := s.GetSessions(ctx, "revoketest")
	require.NoError(t, err)
	require.Len(t, sessions, 1)

	RevokeLeasesBeforeExit(time.Second)

	// The session key goes with its lease at once, not after the TTL.
	sessions, _, err = s.GetSessions(ctx, "revoketest")
	require.NoError(t, err)
	require.Empty(t, sessions)
	ttl, err := etcdCli.TimeToLive(ctx, *s.LeaseID)
	require.NoError(t, err)
	require.EqualValues(t, -1, ttl.TTL)
}

func TestSession_TryGetRegisteredRevision(t *testing.T) {
	var nilSession *Session
	rev, ok := nilSession.TryGetRegisteredRevision()
	require.False(t, ok)
	require.Zero(t, rev)

	s := &Session{}
	s.registeredRevision.Store(-1)
	rev, ok = s.TryGetRegisteredRevision()
	require.False(t, ok)
	require.Zero(t, rev)

	s.registeredRevision.Store(42)
	rev, ok = s.TryGetRegisteredRevision()
	require.True(t, ok)
	require.EqualValues(t, 42, rev)
}

func TestSession_LookupActiveCoordEpochAndCapabilityLabel(t *testing.T) {
	ctx := context.Background()
	_, _, _, err := LookupActiveCoordEpoch(ctx, nil, "root")
	require.Error(t, err)
	var nilSession *Session
	_, _, _, err = nilSession.LookupActiveCoordEpoch(ctx)
	require.Error(t, err)

	etcdCli, err := etcd.GetEtcdClient(
		paramtable.Get().EtcdCfg.UseEmbedEtcd.GetAsBool(),
		paramtable.Get().EtcdCfg.EtcdUseSSL.GetAsBool(),
		paramtable.Get().EtcdCfg.Endpoints.GetAsStrings(),
		paramtable.Get().EtcdCfg.EtcdTLSCert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSKey.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSCACert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSMinVersion.GetValue(),
	)
	require.NoError(t, err)
	defer etcdCli.Close()

	metaRoot := fmt.Sprintf("test-coord-epoch-%d", time.Now().UnixNano())
	defer etcdCli.Delete(ctx, metaRoot, clientv3.WithPrefix())

	// No active MixCoord yet: returns snapshot Header.Revision > 0 with hasOwner=false.
	epoch, supportsEpoch, hasOwner, err := LookupActiveCoordEpoch(ctx, etcdCli, metaRoot)
	require.NoError(t, err)
	require.Greater(t, epoch, uint64(0))
	require.False(t, supportsEpoch)
	require.False(t, hasOwner)

	// Upgraded MixCoord A sets LabelQueryViewSyncEpoch before Register + ProcessActiveStandBy.
	upgraded := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, upgraded.Init(typeutil.MixCoordRole, "127.0.0.1:19530", true))
	upgraded.SetServerLabel(LabelQueryViewSyncEpoch, "1")
	upgraded.SetEnableActiveStandBy(true)
	require.NoError(t, upgraded.Register())
	require.NoError(t, upgraded.ProcessActiveStandBy(nil))

	epochA, supportsA, hasOwnerA, err := upgraded.LookupActiveCoordEpoch(ctx)
	require.NoError(t, err)
	require.EqualValues(t, upgraded.GetRegisteredRevision(), epochA)
	require.True(t, supportsA, "ProcessActiveStandBy must preserve ServerLabels capability marker")
	require.True(t, hasOwnerA)

	// Upgraded MixCoord A exits; empty lookup advances revision > epochA with hasOwner=false.
	upgraded.Stop()
	emptyRev, emptySup, emptyOwner, err := LookupActiveCoordEpoch(ctx, etcdCli, metaRoot)
	require.NoError(t, err)
	require.Greater(t, emptyRev, epochA)
	require.False(t, emptySup)
	require.False(t, emptyOwner)

	// Legacy MixCoord B (without capability label) takes over.
	legacy := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, legacy.Init(typeutil.MixCoordRole, "127.0.0.1:19531", true))
	legacy.SetEnableActiveStandBy(true)
	require.NoError(t, legacy.Register())
	require.NoError(t, legacy.ProcessActiveStandBy(nil))
	defer legacy.Stop()

	epochB, supportsB, hasOwnerB, err := LookupActiveCoordEpoch(ctx, etcdCli, metaRoot)
	require.NoError(t, err)
	require.Greater(t, epochB, emptyRev)
	require.False(t, supportsB)
	require.True(t, hasOwnerB)
}

type oneShotCompactedWatcher struct {
	clientv3.Watcher
	once       sync.Once
	watchReady chan struct{}
	triggerErr chan int64
}

func (w *oneShotCompactedWatcher) Watch(ctx context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	var injected clientv3.WatchChan
	w.once.Do(func() {
		ch := make(chan clientv3.WatchResponse, 1)
		close(w.watchReady)
		go func() {
			defer close(ch)
			select {
			case rev := <-w.triggerErr:
				ch <- clientv3.WatchResponse{Canceled: true, CompactRevision: rev}
			case <-ctx.Done():
			}
		}()
		injected = ch
	})
	if injected != nil {
		return injected
	}
	return w.Watcher.Watch(ctx, key, opts...)
}

func TestSession_WatchActiveCoordEpoch(t *testing.T) {
	ctx := context.Background()
	etcdCli, err := etcd.GetEtcdClient(
		paramtable.Get().EtcdCfg.UseEmbedEtcd.GetAsBool(),
		paramtable.Get().EtcdCfg.EtcdUseSSL.GetAsBool(),
		paramtable.Get().EtcdCfg.Endpoints.GetAsStrings(),
		paramtable.Get().EtcdCfg.EtcdTLSCert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSKey.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSCACert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSMinVersion.GetValue(),
	)
	require.NoError(t, err)
	defer etcdCli.Close()

	metaRoot := fmt.Sprintf("test-watch-coord-epoch-%d", time.Now().UnixNano())
	defer etcdCli.Delete(ctx, metaRoot, clientv3.WithPrefix())

	type observed struct {
		epoch    uint64
		supports bool
		hasOwner bool
	}
	events := make(chan observed, 16)
	watchCtx, cancelWatch := context.WithCancel(ctx)
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		WatchActiveCoordEpoch(watchCtx, etcdCli, metaRoot, func(epoch uint64, supports bool, hasOwner bool) {
			events <- observed{epoch: epoch, supports: supports, hasOwner: hasOwner}
		})
	}()

	waitEvent := func(wantSupports bool, wantOwner bool, minEpoch uint64) observed {
		t.Helper()
		deadline := time.After(5 * time.Second)
		for {
			select {
			case ev := <-events:
				if ev.epoch > minEpoch && ev.supports == wantSupports && ev.hasOwner == wantOwner {
					return ev
				}
			case <-deadline:
				t.Fatalf("timed out waiting for watch event supports=%v hasOwner=%v > %d", wantSupports, wantOwner, minEpoch)
			}
		}
	}

	// 0. Initial empty Get ALWAYS publishes the snapshot revision with hasOwner=false.
	evInit := waitEvent(false, false, 0)
	require.Greater(t, evInit.epoch, uint64(0))

	// 1. Upgraded MixCoord A activates.
	sA := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, sA.Init(typeutil.MixCoordRole, "127.0.0.1:19540", true))
	sA.SetServerLabel(LabelQueryViewSyncEpoch, "1")
	sA.SetEnableActiveStandBy(true)
	require.NoError(t, sA.Register())
	require.NoError(t, sA.ProcessActiveStandBy(nil))
	evA := waitEvent(true, true, evInit.epoch)
	require.EqualValues(t, sA.GetRegisteredRevision(), evA.epoch)

	// 2. A exits (DELETE advances floor immediately with hasOwner=false) -> Legacy MixCoord B activates.
	sA.Stop()
	evDelA := waitEvent(false, false, evA.epoch)
	require.Greater(t, evDelA.epoch, evA.epoch)

	sB := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, sB.Init(typeutil.MixCoordRole, "127.0.0.1:19541", true))
	sB.SetEnableActiveStandBy(true)
	require.NoError(t, sB.Register())
	require.NoError(t, sB.ProcessActiveStandBy(nil))
	evB := waitEvent(false, true, evDelA.epoch)
	require.EqualValues(t, sB.GetRegisteredRevision(), evB.epoch)

	// 3. B exits (DELETE advances floor immediately with hasOwner=false) -> Upgraded MixCoord C activates.
	sB.Stop()
	evDelB := waitEvent(false, false, evB.epoch)
	require.Greater(t, evDelB.epoch, evB.epoch)

	// 3b. Delayed initial Get started AFTER B registered and exited MUST still emit
	// empty snapshot rev >= evDelB.epoch with hasOwner=false (no hadActive gating).
	delayedEvents := make(chan observed, 4)
	delayedCtx, cancelDelayed := context.WithCancel(ctx)
	delayedDone := make(chan struct{})
	go func() {
		defer close(delayedDone)
		WatchActiveCoordEpoch(delayedCtx, etcdCli, metaRoot, func(epoch uint64, supports bool, hasOwner bool) {
			delayedEvents <- observed{epoch: epoch, supports: supports, hasOwner: hasOwner}
		})
	}()
	select {
	case ev := <-delayedEvents:
		require.GreaterOrEqual(t, ev.epoch, evDelB.epoch)
		require.False(t, ev.supports)
		require.False(t, ev.hasOwner)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for delayed empty initial Get event")
	}
	cancelDelayed()
	<-delayedDone

	// 3c. Post-compaction empty snapshot recovery: a previously empty watch that misses
	// a full PUT+DELETE cycle during compaction/disconnect MUST re-Get and emit the new
	// empty snapshot revision (> deleted epoch) with hasOwner=false.
	compactRoot := fmt.Sprintf("test-watch-compact-%d", time.Now().UnixNano())
	defer etcdCli.Delete(ctx, compactRoot, clientv3.WithPrefix())
	compactCli, err := etcd.GetEtcdClient(
		paramtable.Get().EtcdCfg.UseEmbedEtcd.GetAsBool(),
		paramtable.Get().EtcdCfg.EtcdUseSSL.GetAsBool(),
		paramtable.Get().EtcdCfg.Endpoints.GetAsStrings(),
		paramtable.Get().EtcdCfg.EtcdTLSCert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSKey.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSCACert.GetValue(),
		paramtable.Get().EtcdCfg.EtcdTLSMinVersion.GetValue(),
	)
	require.NoError(t, err)
	origWatcher := compactCli.Watcher
	compWatcher := &oneShotCompactedWatcher{
		Watcher:    origWatcher,
		watchReady: make(chan struct{}),
		triggerErr: make(chan int64, 1),
	}
	compactCli.Watcher = compWatcher
	defer func() {
		compactCli.Watcher = origWatcher
		compactCli.Close()
	}()
	compactEvents := make(chan observed, 8)
	compactCtx, cancelCompact := context.WithCancel(ctx)
	compactDone := make(chan struct{})
	go func() {
		defer close(compactDone)
		WatchActiveCoordEpoch(compactCtx, compactCli, compactRoot, func(epoch uint64, supports bool, hasOwner bool) {
			compactEvents <- observed{epoch: epoch, supports: supports, hasOwner: hasOwner}
		})
	}()
	// Wait for initial empty Get and injected watch stream start.
	evCompInit := <-compactEvents
	require.False(t, evCompInit.hasOwner)
	<-compWatcher.watchReady

	// Run a full legacy PUT + DELETE cycle while the watch misses both events.
	sMissed := NewSessionWithEtcd(ctx, compactRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, sMissed.Init(typeutil.MixCoordRole, "127.0.0.1:19543", true))
	sMissed.SetEnableActiveStandBy(true)
	require.NoError(t, sMissed.Register())
	require.NoError(t, sMissed.ProcessActiveStandBy(nil))
	missedEpoch := uint64(sMissed.GetRegisteredRevision())
	sMissed.Stop()

	// Trigger compaction error so WatchActiveCoordEpoch breaks, backs off, and re-runs Get on empty etcd.
	compWatcher.triggerErr <- int64(missedEpoch + 1)
	select {
	case ev := <-compactEvents:
		require.Greater(t, ev.epoch, missedEpoch)
		require.False(t, ev.supports)
		require.False(t, ev.hasOwner)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for post-compaction empty Get event")
	}
	cancelCompact()
	<-compactDone

	sC := NewSessionWithEtcd(ctx, metaRoot, etcdCli, WithResueNodeID(false))
	require.NoError(t, sC.Init(typeutil.MixCoordRole, "127.0.0.1:19542", true))
	sC.SetServerLabel(LabelQueryViewSyncEpoch, "1")
	sC.SetEnableActiveStandBy(true)
	require.NoError(t, sC.Register())
	require.NoError(t, sC.ProcessActiveStandBy(nil))
	defer sC.Stop()
	evC := waitEvent(true, true, evDelB.epoch)
	require.EqualValues(t, sC.GetRegisteredRevision(), evC.epoch)

	// 4. Starting a Session.WatchActiveCoordEpoch watcher while C is already active
	// immediately observes C via initial Get.
	initEvents := make(chan observed, 2)
	initCtx, cancelInit := context.WithCancel(ctx)
	initDone := make(chan struct{})
	go func() {
		defer close(initDone)
		sC.WatchActiveCoordEpoch(initCtx, func(epoch uint64, supports bool, hasOwner bool) {
			initEvents <- observed{epoch: epoch, supports: supports, hasOwner: hasOwner}
		})
	}()
	select {
	case ev := <-initEvents:
		require.EqualValues(t, sC.GetRegisteredRevision(), ev.epoch)
		require.True(t, ev.supports)
		require.True(t, ev.hasOwner)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for initial Get watch event")
	}
	cancelInit()
	select {
	case <-initDone:
	case <-time.After(3 * time.Second):
		t.Fatal("Session.WatchActiveCoordEpoch did not exit on ctx cancel")
	}

	// Cancel watcher and verify clean exit with no goroutine leak.
	cancelWatch()
	select {
	case <-watchDone:
	case <-time.After(3 * time.Second):
		t.Fatal("WatchActiveCoordEpoch did not exit on ctx cancel")
	}

	// Nil session/client safety.
	var nilSession *Session
	nilSession.WatchActiveCoordEpoch(ctx, func(uint64, bool, bool) {})
	WatchActiveCoordEpoch(ctx, nil, metaRoot, func(uint64, bool, bool) {})
}
