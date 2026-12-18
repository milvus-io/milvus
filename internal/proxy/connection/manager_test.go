package connection

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

func TestConnectionManager(t *testing.T) {
	paramtable.Init()

	pt := paramtable.Get()
	pt.Save(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key, "2")
	pt.Save(pt.ProxyCfg.ConnectionClientInfoTTLSeconds.Key, "1")
	defer pt.Reset(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key)
	defer pt.Reset(pt.ProxyCfg.ConnectionClientInfoTTLSeconds.Key)
	s := newConnectionManager()
	defer s.Stop()

	s.Register(context.TODO(), 1, &commonpb.ClientInfo{
		Reserved: map[string]string{"for_test": "for_test"},
	})
	assert.Equal(t, 1, len(s.List()))

	// register duplicate.
	s.Register(context.TODO(), 1, &commonpb.ClientInfo{})
	assert.Equal(t, 1, len(s.List()))

	s.Register(context.TODO(), 2, &commonpb.ClientInfo{})
	assert.Equal(t, 2, len(s.List()))

	s.KeepActive(1)
	s.KeepActive(2)

	time.Sleep(time.Millisecond * 5)
	assert.Equal(t, 2, len(s.List()))

	assert.Eventually(t, func() bool {
		return len(s.List()) == 0
	}, time.Second*5, time.Second)
}

func TestConnectionManager_Purge(t *testing.T) {
	paramtable.Init()

	pt := paramtable.Get()
	pt.Save(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key, "2")
	pt.Save(pt.ProxyCfg.MaxConnectionNum.Key, "2")
	defer pt.Reset(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key)
	defer pt.Reset(pt.ProxyCfg.MaxConnectionNum.Key)
	s := newConnectionManager()
	defer s.Stop()

	repeat := 10
	for i := 0; i < repeat; i++ {
		s.Register(context.TODO(), int64(i), &commonpb.ClientInfo{})
	}

	assert.Eventually(t, func() bool {
		return s.clientInfos.Len() <= 2
	}, time.Second*5, time.Second)
}

func TestConnectionManager_ResumeAfterTTL(t *testing.T) {
	paramtable.Init()

	pt := paramtable.Get()
	pt.Save(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key, "1")
	pt.Save(pt.ProxyCfg.ConnectionClientInfoTTLSeconds.Key, "2")
	defer pt.Reset(pt.ProxyCfg.ConnectionCheckIntervalSeconds.Key)
	defer pt.Reset(pt.ProxyCfg.ConnectionClientInfoTTLSeconds.Key)
	s := newConnectionManager()
	defer s.Stop()

	s.Register(context.TODO(), 1, &commonpb.ClientInfo{SdkType: "Python", Host: "host-1"})
	assert.Len(t, s.List(), 1)

	// Stay idle past the TTL and at least one further check.
	assert.Eventually(t, func() bool {
		return len(s.List()) == 0
	}, time.Second*10, time.Millisecond*100)
	time.Sleep(time.Millisecond * 1500)
	assert.Empty(t, s.List())

	resumedAt := time.Now()
	s.KeepActive(1)

	clients := s.List()
	if assert.Len(t, clients, 1) {
		assert.Equal(t, "1", clients[0].GetReserved()["identifier"])
		assert.Equal(t, "Python", clients[0].GetSdkType())
		assert.Equal(t, "host-1", clients[0].GetHost())
	}
	info, ok := s.clientInfos.Get(1)
	assert.True(t, ok)
	assert.False(t, info.lastActiveTime.Before(resumedAt))

	// An identifier that never registered must not be listed.
	s.KeepActive(2)
	assert.Len(t, s.List(), 1)
}
