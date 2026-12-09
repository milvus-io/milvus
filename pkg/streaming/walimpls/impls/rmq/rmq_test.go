package rmq

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus/pkg/v3/mq/mqimpl/rocksmq/server"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls"
	"github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/registry"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestRegistry(t *testing.T) {
	registeredB := registry.MustGetBuilder(message.WALNameRocksmq)
	assert.NotNil(t, registeredB)
	assert.Equal(t, message.WALNameRocksmq, registeredB.Name())

	id, err := message.UnmarshalMessageID(&commonpb.MessageID{
		WALName: commonpb.WALName(message.WALNameRocksmq),
		Id:      rmqID(1).Marshal(),
	})
	assert.NoError(t, err)
	assert.True(t, id.EQ(rmqID(1)))

	id, err = message.UnmarshalMessageID(rmqID(-1).IntoProto())
	assert.NoError(t, err)
	assert.True(t, id.EQ(rmqID(-1)))
}

func TestWAL(t *testing.T) {
	paramtable.Init()
	path := &paramtable.Get().RocksmqCfg.Path
	old := path.SwapTempValue(filepath.Join(t.TempDir(), "rocksmq"))
	t.Cleanup(func() {
		server.CloseRocksMQ()
		path.SwapTempValue(old)
	})
	walimpls.NewWALImplsTestFramework(t, 1000, &builderImpl{}).Run()
}

func TestBuilderRejectsNonStandaloneRole(t *testing.T) {
	paramtable.Init()
	prevRole := paramtable.GetRole()
	paramtable.SetRole(typeutil.StreamingNodeRole)
	t.Cleanup(func() {
		paramtable.SetRole(prevRole)
	})

	opener, err := (&builderImpl{}).Build()
	assert.Error(t, err)
	assert.Nil(t, opener)
	assert.Nil(t, server.Rmq)
}
