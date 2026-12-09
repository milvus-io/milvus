package dependency

import (
	"context"

	"github.com/cockroachdb/errors"

	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mlog"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	"github.com/milvus-io/milvus/pkg/v3/objectstorage"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

const (
	mqTypeDefault    = "default"
	mqTypeRocksmq    = "rocksmq"
	mqTypeKafka      = "kafka"
	mqTypePulsar     = "pulsar"
	mqTypeWoodpecker = "woodpecker"
)

type mqEnable struct {
	Rocksmq    bool
	Pulsar     bool
	Kafka      bool
	Woodpecker bool
}

// DefaultFactory creates persistent storage chunk managers.
type DefaultFactory struct {
	standAlone          bool
	chunkManagerFactory storage.Factory
}

// Only for test
func NewDefaultFactory(standAlone bool) *DefaultFactory {
	return &DefaultFactory{
		standAlone: standAlone,
		chunkManagerFactory: storage.NewChunkManagerFactory("local",
			objectstorage.RootPath("/tmp/milvus")),
	}
}

// Only for test
func MockDefaultFactory(standAlone bool, params *paramtable.ComponentParam) *DefaultFactory {
	return &DefaultFactory{
		standAlone:          standAlone,
		chunkManagerFactory: storage.NewChunkManagerFactoryWithParam(params),
	}
}

// NewFactory creates a new instance of the DefaultFactory type.
// If standAlone is true, the factory will operate in standalone mode.
func NewFactory(standAlone bool) *DefaultFactory {
	return &DefaultFactory{standAlone: standAlone}
}

// Init configures persistent storage and registers the selected MQ backend.
func (f *DefaultFactory) Init(params *paramtable.ComponentParam) {
	// skip if using default factory
	if f.chunkManagerFactory != nil {
		return
	}

	f.chunkManagerFactory = storage.NewChunkManagerFactoryWithParam(params)

	// Publish the selected backend for observability. RocksMQ is opened by its WAL builder.
	mqType := mustSelectMQType(f.standAlone, params.MQCfg.Type.GetValue(), mqEnable{params.RocksmqEnable(), params.PulsarEnable(), params.KafkaEnable(), params.WoodpeckerEnable()})
	mlog.Info(context.TODO(), "try to init mq", mlog.Bool("standalone", f.standAlone), mlog.String("mqType", mqType))
	metrics.RegisterMQType(mqType)
}

// Select valid mq if mq type is default.
func mustSelectMQType(standalone bool, mqType string, enable mqEnable) string {
	if mqType != mqTypeDefault {
		if err := validateMQType(standalone, mqType); err != nil {
			panic(err)
		}
		return mqType
	}

	if standalone {
		if enable.Rocksmq {
			return mqTypeRocksmq
		}
	}
	if enable.Pulsar {
		return mqTypePulsar
	}
	if enable.Kafka {
		return mqTypeKafka
	}
	if enable.Woodpecker {
		return mqTypeWoodpecker
	}

	panic(errors.Errorf("no available mq config found, %s, enable: %+v", mqType, enable))
}

// Validate mq type.
func validateMQType(standalone bool, mqType string) error {
	if mqType != mqTypeRocksmq && mqType != mqTypeKafka && mqType != mqTypePulsar && mqType != mqTypeWoodpecker {
		return merr.WrapErrParameterInvalidMsg("mq type %s is invalid", mqType)
	}
	if !standalone && mqType == mqTypeRocksmq {
		return merr.WrapErrParameterInvalidMsg("mq %s is only valid in standalone mode", mqType)
	}
	return nil
}

func (f *DefaultFactory) NewPersistentStorageChunkManager(ctx context.Context) (storage.ChunkManager, error) {
	return f.chunkManagerFactory.NewPersistentStorageChunkManager(ctx)
}

type Factory interface {
	Init(p *paramtable.ComponentParam)
	NewPersistentStorageChunkManager(ctx context.Context) (storage.ChunkManager, error)
}

func HealthCheck(mqType string) *common.MQClusterStatus {
	if mqType == mqTypeDefault {
		// "default" is a placeholder meaning "auto-select by enabled MQs"; resolve
		// it to the concrete type before probing. The same resolution already
		// succeeded at factory init, so it cannot panic here on a running node.
		params := paramtable.Get()
		mqType = mustSelectMQType(paramtable.GetRole() == typeutil.StandaloneRole, mqType,
			mqEnable{params.RocksmqEnable(), params.PulsarEnable(), params.KafkaEnable(), params.WoodpeckerEnable()})
	}
	clusterStatus := &common.MQClusterStatus{MqType: mqType}
	switch mqType {
	case mqTypeRocksmq:
		// TODO: implement health checker for rocks mq
		clusterStatus.Health = true
	case mqTypePulsar:
		msgstream.PulsarHealthCheck(clusterStatus)
	case mqTypeKafka:
		msgstream.KafkaHealthCheck(clusterStatus)
	case mqTypeWoodpecker:
		// TODO: implement health checker for woodpecker
		clusterStatus.Health = true
	}
	return clusterStatus
}
