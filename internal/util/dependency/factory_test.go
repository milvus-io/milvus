package dependency

import (
	"context"
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/assert"

	"github.com/milvus-io/milvus/pkg/v3/common"
	"github.com/milvus-io/milvus/pkg/v3/metrics"
	"github.com/milvus-io/milvus/pkg/v3/mq/msgstream"
	wpimpl "github.com/milvus-io/milvus/pkg/v3/streaming/walimpls/impls/wp"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func TestValidateMQType(t *testing.T) {
	assert.Error(t, validateMQType(true, mqTypeDefault))
	assert.Error(t, validateMQType(false, mqTypeDefault))
	assert.Error(t, validateMQType(false, mqTypeRocksmq))
	assert.NoError(t, validateMQType(true, mqTypeWoodpecker))
	assert.NoError(t, validateMQType(false, mqTypeWoodpecker))
}

func TestSelectMQType(t *testing.T) {
	assert.Equal(t, mustSelectMQType(true, mqTypeDefault, mqEnable{true, true, true, true}), mqTypeRocksmq)
	assert.Equal(t, mustSelectMQType(true, mqTypeDefault, mqEnable{false, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(true, mqTypeDefault, mqEnable{false, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(true, mqTypeDefault, mqEnable{false, false, true, true}), mqTypeKafka)
	assert.Equal(t, mustSelectMQType(true, mqTypeDefault, mqEnable{false, false, false, true}), mqTypeWoodpecker)
	assert.Panics(t, func() { mustSelectMQType(true, mqTypeDefault, mqEnable{false, false, false, false}) })
	assert.Equal(t, mustSelectMQType(false, mqTypeDefault, mqEnable{true, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(false, mqTypeDefault, mqEnable{false, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(false, mqTypeDefault, mqEnable{false, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(false, mqTypeDefault, mqEnable{false, false, true, true}), mqTypeKafka)
	assert.Equal(t, mustSelectMQType(false, mqTypeDefault, mqEnable{false, false, false, true}), mqTypeWoodpecker)
	assert.Panics(t, func() { mustSelectMQType(false, mqTypeDefault, mqEnable{false, false, false, false}) })
	assert.Equal(t, mustSelectMQType(true, mqTypeRocksmq, mqEnable{true, true, true, true}), mqTypeRocksmq)
	assert.Equal(t, mustSelectMQType(true, mqTypePulsar, mqEnable{true, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(true, mqTypeKafka, mqEnable{true, true, true, true}), mqTypeKafka)
	assert.Equal(t, mustSelectMQType(true, mqTypeWoodpecker, mqEnable{true, true, true, true}), mqTypeWoodpecker)
	assert.Panics(t, func() { mustSelectMQType(false, mqTypeRocksmq, mqEnable{true, true, true, true}) })
	assert.Equal(t, mustSelectMQType(false, mqTypePulsar, mqEnable{true, true, true, true}), mqTypePulsar)
	assert.Equal(t, mustSelectMQType(false, mqTypeKafka, mqEnable{true, true, true, true}), mqTypeKafka)
	assert.Equal(t, mustSelectMQType(false, mqTypeWoodpecker, mqEnable{true, true, true, true}), mqTypeWoodpecker)
}

func TestNewDefaultFactory(t *testing.T) {
	paramtable.Init()
	f := NewDefaultFactory(true)
	assert.NotNil(t, f)
	assert.True(t, f.standAlone)
}

func TestStandaloneFactoryInitRegistersMQ(t *testing.T) {
	paramtable.Init()
	params := paramtable.Get()
	mqType := params.MQCfg.Type.SwapTempValue(mqTypeRocksmq)
	defer params.MQCfg.Type.SwapTempValue(mqType)
	storageType := params.CommonCfg.StorageType.SwapTempValue("local")
	defer params.CommonCfg.StorageType.SwapTempValue(storageType)
	path := params.LocalStorageCfg.Path.SwapTempValue(t.TempDir())
	defer params.LocalStorageCfg.Path.SwapTempValue(path)

	var registered []string
	patch := mockey.Mock(metrics.RegisterMQType).To(func(name string) {
		registered = append(registered, name)
	}).Build()
	defer patch.UnPatch()
	f := NewFactory(true)
	f.Init(params)
	f.Init(params)
	assert.Equal(t, []string{mqTypeRocksmq}, registered)
	manager, err := f.NewPersistentStorageChunkManager(t.Context())
	assert.NoError(t, err)
	assert.NotNil(t, manager)
}

func TestMockDefaultFactory(t *testing.T) {
	paramtable.Init()
	f := MockDefaultFactory(false, paramtable.Get())
	assert.NotNil(t, f)
	assert.False(t, f.standAlone)
}

func TestHealthCheck(t *testing.T) {
	paramtable.Init()
	testCases := []struct {
		name   string
		mqType string
		health bool
	}{
		{"rocksmq", mqTypeRocksmq, true},
		{"pulsar_unhealthy", mqTypePulsar, false},
		{"pulsar_healthy", mqTypePulsar, true},
		{"kafka_unhealthy", mqTypeKafka, false},
		{"kafka_healthy", mqTypeKafka, true},
		{"woodpecker", mqTypeWoodpecker, true},
		{"invalid", "invalidType", false},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			// Probe implementations have their own tests; factory routing must not
			// depend on whether a dependency happens to be healthy on this host.
			if tc.mqType == mqTypeRocksmq {
				patched := mockey.Mock(msgstream.RocksmqHealthCheck).To(func(_ context.Context, status *common.MQClusterStatus) {
					assert.Equal(t, tc.mqType, status.MqType)
					status.Health = tc.health
				}).Build()
				t.Cleanup(func() { patched.UnPatch() })
				defer func() { assert.Equal(t, 1, patched.Times()) }()
			} else if tc.mqType == mqTypePulsar {
				patched := mockey.Mock(msgstream.PulsarHealthCheck).To(func(status *common.MQClusterStatus) {
					assert.Equal(t, tc.mqType, status.MqType)
					status.Health = tc.health
				}).Build()
				t.Cleanup(func() { patched.UnPatch() })
				defer func() { assert.Equal(t, 1, patched.Times()) }()
			} else if tc.mqType == mqTypeKafka {
				patched := mockey.Mock(msgstream.KafkaHealthCheck).To(func(status *common.MQClusterStatus) {
					assert.Equal(t, tc.mqType, status.MqType)
					status.Health = tc.health
				}).Build()
				t.Cleanup(func() { patched.UnPatch() })
				defer func() { assert.Equal(t, 1, patched.Times()) }()
			} else if tc.mqType == mqTypeWoodpecker {
				patched := mockey.Mock(wpimpl.HealthCheck).To(func(_ context.Context, status *common.MQClusterStatus) {
					assert.Equal(t, tc.mqType, status.MqType)
					status.Health = tc.health
				}).Build()
				t.Cleanup(func() { patched.UnPatch() })
				defer func() { assert.Equal(t, 1, patched.Times()) }()
			}
			status := HealthCheck(context.Background(), tc.mqType)
			assert.Equal(t, tc.mqType, status.MqType)
			assert.Equal(t, tc.health, status.Health)
			if tc.mqType == "invalidType" {
				assert.NotEmpty(t, status.Reason)
			}
		})
	}
}

func TestHealthCheckDefaultConfigurationFailureDoesNotPanic(t *testing.T) {
	params := paramtable.Get()
	oldRocksmq := params.RocksmqCfg.Path.SwapTempValue("")
	oldPulsar := params.PulsarCfg.Address.SwapTempValue("")
	oldKafka := params.KafkaCfg.Address.SwapTempValue("")
	oldWoodpecker := params.WoodpeckerCfg.MetaPrefix.SwapTempValue("")
	t.Cleanup(func() {
		params.RocksmqCfg.Path.SwapTempValue(oldRocksmq)
		params.PulsarCfg.Address.SwapTempValue(oldPulsar)
		params.KafkaCfg.Address.SwapTempValue(oldKafka)
		params.WoodpeckerCfg.MetaPrefix.SwapTempValue(oldWoodpecker)
	})

	status := HealthCheck(context.Background(), mqTypeDefault)
	assert.False(t, status.Health)
	assert.NotEmpty(t, status.Reason)
}

func TestHealthCheckResolvesDefaultMQType(t *testing.T) {
	paramtable.Init()

	params := paramtable.Get()
	expected := mustSelectMQType(paramtable.GetRole() == typeutil.StandaloneRole, mqTypeDefault,
		mqEnable{params.RocksmqEnable(), params.PulsarEnable(), params.KafkaEnable(), params.WoodpeckerEnable()})
	switch expected {
	case mqTypeRocksmq:
		patch := mockey.Mock(msgstream.RocksmqHealthCheck).To(func(context.Context, *common.MQClusterStatus) {}).Build()
		t.Cleanup(patch.UnPatch)
	case mqTypePulsar:
		patch := mockey.Mock(msgstream.PulsarHealthCheck).To(func(*common.MQClusterStatus) {}).Build()
		t.Cleanup(patch.UnPatch)
	case mqTypeKafka:
		patch := mockey.Mock(msgstream.KafkaHealthCheck).To(func(*common.MQClusterStatus) {}).Build()
		t.Cleanup(patch.UnPatch)
	case mqTypeWoodpecker:
		patch := mockey.Mock(wpimpl.HealthCheck).To(func(context.Context, *common.MQClusterStatus) {}).Build()
		t.Cleanup(patch.UnPatch)
	}

	status := HealthCheck(context.Background(), mqTypeDefault)

	// "default" is a placeholder, not a real MQ type: it must be resolved to the
	// actually-enabled MQ before probing, otherwise the status reports an unknown
	// type with health=false forever (issue #51497).
	assert.NotEqual(t, mqTypeDefault, status.MqType)
	assert.Equal(t, expected, status.MqType)
}
