package streaming

import (
	"testing"

	"github.com/bytedance/mockey"
	"github.com/stretchr/testify/require"

	"github.com/milvus-io/milvus-proto/go-api/v3/hook"
	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/hookutil"
	"github.com/milvus-io/milvus/pkg/v3/streaming/util/message"
)

func TestInitDefersCipherInitialization(t *testing.T) {
	defer mockey.Mock(kvfactory.GetEtcdAndPath).Return(nil, "").Build().UnPatch()
	defer mockey.Mock(newWALAccesser).Return(nil).Build().UnPatch()
	defer mockey.Mock(hookutil.InitOnceCipher).To(func() {
		t.Fatal("streaming.Init initialized the cipher plugin")
	}).Build().UnPatch()

	var registeredProvider func() hook.Cipher
	defer mockey.Mock(message.RegisterCipherProvider).To(func(provider func() hook.Cipher) {
		registeredProvider = provider
	}).Build().UnPatch()

	previous := singleton
	defer func() { singleton = previous }()
	Init()

	require.NotNil(t, registeredProvider, "streaming.Init must register a lazy cipher provider")

	getCipherCalls := 0
	defer mockey.Mock(hookutil.GetCipher).To(func() hook.Cipher {
		getCipherCalls++
		return nil
	}).Build().UnPatch()

	_ = registeredProvider()
	require.Equal(t, 1, getCipherCalls, "registered provider must delegate to hookutil.GetCipher")
}
