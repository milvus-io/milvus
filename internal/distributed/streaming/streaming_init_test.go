package streaming

import (
	"testing"

	"github.com/bytedance/mockey"

	kvfactory "github.com/milvus-io/milvus/internal/util/dependency/kv"
	"github.com/milvus-io/milvus/internal/util/hookutil"
)

func TestInitDefersCipherInitialization(t *testing.T) {
	defer mockey.Mock(kvfactory.GetEtcdAndPath).Return(nil, "").Build().UnPatch()
	defer mockey.Mock(newWALAccesser).Return(nil).Build().UnPatch()
	defer mockey.Mock(hookutil.InitOnceCipher).To(func() {
		t.Fatal("streaming.Init initialized the cipher plugin")
	}).Build().UnPatch()

	previous := singleton
	defer func() { singleton = previous }()
	Init()
}
