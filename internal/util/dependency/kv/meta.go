package kvfactory

import (
	"time"

	etcdkv "github.com/milvus-io/milvus/internal/kv/etcd"
	tikvkv "github.com/milvus-io/milvus/internal/kv/tikv"
	"github.com/milvus-io/milvus/pkg/v3/kv"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/tikv"
)

// OpenMetaKV opens the configured metadata backend for the node. The returned
// cleanup releases the owned TiKV client. The etcd client is shared by the process.
func OpenMetaKV() (kv.MetaKv, func(), error) {
	p := paramtable.Get()
	switch backend := p.MetaStoreCfg.MetaStoreType.GetValue(); backend {
	case util.MetaStoreTypeEtcd:
		client, root := GetEtcdAndPath()
		store := etcdkv.NewEtcdKV(client, root, etcdkv.WithRequestTimeout(p.EtcdCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
		return store, store.Close, nil
	case util.MetaStoreTypeTiKV:
		client, err := tikv.GetTiKVClient(&p.TiKVCfg)
		if err != nil {
			return nil, nil, err
		}
		store := tikvkv.NewTiKV(client, p.TiKVCfg.MetaRootPath.GetValue(), tikvkv.WithRequestTimeout(p.TiKVCfg.RequestTimeout.GetAsDuration(time.Millisecond)))
		return store, func() { _ = client.Close() }, nil
	default:
		return nil, nil, merr.WrapErrServiceInternalMsg("unsupported metadata store type %q", backend)
	}
}
