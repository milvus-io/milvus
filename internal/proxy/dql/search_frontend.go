package dql

import (
	"context"

	"github.com/milvus-io/milvus/internal/views/queryclient/frontend"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
)

var (
	ConvertHybridSearchToSearch = frontend.ConvertHybridSearchToSearch
	NormalizeExecuteDQLNQ       = frontend.NormalizeExecuteDQLNQ
	PickFieldData               = frontend.PickFieldData
)

func GetPartitionIDs(ctx context.Context, cache Cache, db, collection string, partitions []string) ([]UniqueID, error) {
	return frontend.GetPartitionIDs(ctx, cache, db, collection, partitions, paramtable.Get().ProxyCfg.PartitionNameRegexp.GetAsBool())
}
