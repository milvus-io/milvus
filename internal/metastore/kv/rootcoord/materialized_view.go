package rootcoord

import (
	"context"
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus/internal/metastore/model"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/util"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
)

const materializedViewPrefix = ComponentPrefix + "/materialized-view"

func materializedViewDatabasePrefix(db int64) string {
	return fmt.Sprintf("%s/%d/", materializedViewPrefix, db)
}

func materializedViewKey(db, id int64) string {
	return fmt.Sprintf("%s/%d/%d", materializedViewPrefix, db, id)
}

func decodeMaterializedView(raw []byte) (*model.Collection, error) {
	var info etcdpb.MaterializedViewInfo
	if err := proto.Unmarshal(raw, &info); err != nil {
		return nil, merr.Wrap(err, "decode materialized view catalog entry")
	}
	if info.Meta == nil || info.Schema == nil || info.Meta.MaterializedViewId == 0 {
		return nil, merr.WrapErrServiceInternalMsg("incomplete materialized view catalog entry")
	}
	return model.CollectionFromMaterializedView(&info), nil
}

func (kc *Catalog) listMaterializedViews(ctx context.Context, db int64) ([]*model.Collection, error) {
	if db == util.NonDBID {
		return nil, nil
	}
	_, values, err := kc.Txn.LoadWithPrefix(ctx, materializedViewDatabasePrefix(db))
	if err != nil {
		return nil, err
	}
	var views []*model.Collection
	for _, v := range values {
		coll, err := decodeMaterializedView([]byte(v))
		if err != nil {
			return nil, err
		}
		views = append(views, coll)
	}
	return views, nil
}
