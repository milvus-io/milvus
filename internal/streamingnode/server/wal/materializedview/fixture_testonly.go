//go:build test && dynamic

package materializedview

import (
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/proto/etcdpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/materializedviewpb"
)

func NewTestDefinition(source, target, sourcePartition, targetPartition int64) *etcdpb.MaterializedViewInfo {
	return &etcdpb.MaterializedViewInfo{
		Schema:          &schemapb.CollectionSchema{Name: "derived", Fields: []*schemapb.FieldSchema{{FieldID: 100, Name: "id", DataType: schemapb.DataType_Int64, IsPrimaryKey: true}}},
		QueryDefinition: &materializedviewpb.QueryDefinition{Filter: "id >= 5", OutputFields: []string{"id"}},
		Meta: &etcdpb.MaterializedViewMeta{
			MaterializedViewId: target, MaterializedViewName: "derived",
			SourceBinding: &materializedviewpb.SourceBinding{SourceCollectionId: source, SourceFieldIds: map[string]int64{"id": 100}},
			Partitions:    []*etcdpb.PartitionInfo{{PartitionID: targetPartition, PartitionName: "_default"}},
			Partitioning: &materializedviewpb.MaterializedViewPartitioning{Strategy: &materializedviewpb.MaterializedViewPartitioning_InheritSource{
				InheritSource: &materializedviewpb.InheritedPartitions{Pairs: []*materializedviewpb.InheritedPartitionPair{{SourcePartitionId: sourcePartition, TargetPartitionId: targetPartition}}},
			}},
		},
	}
}
