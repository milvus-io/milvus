package delegator

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/suite"
	"google.golang.org/protobuf/proto"

	"github.com/milvus-io/milvus-proto/go-api/v3/commonpb"
	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/internal/parser/planparserv2"
	"github.com/milvus-io/milvus/internal/storage"
	"github.com/milvus-io/milvus/internal/util/clustering"
	"github.com/milvus-io/milvus/internal/util/testutil"
	"github.com/milvus-io/milvus/pkg/v3/proto/internalpb"
	"github.com/milvus-io/milvus/pkg/v3/proto/planpb"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

type SegmentPrunerSuite struct {
	suite.Suite
	partitionStats      map[UniqueID]*storage.PartitionStatsSnapshot
	schema              *schemapb.CollectionSchema
	collectionName      string
	primaryFieldName    string
	clusterKeyFieldName string
	targetPartition     int64
	dim                 int
	sealedSegments      []SnapshotItem
}

func (sps *SegmentPrunerSuite) SetupForClustering(clusterKeyFieldName string) {
	sps.SetupForClusteringWithVecType(clusterKeyFieldName, schemapb.DataType_FloatVector)
}

func (sps *SegmentPrunerSuite) SetupForClusteringWithVecType(clusterKeyFieldName string, vecType schemapb.DataType) {
	sps.collectionName = "test_segment_prune"
	sps.primaryFieldName = "pk"
	sps.clusterKeyFieldName = clusterKeyFieldName
	sps.dim = 8

	fieldName2DataType := make(map[string]schemapb.DataType)
	fieldName2DataType[sps.primaryFieldName] = schemapb.DataType_Int64
	fieldName2DataType["info"] = schemapb.DataType_VarChar
	fieldName2DataType["age"] = schemapb.DataType_Int64
	fieldName2DataType["vec"] = vecType

	sps.schema = testutil.ConstructCollectionSchemaWithKeys(sps.collectionName,
		fieldName2DataType,
		sps.primaryFieldName,
		"",
		sps.clusterKeyFieldName,
		false,
		sps.dim)

	var clusteringKeyFieldID int64 = 0
	for _, field := range sps.schema.GetFields() {
		if field.IsClusteringKey {
			clusteringKeyFieldID = field.FieldID
			break
		}
	}
	centroids1 := []storage.VectorFieldValue{
		&storage.FloatVectorFieldValue{
			Value: []float32{0.6951474, 0.45225978, 0.51508516, 0.24968886, 0.6085484, 0.964968, 0.32239532, 0.7771577},
		},
	}
	centroids2 := []storage.VectorFieldValue{
		&storage.FloatVectorFieldValue{
			Value: []float32{0.12345678, 0.23456789, 0.34567890, 0.45678901, 0.56789012, 0.67890123, 0.78901234, 0.89012345},
		},
	}
	centroids3 := []storage.VectorFieldValue{
		&storage.FloatVectorFieldValue{
			Value: []float32{0.98765432, 0.87654321, 0.76543210, 0.65432109, 0.54321098, 0.43210987, 0.32109876, 0.21098765},
		},
	}
	centroids4 := []storage.VectorFieldValue{
		&storage.FloatVectorFieldValue{
			Value: []float32{0.11111111, 0.22222222, 0.33333333, 0.44444444, 0.55555555, 0.66666666, 0.77777777, 0.88888888},
		},
	}

	// init partition stats
	// here, for convenience, we set up both min/max and Centroids
	// into the same struct, in the real user cases, a field stat
	// can either contain min&&max or centroids
	segStats := make(map[UniqueID]storage.SegmentStats)
	switch fieldName2DataType[sps.clusterKeyFieldName] {
	case schemapb.DataType_Int64:
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_Int64,
				Min:       storage.NewInt64FieldValue(100),
				Max:       storage.NewInt64FieldValue(200),
				Centroids: centroids1,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_Int64,
				Min:       storage.NewInt64FieldValue(100),
				Max:       storage.NewInt64FieldValue(400),
				Centroids: centroids2,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_Int64,
				Min:       storage.NewInt64FieldValue(600),
				Max:       storage.NewInt64FieldValue(900),
				Centroids: centroids3,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_Int64,
				Min:       storage.NewInt64FieldValue(500),
				Max:       storage.NewInt64FieldValue(1000),
				Centroids: centroids4,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
	default:
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_VarChar,
				Min:       storage.NewVarCharFieldValue("ab"),
				Max:       storage.NewVarCharFieldValue("bbc"),
				Centroids: centroids1,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_VarChar,
				Min:       storage.NewVarCharFieldValue("hhh"),
				Max:       storage.NewVarCharFieldValue("jjx"),
				Centroids: centroids2,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_VarChar,
				Min:       storage.NewVarCharFieldValue("kkk"),
				Max:       storage.NewVarCharFieldValue("lmn"),
				Centroids: centroids3,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID:   clusteringKeyFieldID,
				Type:      schemapb.DataType_VarChar,
				Min:       storage.NewVarCharFieldValue("oo2"),
				Max:       storage.NewVarCharFieldValue("pptt"),
				Centroids: centroids4,
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
	}
	sps.partitionStats = make(map[UniqueID]*storage.PartitionStatsSnapshot)
	sps.targetPartition = 11111
	sps.partitionStats[sps.targetPartition] = &storage.PartitionStatsSnapshot{
		SegmentStats: segStats,
	}

	sealedSegments := make([]SnapshotItem, 0)
	item1 := SnapshotItem{
		NodeID: 1,
		Segments: []SegmentEntry{
			{
				NodeID:    1,
				SegmentID: 1,
			},
			{
				NodeID:    1,
				SegmentID: 2,
			},
		},
	}
	item2 := SnapshotItem{
		NodeID: 2,
		Segments: []SegmentEntry{
			{
				NodeID:    2,
				SegmentID: 3,
			},
			{
				NodeID:    2,
				SegmentID: 4,
			},
		},
	}
	sealedSegments = append(sealedSegments, item1)
	sealedSegments = append(sealedSegments, item2)
	sps.sealedSegments = sealedSegments
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsByScalarIntField() {
	sps.SetupForClustering("age")
	paramtable.Init()
	targetPartitions := make([]UniqueID, 0)
	targetPartitions = append(targetPartitions, sps.targetPartition)
	{
		// test for exact values
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age==156"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(0, len(testSegments[1].Segments))
	}
	{
		// test for not-equal operator, which is unsupported
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age!=156"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		// test for term operator
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age in [100,200,300]"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(0, len(testSegments[1].Segments))
	}
	{
		// test for not operator, segment prune don't support not operator
		// so it's expected to get all segments here
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age not in [100,200,300]"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		// test for range one expr part
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age>=700"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age>=500 and age<=550"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
	}
	{
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "500<=age<=550"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
	}
	{
		// test for multiple ranges connected with or operator
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "(age>=500 and age<=550) or (age>800 and age<950) or (age>300 and age<330)"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(1, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		// test for multiple ranges connected with or operator
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "(age>=500 and age<=550) or (age>800 and age<950) or (age>300 and age<330) or age < 150"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		// test for multiple ranges connected with or operator
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age > 600 or age < 300"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		// test for multiple ranges connected with or operator
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age > 600 or age < 30"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsWithUnrelatedField() {
	sps.SetupForClustering("age")
	paramtable.Init()
	targetPartitions := make([]UniqueID, 0)
	targetPartitions = append(targetPartitions, sps.targetPartition)
	{
		// test for unrelated fields
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age>=500 and age<=550 and info != 'xxx'"
		// as info is not cluster key field, so 'and' one more info condition will not influence the pruned result
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
	}
	{
		// test for unrelated fields
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age>=500 and info != 'xxx' and age<=550"
		// as info is not cluster key field, so 'and' one more info condition will not influence the pruned result
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
	}
	{
		// test for unrelated fields
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "age>=500 and age<=550 or info != 'xxx'"
		// as info is not cluster key field, so 'or' one more will make it impossible to prune any segments
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		// test for multiple ranges + unrelated field + or connector
		// as info is not cluster key and or operator is applied, so prune cannot work and have to search all segments in this case
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "(age>=500 and age<=550) or info != 'xxx' or (age>800 and age<950) or (age>300 and age<330) or age < 50"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		// test for multiple ranges + unrelated field + and connector
		// as info is not cluster key and 'and' operator is applied, so prune conditions can work
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "(age>=500 and age<=550) and info != 'xxx' or (age>800 and age<950) or (age>300 and age<330) or age < 50"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(1, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}

	{
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := "info in ['aa','bb','cc']"
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsByScalarStrField() {
	sps.SetupForClustering("info")
	paramtable.Init()
	targetPartitions := make([]UniqueID, 0)
	targetPartitions = append(targetPartitions, sps.targetPartition)
	{
		// test for exact str values
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := `info=="rag"`
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(0, len(testSegments[1].Segments))
		// there should be no segments fulfilling the info=="rag"
	}
	{
		// test for exact str values
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := `info=="kpl"`
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(0, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
		// there should be no segments fulfilling the info=="rag"
	}
	{
		// test for unary  str values
		testSegments := make([]SnapshotItem, len(sps.sealedSegments))
		copy(testSegments, sps.sealedSegments)
		exprStr := `info<="less"`
		schemaHelper, _ := typeutil.CreateSchemaHelper(sps.schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       targetPartitions,
		}
		PruneSegments(context.TODO(), sps.partitionStats, nil, queryReq, sps.schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(1, len(testSegments[1].Segments))
		// there should be no segments fulfilling the info=="rag"
	}
}

func vector2Placeholder(vectors [][]float32) *commonpb.PlaceholderValue {
	ph := &commonpb.PlaceholderValue{
		Tag:    "$0",
		Values: make([][]byte, 0, len(vectors)),
	}
	if len(vectors) == 0 {
		return ph
	}

	ph.Type = commonpb.PlaceholderType_FloatVector
	for _, vector := range vectors {
		ph.Values = append(ph.Values, clustering.SerializeFloatVector(vector))
	}
	return ph
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsByVectorField() {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnableVectorClusteringKey.Key, "true")
	sps.SetupForClustering("vec")
	vector1 := []float32{0.8877872002188053, 0.6131822285635065, 0.8476814632326242, 0.6645877829359371, 0.9962627712600025, 0.8976183052440327, 0.41941169325798844, 0.7554387854258499}
	vector2 := []float32{0.8644394874390322, 0.023327886647378615, 0.08330118483461302, 0.7068040179963112, 0.6983994910799851, 0.5562075958994153, 0.3288536247938002, 0.07077341010237759}
	vectors := [][]float32{vector1, vector2}

	phg := &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			vector2Placeholder(vectors),
		},
	}
	bs, _ := proto.Marshal(phg)
	// test for L2 metrics
	req := &internalpb.SearchRequest{
		MetricType:       "L2",
		PlaceholderGroup: bs,
		PartitionIDs:     []UniqueID{sps.targetPartition},
		Topk:             100,
	}

	PruneSegments(context.TODO(), sps.partitionStats, req, nil, sps.schema, sps.sealedSegments, PruneInfo{filterRatio: 1})
	// With 4 centroids and filterRatio=1, targetCentroids = sqrt(4)*1 = 2 per query vector.
	// Vector 1 needs segments {1, 3} (nearest first), vector 2 needs segments {3, 1}.
	// Union across both vectors: segments {1, 3} are needed, segments 2 and 4 are filtered.
	sps.Equal(1, len(sps.sealedSegments[0].Segments)) // node1: seg1 (seg2 filtered)
	sps.Equal(int64(1), sps.sealedSegments[0].Segments[0].SegmentID)
	sps.Equal(1, len(sps.sealedSegments[1].Segments)) // node2: seg3 (seg4 filtered)
	sps.Equal(int64(3), sps.sealedSegments[1].Segments[0].SegmentID)
}

// TestPruneSegmentsByHalfVectorField runs TestPruneSegmentsByVectorField's case on float16 and
// bfloat16 clustering keys. Query vectors arrive in the field's type and are converted to float32
// to match the centroids, so pruning must give the same result as for float vectors.
func (sps *SegmentPrunerSuite) TestPruneSegmentsByHalfVectorField() {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnableVectorClusteringKey.Key, "true")
	vector1 := []float32{0.8877872002188053, 0.6131822285635065, 0.8476814632326242, 0.6645877829359371, 0.9962627712600025, 0.8976183052440327, 0.41941169325798844, 0.7554387854258499}
	vector2 := []float32{0.8644394874390322, 0.023327886647378615, 0.08330118483461302, 0.7068040179963112, 0.6983994910799851, 0.5562075958994153, 0.3288536247938002, 0.07077341010237759}

	for _, tc := range []struct {
		vecType schemapb.DataType
		phType  commonpb.PlaceholderType
		encode  func(float32) []byte
	}{
		{schemapb.DataType_Float16Vector, commonpb.PlaceholderType_Float16Vector, typeutil.Float32ToFloat16Bytes},
		{schemapb.DataType_BFloat16Vector, commonpb.PlaceholderType_BFloat16Vector, typeutil.Float32ToBFloat16Bytes},
	} {
		sps.Run(tc.vecType.String(), func() {
			sps.SetupForClusteringWithVecType("vec", tc.vecType)
			ph := &commonpb.PlaceholderValue{Tag: "$0", Type: tc.phType}
			for _, vector := range [][]float32{vector1, vector2} {
				var b []byte
				for _, f := range vector {
					b = append(b, tc.encode(f)...)
				}
				ph.Values = append(ph.Values, b)
			}
			bs, _ := proto.Marshal(&commonpb.PlaceholderGroup{Placeholders: []*commonpb.PlaceholderValue{ph}})
			req := &internalpb.SearchRequest{
				MetricType:       "L2",
				PlaceholderGroup: bs,
				PartitionIDs:     []UniqueID{sps.targetPartition},
				Topk:             100,
			}

			PruneSegments(context.TODO(), sps.partitionStats, req, nil, sps.schema, sps.sealedSegments, PruneInfo{filterRatio: 1})
			sps.Equal(1, len(sps.sealedSegments[0].Segments)) // node1: seg1 (seg2 filtered)
			sps.Equal(int64(1), sps.sealedSegments[0].Segments[0].SegmentID)
			sps.Equal(1, len(sps.sealedSegments[1].Segments)) // node2: seg3 (seg4 filtered)
			sps.Equal(int64(3), sps.sealedSegments[1].Segments[0].SegmentID)
		})
	}
}

// TestPruneSegmentsByVectorFieldFlexible exercises the brute-force flexiblePrune
// path in FilterSegmentsByVector. The 4 fixture centroids are far apart, so:
//   - a tight tie tau (1.1) yields tieCount≈1 per query, adapting the per-query
//     target below the fixed baseFixed=sqrt(4)*1=2 (clipped to lo=max(1,2/4)=1);
//   - a very large tau makes every segment "near-tied", pushing the target to the
//     upper clip (3*baseFixed) so no segment gets filtered.
func (sps *SegmentPrunerSuite) TestPruneSegmentsByVectorFieldFlexible() {
	paramtable.Init()
	paramtable.Get().Save(paramtable.Get().CommonCfg.EnableVectorClusteringKey.Key, "true")

	vector1 := []float32{0.8877872002188053, 0.6131822285635065, 0.8476814632326242, 0.6645877829359371, 0.9962627712600025, 0.8976183052440327, 0.41941169325798844, 0.7554387854258499}
	vector2 := []float32{0.8644394874390322, 0.023327886647378615, 0.08330118483461302, 0.7068040179963112, 0.6983994910799851, 0.5562075958994153, 0.3288536247938002, 0.07077341010237759}
	vectors := [][]float32{vector1, vector2}

	phg := &commonpb.PlaceholderGroup{
		Placeholders: []*commonpb.PlaceholderValue{
			vector2Placeholder(vectors),
		},
	}
	bs, _ := proto.Marshal(phg)

	countSelected := func(items []SnapshotItem) int {
		total := 0
		for _, it := range items {
			total += len(it.Segments)
		}
		return total
	}

	// Case 1: tight tau, scale 1 → adaptive target shrinks selection vs the
	// fixed path (which selected 3 of 4 above).
	{
		sps.SetupForClustering("vec")
		req := &internalpb.SearchRequest{
			MetricType:       "L2",
			PlaceholderGroup: bs,
			PartitionIDs:     []UniqueID{sps.targetPartition},
			Topk:             100,
		}
		PruneSegments(context.TODO(), sps.partitionStats, req, nil, sps.schema, sps.sealedSegments,
			PruneInfo{filterRatio: 1, flexible: true, flexScale: 1.0, flexTau: 1.1})
		selected := countSelected(sps.sealedSegments)
		// baseFixed=2 → lo=1, hi=6. Far-apart centroids → tie≈1 per vector,
		// so the union stays small and strictly not larger than the fixed
		// baseline union (3), and at least 1 must remain.
		sps.GreaterOrEqual(selected, 1)
		sps.LessOrEqual(selected, 3)
	}

	// Case 2: very large tau → every segment near-tied → target hits the upper
	// clip (3*baseFixed=6 ≥ 4 segments) → nothing is filtered.
	{
		sps.SetupForClustering("vec")
		req := &internalpb.SearchRequest{
			MetricType:       "L2",
			PlaceholderGroup: bs,
			PartitionIDs:     []UniqueID{sps.targetPartition},
			Topk:             100,
		}
		PruneSegments(context.TODO(), sps.partitionStats, req, nil, sps.schema, sps.sealedSegments,
			PruneInfo{filterRatio: 1, flexible: true, flexScale: 1.0, flexTau: 1000.0})
		selected := countSelected(sps.sealedSegments)
		sps.Equal(4, selected, "with a huge tie tau all 4 segments should be kept")
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsVariousIntTypes() {
	paramtable.Init()
	collectionName := "test_segment_prune"
	primaryFieldName := "pk"
	dim := 8
	var targetPartition int64 = 1
	const INT8 = "int8"
	const INT16 = "int16"
	const INT32 = "int32"
	const INT64 = "int64"
	const VEC = "vec"

	fieldName2DataType := make(map[string]schemapb.DataType)
	fieldName2DataType[primaryFieldName] = schemapb.DataType_Int64
	fieldName2DataType[INT8] = schemapb.DataType_Int8
	fieldName2DataType[INT16] = schemapb.DataType_Int16
	fieldName2DataType[INT32] = schemapb.DataType_Int32
	fieldName2DataType[INT64] = schemapb.DataType_Int64
	fieldName2DataType[VEC] = schemapb.DataType_FloatVector

	{
		// test for int8 cluster field
		clusterFieldName := INT8
		schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
			fieldName2DataType,
			primaryFieldName,
			"",
			clusterFieldName,
			false,
			dim)

		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int8,
				Min:     storage.NewInt8FieldValue(-127),
				Max:     storage.NewInt8FieldValue(-23),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int8,
				Min:     storage.NewInt8FieldValue(-22),
				Max:     storage.NewInt8FieldValue(-8),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int8,
				Min:     storage.NewInt8FieldValue(-7),
				Max:     storage.NewInt8FieldValue(15),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int8,
				Min:     storage.NewInt8FieldValue(16),
				Max:     storage.NewInt8FieldValue(127),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		sealedSegments := make([]SnapshotItem, 0)
		item1 := SnapshotItem{
			NodeID: 1,
			Segments: []SegmentEntry{
				{
					NodeID:    1,
					SegmentID: 1,
				},
				{
					NodeID:    1,
					SegmentID: 2,
				},
			},
		}
		item2 := SnapshotItem{
			NodeID: 2,
			Segments: []SegmentEntry{
				{
					NodeID:    2,
					SegmentID: 3,
				},
				{
					NodeID:    2,
					SegmentID: 4,
				},
			},
		}
		sealedSegments = append(sealedSegments, item1)
		sealedSegments = append(sealedSegments, item2)

		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int8 > 128"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int8 < -129"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int8 > 50"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(0, len(testSegments[0].Segments))
			sps.Equal(1, len(testSegments[1].Segments))
		}
	}
	{
		// test for int16 cluster field
		clusterFieldName := INT16
		schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
			fieldName2DataType,
			primaryFieldName,
			"",
			clusterFieldName,
			false,
			dim)

		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int16,
				Min:     storage.NewInt16FieldValue(-3127),
				Max:     storage.NewInt16FieldValue(-2123),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int16,
				Min:     storage.NewInt16FieldValue(-2112),
				Max:     storage.NewInt16FieldValue(-1118),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int16,
				Min:     storage.NewInt16FieldValue(-17),
				Max:     storage.NewInt16FieldValue(3315),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int16,
				Min:     storage.NewInt16FieldValue(3415),
				Max:     storage.NewInt16FieldValue(4127),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		sealedSegments := make([]SnapshotItem, 0)
		item1 := SnapshotItem{
			NodeID: 1,
			Segments: []SegmentEntry{
				{
					NodeID:    1,
					SegmentID: 1,
				},
				{
					NodeID:    1,
					SegmentID: 2,
				},
			},
		}
		item2 := SnapshotItem{
			NodeID: 2,
			Segments: []SegmentEntry{
				{
					NodeID:    2,
					SegmentID: 3,
				},
				{
					NodeID:    2,
					SegmentID: 4,
				},
			},
		}
		sealedSegments = append(sealedSegments, item1)
		sealedSegments = append(sealedSegments, item2)

		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int16 > 32768"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int16 < -32769"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int16 > 2550"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(0, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
	}

	{
		// test for int32 cluster field
		clusterFieldName := INT32
		schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
			fieldName2DataType,
			primaryFieldName,
			"",
			clusterFieldName,
			false,
			dim)

		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int32,
				Min:     storage.NewInt32FieldValue(-13127),
				Max:     storage.NewInt32FieldValue(-12123),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int32,
				Min:     storage.NewInt32FieldValue(-5127),
				Max:     storage.NewInt32FieldValue(-3123),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int32,
				Min:     storage.NewInt32FieldValue(-3121),
				Max:     storage.NewInt32FieldValue(-1123),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Int32,
				Min:     storage.NewInt32FieldValue(3121),
				Max:     storage.NewInt32FieldValue(41123),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		sealedSegments := make([]SnapshotItem, 0)
		item1 := SnapshotItem{
			NodeID: 1,
			Segments: []SegmentEntry{
				{
					NodeID:    1,
					SegmentID: 1,
				},
				{
					NodeID:    1,
					SegmentID: 2,
				},
			},
		}
		item2 := SnapshotItem{
			NodeID: 2,
			Segments: []SegmentEntry{
				{
					NodeID:    2,
					SegmentID: 3,
				},
				{
					NodeID:    2,
					SegmentID: 4,
				},
			},
		}
		sealedSegments = append(sealedSegments, item1)
		sealedSegments = append(sealedSegments, item2)

		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int32 > 2147483648"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int32 < -2147483649"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(2, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "int32 > 12550"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(0, len(testSegments[0].Segments))
			sps.Equal(1, len(testSegments[1].Segments))
		}
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsFloatTypes() {
	paramtable.Init()
	collectionName := "test_segment_prune"
	primaryFieldName := "pk"
	dim := 8
	var targetPartition int64 = 1
	const FLOAT = "float"
	const DOUBLE = "double"
	const VEC = "vec"

	fieldName2DataType := make(map[string]schemapb.DataType)
	fieldName2DataType[primaryFieldName] = schemapb.DataType_Int64
	fieldName2DataType[FLOAT] = schemapb.DataType_Float
	fieldName2DataType[DOUBLE] = schemapb.DataType_Double
	fieldName2DataType[VEC] = schemapb.DataType_FloatVector

	{
		// test for float cluster field
		clusterFieldName := FLOAT
		schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
			fieldName2DataType,
			primaryFieldName,
			"",
			clusterFieldName,
			false,
			dim)

		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Float,
				Min:     storage.NewFloatFieldValue(-3.0),
				Max:     storage.NewFloatFieldValue(-1.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Float,
				Min:     storage.NewFloatFieldValue(-0.5),
				Max:     storage.NewFloatFieldValue(2.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Float,
				Min:     storage.NewFloatFieldValue(2.5),
				Max:     storage.NewFloatFieldValue(5.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Float,
				Min:     storage.NewFloatFieldValue(5.5),
				Max:     storage.NewFloatFieldValue(8.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		sealedSegments := make([]SnapshotItem, 0)
		item1 := SnapshotItem{
			NodeID: 1,
			Segments: []SegmentEntry{
				{
					NodeID:    1,
					SegmentID: 1,
				},
				{
					NodeID:    1,
					SegmentID: 2,
				},
			},
		}
		item2 := SnapshotItem{
			NodeID: 2,
			Segments: []SegmentEntry{
				{
					NodeID:    2,
					SegmentID: 3,
				},
				{
					NodeID:    2,
					SegmentID: 4,
				},
			},
		}
		sealedSegments = append(sealedSegments, item1)
		sealedSegments = append(sealedSegments, item2)

		{
			// test out bound int expr, fallback to common search
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "float > 3.5"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(0, len(testSegments[0].Segments))
			sps.Equal(2, len(testSegments[1].Segments))
		}
	}

	{
		// test for double cluster field
		clusterFieldName := DOUBLE
		schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
			fieldName2DataType,
			primaryFieldName,
			"",
			clusterFieldName,
			false,
			dim)

		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(-3.0),
				Max:     storage.NewDoubleFieldValue(-1.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(-0.5),
				Max:     storage.NewDoubleFieldValue(1.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(1.5),
				Max:     storage.NewDoubleFieldValue(3.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(4.0),
				Max:     storage.NewDoubleFieldValue(5.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		sealedSegments := make([]SnapshotItem, 0)
		item1 := SnapshotItem{
			NodeID: 1,
			Segments: []SegmentEntry{
				{
					NodeID:    1,
					SegmentID: 1,
				},
				{
					NodeID:    1,
					SegmentID: 2,
				},
			},
		}
		item2 := SnapshotItem{
			NodeID: 2,
			Segments: []SegmentEntry{
				{
					NodeID:    2,
					SegmentID: 3,
				},
				{
					NodeID:    2,
					SegmentID: 4,
				},
			},
		}
		sealedSegments = append(sealedSegments, item1)
		sealedSegments = append(sealedSegments, item2)

		{
			testSegments := make([]SnapshotItem, len(sealedSegments))
			copy(testSegments, sealedSegments)
			exprStr := "double < -1.5"
			schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
			planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
			sps.NoError(err)
			serializedPlan, _ := proto.Marshal(planNode)
			queryReq := &internalpb.RetrieveRequest{
				QueryLabel:         "query",
				SerializedExprPlan: serializedPlan,
			}
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
			sps.Equal(1, len(testSegments[0].Segments))
			sps.Equal(0, len(testSegments[1].Segments))
		}
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsWithoutPartitionStats() {
	paramtable.Init()
	collectionName := "test_segment_prune"
	primaryFieldName := "pk"
	dim := 8
	const FLOAT = "float"
	const DOUBLE = "double"
	const VEC = "vec"

	fieldName2DataType := make(map[string]schemapb.DataType)
	fieldName2DataType[primaryFieldName] = schemapb.DataType_Int64
	fieldName2DataType[FLOAT] = schemapb.DataType_Float
	fieldName2DataType[DOUBLE] = schemapb.DataType_Double
	fieldName2DataType[VEC] = schemapb.DataType_FloatVector

	// set up segment distribution
	sealedSegments := make([]SnapshotItem, 0)
	item1 := SnapshotItem{
		NodeID: 1,
		Segments: []SegmentEntry{
			{
				NodeID:    1,
				SegmentID: 1,
			},
			{
				NodeID:    1,
				SegmentID: 2,
			},
		},
	}
	item2 := SnapshotItem{
		NodeID: 2,
		Segments: []SegmentEntry{
			{
				NodeID:    2,
				SegmentID: 3,
			},
			{
				NodeID:    2,
				SegmentID: 4,
			},
		},
	}
	sealedSegments = append(sealedSegments, item1)
	sealedSegments = append(sealedSegments, item2)

	clusterFieldName := DOUBLE
	schema := testutil.ConstructCollectionSchemaWithKeys(collectionName,
		fieldName2DataType,
		primaryFieldName,
		"",
		clusterFieldName,
		false,
		dim)
	{
		// test for empty partition stats
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		testSegments := make([]SnapshotItem, len(sealedSegments))
		copy(testSegments, sealedSegments)
		exprStr := "double < -1.5"
		schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       []int64{1},
		}
		PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		// without valid partition stats, we should get all segments targeted
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		// test for nil partition stat
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		partitionStats[1] = nil
		testSegments := make([]SnapshotItem, len(sealedSegments))
		copy(testSegments, sealedSegments)
		exprStr := "double < -1.5"
		schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       []int64{1},
		}
		PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		// without valid partition stats, we should get all segments targeted
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		// test for nil partition stats map
		testSegments := make([]SnapshotItem, len(sealedSegments))
		copy(testSegments, sealedSegments)
		exprStr := "double < -1.5"
		schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       []int64{1},
		}
		PruneSegments(context.TODO(), nil, nil, queryReq, schema, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		// without valid partition stats, we should get all segments targeted
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
	{
		// test for nil schema
		var clusteringKeyFieldID int64 = 0
		for _, field := range schema.GetFields() {
			if field.IsClusteringKey {
				clusteringKeyFieldID = field.FieldID
				break
			}
		}

		// set up part stats
		segStats := make(map[UniqueID]storage.SegmentStats)
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(-5.0),
				Max:     storage.NewDoubleFieldValue(-2.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[1] = *storage.NewSegmentStats(fieldStats, 80)
		}

		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(-1.0),
				Max:     storage.NewDoubleFieldValue(2.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[2] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(3.0),
				Max:     storage.NewDoubleFieldValue(6.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[3] = *storage.NewSegmentStats(fieldStats, 80)
		}
		{
			fieldStats := make([]storage.FieldStats, 0)
			fieldStat1 := storage.FieldStats{
				FieldID: clusteringKeyFieldID,
				Type:    schemapb.DataType_Double,
				Min:     storage.NewDoubleFieldValue(7.0),
				Max:     storage.NewDoubleFieldValue(8.0),
			}
			fieldStats = append(fieldStats, fieldStat1)
			segStats[4] = *storage.NewSegmentStats(fieldStats, 80)
		}
		partitionStats := make(map[UniqueID]*storage.PartitionStatsSnapshot)
		targetPartition := int64(1)
		partitionStats[targetPartition] = &storage.PartitionStatsSnapshot{
			SegmentStats: segStats,
		}
		testSegments := make([]SnapshotItem, len(sealedSegments))
		copy(testSegments, sealedSegments)
		exprStr := "double < -1.5"
		schemaHelper, _ := typeutil.CreateSchemaHelper(schema)
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.NoError(err)
		serializedPlan, _ := proto.Marshal(planNode)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       []int64{targetPartition},
		}
		PruneSegments(context.TODO(), partitionStats, nil, queryReq, nil, testSegments, PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		sps.Equal(2, len(testSegments[0].Segments))
		sps.Equal(2, len(testSegments[1].Segments))
	}
}

func (sps *SegmentPrunerSuite) TestPruneSegmentsTimestamptzField() {
	paramtable.Init()
	const tsField = "ts"
	var targetPartition int64 = 1
	fieldName2DataType := map[string]schemapb.DataType{
		"pk":    schemapb.DataType_Int64,
		tsField: schemapb.DataType_Timestamptz,
		"vec":   schemapb.DataType_FloatVector,
	}
	schema := testutil.ConstructCollectionSchemaWithKeys("test_segment_prune",
		fieldName2DataType, "pk", "", tsField, false, 8)
	var clusteringKeyFieldID int64
	for _, field := range schema.GetFields() {
		if field.IsClusteringKey {
			clusteringKeyFieldID = field.FieldID
		}
	}

	// Timestamptz stats are int64 unix microseconds, one month per segment.
	micros := func(month time.Month, day int) int64 {
		return time.Date(2025, month, day, 0, 0, 0, 0, time.UTC).UnixMicro()
	}
	segStats := make(map[UniqueID]storage.SegmentStats)
	for segID, month := range map[UniqueID]time.Month{1: time.January, 2: time.February, 3: time.March, 4: time.April} {
		segStats[segID] = *storage.NewSegmentStats([]storage.FieldStats{{
			FieldID: clusteringKeyFieldID,
			Type:    schemapb.DataType_Timestamptz,
			Min:     storage.NewInt64FieldValue(micros(month, 1)),
			Max:     storage.NewInt64FieldValue(micros(month, 28)),
		}}, 80)
	}
	partitionStats := map[UniqueID]*storage.PartitionStatsSnapshot{
		targetPartition: {SegmentStats: segStats},
	}
	sealedSegments := []SnapshotItem{
		{NodeID: 1, Segments: []SegmentEntry{{NodeID: 1, SegmentID: 1}, {NodeID: 1, SegmentID: 2}}},
		{NodeID: 2, Segments: []SegmentEntry{{NodeID: 2, SegmentID: 3}, {NodeID: 2, SegmentID: 4}}},
	}

	schemaHelper, err := typeutil.CreateSchemaHelper(schema)
	sps.Require().NoError(err)
	parse := func(exprStr string) *planpb.PlanNode {
		planNode, err := planparserv2.CreateRetrievePlan(schemaHelper, exprStr, nil)
		sps.Require().NoError(err, exprStr)
		return planNode
	}
	// prune returns the remaining segment count per node.
	prune := func(planNode *planpb.PlanNode) []int {
		testSegments := make([]SnapshotItem, len(sealedSegments))
		copy(testSegments, sealedSegments)
		serializedPlan, err := proto.Marshal(planNode)
		sps.Require().NoError(err)
		queryReq := &internalpb.RetrieveRequest{
			QueryLabel:         "query",
			SerializedExprPlan: serializedPlan,
			PartitionIDs:       []UniqueID{targetPartition},
		}
		sps.NotPanics(func() {
			PruneSegments(context.TODO(), partitionStats, nil, queryReq, schema, testSegments,
				PruneInfo{filterRatio: paramtable.Get().QueryNodeCfg.DefaultSegmentFilterRatio.GetAsFloat()})
		})
		return []int{len(testSegments[0].Segments), len(testSegments[1].Segments)}
	}

	sps.Run("iso range", func() {
		sps.Equal([]int{0, 2}, prune(parse(`ts >= ISO '2025-03-15T00:00:00Z'`)))
		sps.Equal([]int{2, 0}, prune(parse(`ts < ISO '2025-02-15T00:00:00Z'`)))
	})
	sps.Run("iso equality", func() {
		sps.Equal([]int{1, 0}, prune(parse(`ts == ISO '2025-01-15T00:00:00Z'`)))
	})
	sps.Run("raw microsecond term", func() {
		sps.Equal([]int{0, 1}, prune(parse(fmt.Sprintf(`ts in [%d]`, micros(time.April, 10)))))
	})
	sps.Run("interval comparison is not pruned", func() {
		sps.Equal([]int{2, 2}, prune(parse(`ts + INTERVAL 'P1D' > ISO '2025-04-15T00:00:00Z'`)))
	})

	// The parser rejects non-int64 Timestamptz literals; these plans are built
	// by hand to pin the pruner's fallback if one ever reaches the delegator.
	badLiteral := &planpb.GenericValue{Val: &planpb.GenericValue_StringVal{StringVal: "2025-04-10"}}
	sps.Run("malformed unary literal falls back to all segments", func() {
		planNode := parse(`ts > ISO '2025-03-15T00:00:00Z'`)
		unary := planNode.GetQuery().GetPredicates().GetUnaryRangeExpr()
		sps.Require().NotNil(unary)
		unary.Value = badLiteral
		sps.Equal([]int{2, 2}, prune(planNode))
	})
	sps.Run("malformed term value is not dropped", func() {
		planNode := parse(fmt.Sprintf(`ts in [%d, %d]`, micros(time.January, 15), micros(time.April, 10)))
		term := planNode.GetQuery().GetPredicates().GetTermExpr()
		sps.Require().NotNil(term)
		sps.Require().Len(term.GetValues(), 2)
		// Dropping the April value would prune segment 4 and lose its rows.
		term.Values[1] = badLiteral
		sps.Equal([]int{2, 2}, prune(planNode))
	})
}

func TestSegmentPrunerSuite(t *testing.T) {
	suite.Run(t, new(SegmentPrunerSuite))
}

// prunePlanWithSearchParams builds a serialized VectorAnns plan carrying the given
// JSON search_params string, matching what getPruningFactor / getFlexPruneParams parse.
func prunePlanWithSearchParams(searchParams string) []byte {
	plan := &planpb.PlanNode{
		Node: &planpb.PlanNode_VectorAnns{
			VectorAnns: &planpb.VectorANNS{
				QueryInfo: &planpb.QueryInfo{
					SearchParams: searchParams,
				},
			},
		},
	}
	bs, _ := proto.Marshal(plan)
	return bs
}

// TestGetPruningFactor covers resolving the pruning factor from the global config
// (default / nil plan / empty params) and from a per-query search_param override.
func (sps *SegmentPrunerSuite) TestGetPruningFactor() {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	sps.Require().NoError(paramtable.Get().Save(cfg.DefaultSegmentFilterRatio.Key, "2"))
	defer paramtable.Get().Reset(cfg.DefaultSegmentFilterRatio.Key)

	// nil / empty plan -> global default
	sps.InDelta(2.0, getPruningFactor(nil), 1e-9)
	sps.InDelta(2.0, getPruningFactor(prunePlanWithSearchParams("")), 1e-9)
	// plan without the key -> global default
	sps.InDelta(2.0, getPruningFactor(prunePlanWithSearchParams(`{"nprobe": 10}`)), 1e-9)
	// per-query override
	sps.InDelta(0.5, getPruningFactor(prunePlanWithSearchParams(`{"pruning_factor": 0.5}`)), 1e-9)

	// changing the global config changes the fallback
	sps.Require().NoError(paramtable.Get().Save(cfg.DefaultSegmentFilterRatio.Key, "3"))
	sps.InDelta(3.0, getPruningFactor(nil), 1e-9)
	// but a per-query override still wins over the new global
	sps.InDelta(0.78, getPruningFactor(prunePlanWithSearchParams(`{"pruning_factor": 0.78}`)), 1e-9)
}

// TestGetFlexPruneParams covers resolving flexiblePrune enable/scale/tau from the
// global config and from per-query search_param overrides, mirroring pruning_factor.
func (sps *SegmentPrunerSuite) TestGetFlexPruneParams() {
	paramtable.Init()
	cfg := &paramtable.Get().QueryNodeCfg
	sps.Require().NoError(paramtable.Get().Save(cfg.FlexiblePrune.Key, "false"))
	sps.Require().NoError(paramtable.Get().Save(cfg.FlexiblePruneScale.Key, "1.0"))
	sps.Require().NoError(paramtable.Get().Save(cfg.FlexiblePruneTieTau.Key, "1.1"))
	defer func() {
		paramtable.Get().Reset(cfg.FlexiblePrune.Key)
		paramtable.Get().Reset(cfg.FlexiblePruneScale.Key)
		paramtable.Get().Reset(cfg.FlexiblePruneTieTau.Key)
	}()

	// nil plan -> global defaults
	{
		flexible, scale, tau := getFlexPruneParams(nil)
		sps.False(flexible)
		sps.InDelta(1.0, scale, 1e-9)
		sps.InDelta(1.1, tau, 1e-9)
	}
	// empty / keyless params -> global defaults
	{
		flexible, scale, tau := getFlexPruneParams(prunePlanWithSearchParams(`{"nprobe": 10}`))
		sps.False(flexible)
		sps.InDelta(1.0, scale, 1e-9)
		sps.InDelta(1.1, tau, 1e-9)
	}
	// per-query override of all three (scaled-corpus operating point)
	{
		flexible, scale, tau := getFlexPruneParams(prunePlanWithSearchParams(
			`{"flexible_prune": true, "flexible_prune_scale": 0.78, "flexible_prune_tie_tau": 1.05}`))
		sps.True(flexible)
		sps.InDelta(0.78, scale, 1e-9)
		sps.InDelta(1.05, tau, 1e-9)
	}
	// partial override keeps the other values at their global defaults
	{
		flexible, scale, tau := getFlexPruneParams(prunePlanWithSearchParams(`{"flexible_prune_scale": 0.97}`))
		sps.False(flexible) // default
		sps.InDelta(0.97, scale, 1e-9)
		sps.InDelta(1.1, tau, 1e-9) // default
	}

	// global enable is honored, and a per-query value still overrides it
	sps.Require().NoError(paramtable.Get().Save(cfg.FlexiblePrune.Key, "true"))
	sps.Require().NoError(paramtable.Get().Save(cfg.FlexiblePruneScale.Key, "0.78"))
	{
		flexible, scale, _ := getFlexPruneParams(nil)
		sps.True(flexible)
		sps.InDelta(0.78, scale, 1e-9)
	}
	{
		flexible, _, _ := getFlexPruneParams(prunePlanWithSearchParams(`{"flexible_prune": false}`))
		sps.False(flexible)
	}
}

// tailLayout builds partition stats with `origins` origin segments (IDs 1..origins), origin o holding the
// centroids (10o, 0) and (10o+1, 0), and, when withTails, one tail per origin (ID 1000+o) carrying exactly
// the same two centroids, as a tail compaction writes them. A sink is never in partition stats.
func tailLayout(origins int, withTails bool) *storage.PartitionStatsSnapshot {
	ps := &storage.PartitionStatsSnapshot{SegmentStats: make(map[UniqueID]storage.SegmentStats)}
	add := func(id UniqueID, o int, origin bool) {
		fs := storage.FieldStats{FieldID: 100, Type: schemapb.DataType_FloatVector, Centroids: []storage.VectorFieldValue{
			&storage.FloatVectorFieldValue{Value: []float32{float32(10 * o), 0}},
			&storage.FloatVectorFieldValue{Value: []float32{float32(10*o + 1), 0}},
		}}
		ps.SegmentStats[id] = storage.SegmentStats{FieldStats: []storage.FieldStats{fs}, NumRows: 100, IsOrigin: origin}
	}
	for o := 0; o < origins; o++ {
		add(UniqueID(o+1), o, true)
		if withTails {
			add(UniqueID(1000+o), o, false)
		}
	}
	return ps
}

func neededByVector(ps *storage.PartitionStatsSnapshot, ratio float64) map[UniqueID]struct{} {
	filtered := make(map[UniqueID]struct{})
	keyField := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_FloatVector}
	FilterSegmentsByVector(ps, &internalpb.SearchRequest{MetricType: distance.L2}, [][]float32{{0, 0}}, 2, keyField,
		filtered, PruneInfo{filterRatio: ratio})
	needed := make(map[UniqueID]struct{})
	for id := range ps.SegmentStats {
		if _, ok := filtered[id]; !ok {
			needed[id] = struct{}{}
		}
	}
	return needed
}

func ids(list ...UniqueID) map[UniqueID]struct{} {
	out := make(map[UniqueID]struct{}, len(list))
	for _, id := range list {
		out[id] = struct{}{}
	}
	return out
}

// 16 distinct centroids at ratio 1: floor(sqrt(16)) = 4 origins.
func TestFilterSegmentsByVector_TargetFromDistinctCentroids(t *testing.T) {
	assert.Equal(t, ids(1, 2, 3, 4), neededByVector(tailLayout(8, false), 1))
}

// The tails copy the origins' centroids: still 16 distinct centroids, so still 4 origins, each with its tail.
func TestFilterSegmentsByVector_KeptOriginBringsItsTail(t *testing.T) {
	assert.Equal(t, ids(1, 2, 3, 4, 1000, 1001, 1002, 1003), neededByVector(tailLayout(8, true), 1))
}

// A centroid nearer than every origin centroid, carried by no other segment, counts like any other:
// 17 distinct centroids -> 4 selected centroids: that segment's, then origins 1..3.
func TestFilterSegmentsByVector_UniqueCentroidCounts(t *testing.T) {
	ps := tailLayout(8, false)
	fs := storage.FieldStats{FieldID: 100, Type: schemapb.DataType_FloatVector, Centroids: []storage.VectorFieldValue{
		&storage.FloatVectorFieldValue{Value: []float32{-0.5, 0}},
	}}
	ps.SegmentStats[500] = storage.SegmentStats{FieldStats: []storage.FieldStats{fs}, NumRows: 100}
	assert.Equal(t, ids(500, 1, 2, 3), neededByVector(ps, 1))
}

// Two query vectors. Segments selected for the first vector count toward the second one's target but are
// not added again, a segment's second centroid does not count, and the walk stops exactly at the target.
func TestFilterSegmentsByVector_PriorVectorSegmentsCountTowardTarget(t *testing.T) {
	ps := tailLayout(8, false) // 16 distinct centroids -> targetCentroids 4 per vector at ratio 1
	keyField := &schemapb.FieldSchema{FieldID: 100, DataType: schemapb.DataType_FloatVector}
	filtered := make(map[UniqueID]struct{})
	// Vector 1 at (0, 0) selects segments 1..4. Vector 2 at (15.3, 0) sees, nearest first, centroids of
	// segments 2, 3, (2), (3), 1, 4: segments 2, 3, 1 and 4 count (all selected already by vector 1), the
	// repeats do not, and segment 4 reaches the target, so segment 5 (next) is not added.
	FilterSegmentsByVector(ps, &internalpb.SearchRequest{MetricType: distance.L2}, [][]float32{{0, 0}, {15.3, 0}}, 2,
		keyField, filtered, PruneInfo{filterRatio: 1})
	needed := make(map[UniqueID]struct{})
	for id := range ps.SegmentStats {
		if _, ok := filtered[id]; !ok {
			needed[id] = struct{}{}
		}
	}
	assert.Equal(t, ids(1, 2, 3, 4), needed)
}

func TestGroupByDistance(t *testing.T) {
	groups := groupByDistance([]segmentDisStruct{
		{segmentID: 1, distance: 1}, {segmentID: 2, distance: 1}, {segmentID: 3, distance: 2}, {segmentID: 4, distance: 3},
	})
	assert.Len(t, groups, 3)
	assert.Len(t, groups[0], 2)
	assert.Len(t, groups[1], 1)
	assert.Empty(t, groupByDistance(nil))
}
