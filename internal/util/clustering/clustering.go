package clustering

import (
	"encoding/binary"
	"math"

	"github.com/milvus-io/milvus-proto/go-api/v3/schemapb"
	"github.com/milvus-io/milvus/pkg/v3/util/distance"
	"github.com/milvus-io/milvus/pkg/v3/util/merr"
	"github.com/milvus-io/milvus/pkg/v3/util/paramtable"
	"github.com/milvus-io/milvus/pkg/v3/util/typeutil"
)

func CalcVectorDistance(dim int64, dataType schemapb.DataType, left []byte, right []float32, metric string) ([]float32, error) {
	switch dataType {
	case schemapb.DataType_FloatVector:
		distance, err := distance.CalcFloatDistance(dim, DeserializeFloatVector(left), right, metric)
		if err != nil {
			return nil, err
		}
		return distance, nil
	// todo support other vector type
	case schemapb.DataType_BinaryVector:
	case schemapb.DataType_Float16Vector:
	case schemapb.DataType_BFloat16Vector:
	case schemapb.DataType_Int8Vector:
	default:
		return nil, merr.ErrParameterInvalid
	}
	return nil, nil
}

func DeserializeFloatVector(data []byte) []float32 {
	vectorLen := len(data) / 4 // Each float32 occupies 4 bytes
	fv := make([]float32, vectorLen)

	for i := 0; i < vectorLen; i++ {
		bits := binary.LittleEndian.Uint32(data[i*4 : (i+1)*4])
		fv[i] = math.Float32frombits(bits)
	}

	return fv
}

func SerializeFloatVector(fv []float32) []byte {
	data := make([]byte, 0, 4*len(fv)) // float32 occupies 4 bytes
	buf := make([]byte, 4)
	for _, f := range fv {
		binary.LittleEndian.PutUint32(buf, math.Float32bits(f))
		data = append(data, buf...)
	}
	return data
}

func GetClusteringKeyField(collectionSchema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	if collectionSchema == nil {
		return nil
	}
	var clusteringKeyField *schemapb.FieldSchema
	var partitionKeyField *schemapb.FieldSchema
	var denseVectorFields []*schemapb.FieldSchema
	totalVectorFields := 0
	for _, field := range collectionSchema.GetFields() {
		if field.IsClusteringKey && clusteringKeyField == nil {
			clusteringKeyField = field
		}
		if field.IsPartitionKey && partitionKeyField == nil {
			partitionKeyField = field
		}
		if typeutil.IsVectorType(field.GetDataType()) {
			totalVectorFields++
			if typeutil.IsDenseFloatVectorType(field.GetDataType()) {
				denseVectorFields = append(denseVectorFields, field)
			}
		}
	}
	// Priority: explicit clusteringKey > partitionKey (when UsePartitionKeyAsClusteringKey) > single dense float vector (when UseVectorAsClusteringKey).
	if clusteringKeyField != nil {
		if !typeutil.IsClusteringKeyType(clusteringKeyField.GetDataType()) {
			return nil
		}
		return clusteringKeyField
	}
	if paramtable.Get().CommonCfg.UsePartitionKeyAsClusteringKey.GetAsBool() && partitionKeyField != nil &&
		typeutil.IsClusteringKeyType(partitionKeyField.GetDataType()) {
		return partitionKeyField
	}
	if paramtable.Get().CommonCfg.UseVectorAsClusteringKey.GetAsBool() &&
		totalVectorFields == 1 && len(denseVectorFields) == 1 {
		return denseVectorFields[0]
	}
	return nil
}

// ResolveExistingClusteringKeyField resolves the clustering key field from schema using
// the exact same deterministic precedence as GetClusteringKeyField so callers never diverge
// on schemas containing both a partition key and a single dense float vector.
func ResolveExistingClusteringKeyField(collectionSchema *schemapb.CollectionSchema) *schemapb.FieldSchema {
	return GetClusteringKeyField(collectionSchema)
}

// ResolveExistingClusteringKeyFieldByID resolves an existing clustering key binding from a
// persisted field ID (e.g. ClusterScope.field_id or MCLV FieldID) when positive, falling back
// to deterministic schema resolution otherwise.
func ResolveExistingClusteringKeyFieldByID(collectionSchema *schemapb.CollectionSchema, persistedFieldID int64) *schemapb.FieldSchema {
	if collectionSchema == nil {
		return nil
	}
	if persistedFieldID > 0 {
		if f := typeutil.GetField(collectionSchema, persistedFieldID); f != nil && typeutil.IsClusteringKeyType(f.GetDataType()) {
			return f
		}
		return nil
	}
	return GetClusteringKeyField(collectionSchema)
}
